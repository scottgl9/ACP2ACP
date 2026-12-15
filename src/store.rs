use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;

const MAX_TEXT: usize = 8_192;
const MAX_TTL: u64 = 86_400;
const MAX_PENDING: i64 = 64;
const MAX_RECORDS: i64 = 4_096;
const MAX_HOPS: u8 = 8;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Request,
    Reply,
    Update,
    Clarification,
    Feedback,
}

impl Kind {
    pub fn is_question(&self) -> bool {
        matches!(self, Self::Clarification | Self::Feedback)
    }
    pub fn starts_turn(&self) -> bool {
        *self == Self::Request || self.is_question()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Message {
    pub message_id: String,
    pub conversation_id: String,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delegated_from: Option<Parent>,
    pub recipient: String,
    pub kind: Kind,
    pub text: String,
    pub expires_at: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parent {
    pub sender: String,
    pub message_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    pub sender: String,
    pub message: Message,
    pub hops: u8,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub message_id: String,
    pub state: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentPolicy {
    pub team: String,
    pub token_sha256: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub allow: BTreeSet<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub agents: BTreeMap<String, AgentPolicy>,
}

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
pub fn verifier(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}
pub fn valid_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        && id != "."
        && id != ".."
}

impl Policy {
    pub fn load(path: &Path) -> Result<Self> {
        use std::io::Read;
        let f = std::fs::File::open(path)?;
        let mut bytes = Vec::new();
        f.take(65_537).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 65_536, "policy too large");
        let p: Self = serde_json::from_slice(&bytes)?;
        ensure!(
            (1..=64).contains(&p.agents.len()),
            "invalid team directory size"
        );
        for (name, agent) in &p.agents {
            ensure!(
                valid_id(name) && valid_id(&agent.team),
                "invalid agent or team ID"
            );
            ensure!(
                agent.token_sha256.len() == 64
                    && agent
                        .token_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid token verifier"
            );
            ensure!(agent.description.len() <= 300, "peer description too long");
            ensure!(
                agent
                    .allow
                    .iter()
                    .all(|target| p.agents.contains_key(target) && target != name),
                "invalid grant"
            );
        }
        ensure!(
            p.agents
                .values()
                .map(|a| &a.token_sha256)
                .collect::<BTreeSet<_>>()
                .len()
                == p.agents.len(),
            "verifiers must be unique"
        );
        Ok(p)
    }
    pub fn authenticated(&self, id: &str, hash: &str) -> bool {
        self.agents
            .get(id)
            .is_some_and(|a| a.token_sha256.as_bytes().ct_eq(hash.as_bytes()).into())
    }
    fn same_team(&self, a: &str, b: &str) -> bool {
        a != b
            && self
                .agents
                .get(a)
                .zip(self.agents.get(b))
                .is_some_and(|(a, b)| a.team == b.team)
    }
    fn initiates(&self, a: &str, b: &str) -> bool {
        self.same_team(a, b) && self.agents.get(a).is_some_and(|p| p.allow.contains(b))
    }
    pub fn peer_cards(&self, a: &str) -> Vec<serde_json::Value> {
        self.agents
            .iter()
            .filter(|(id, _)| self.initiates(a, id))
            .map(|(id, p)| serde_json::json!({"id":id,"description":p.description}))
            .collect()
    }
    pub fn directory(&self, a: &str) -> Vec<String> {
        self.agents
            .keys()
            .filter(|b| self.initiates(a, b))
            .cloned()
            .collect()
    }
}

// One router owns this path. SQLite transactions also serialize concurrent RPC handlers.
#[derive(Clone)]
pub struct RouterStore(pub PathBuf);

pub(crate) fn db(path: &Path) -> Result<Connection> {
    let c = Connection::open(path)?;
    c.busy_timeout(std::time::Duration::from_secs(2))?;
    c.execute_batch("PRAGMA synchronous=FULL; PRAGMA trusted_schema=OFF;")?;
    Ok(c)
}

impl RouterStore {
    pub fn open(path: PathBuf) -> Result<Self> {
        db(&path)?.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS routed (
             sender TEXT NOT NULL, id TEXT NOT NULL, recipient TEXT NOT NULL,
             expiry INTEGER NOT NULL, envelope TEXT NOT NULL,
             accepted INTEGER NOT NULL DEFAULT 0,
             PRIMARY KEY(sender,id)
            );
            CREATE INDEX IF NOT EXISTS route_pending ON routed(recipient,accepted,expiry);
        ",
        )?;
        Ok(Self(path))
    }

    fn permitted(
        c: &Connection,
        policy: &Policy,
        sender: &str,
        m: &Message,
        at: u64,
    ) -> Result<u8> {
        ensure!(policy.same_team(sender, &m.recipient), "route not allowed");
        if let Some(parent) = &m.delegated_from {
            ensure!(
                m.reply_to.is_none()
                    && m.kind == Kind::Request
                    && policy.initiates(sender, &m.recipient),
                "route not allowed"
            );
            let raw:Option<String>=c.query_row(
                "SELECT envelope FROM routed WHERE sender=?1 AND id=?2 AND recipient=?3 AND accepted=1 AND expiry>?4",
                params![parent.sender,parent.message_id,sender,at as i64],|r|r.get(0)
            ).optional()?;
            let prev: Delivery = serde_json::from_str(&raw.context("return route not allowed")?)?;
            ensure!(
                prev.message.kind == Kind::Request
                    && prev.hops < 4
                    && prev.message.conversation_id == m.conversation_id
                    && m.expires_at <= prev.message.expires_at,
                "route not allowed"
            );
            return Ok(prev.hops + 1);
        }
        match &m.reply_to {
            None => {
                ensure!(
                    m.kind == Kind::Request && policy.initiates(sender, &m.recipient),
                    "route not allowed"
                );
                Ok(0)
            }
            Some(id) => {
                let raw: Option<String> = c.query_row(
                    "SELECT envelope FROM routed WHERE sender=?1 AND id=?2 AND recipient=?3 AND accepted=1 AND expiry>?4",
                    params![m.recipient,id,sender,at as i64], |row| row.get(0),
                ).optional()?;
                let parent: Delivery =
                    serde_json::from_str(&raw.context("return route not allowed")?)?;
                ensure!(
                    parent.message.conversation_id == m.conversation_id
                        && m.expires_at <= parent.message.expires_at
                        && parent.hops < MAX_HOPS,
                    "return route not allowed"
                );
                ensure!(
                    policy.initiates(&m.recipient, sender)
                        || policy.initiates(sender, &m.recipient),
                    "return route revoked"
                );
                if m.kind.is_question() {
                    ensure!(
                        parent.message.kind == Kind::Request
                            && parent.message.delegated_from.is_some()
                            && policy.initiates(&m.recipient, sender),
                        "return route not allowed"
                    );
                }
                if parent.message.kind.is_question() {
                    ensure!(
                        matches!(m.kind, Kind::Reply | Kind::Update)
                            && policy.initiates(sender, &m.recipient),
                        "return route not allowed"
                    );
                }
                // A reply/update never starts a new worker turn. A request
                // citing a parent still needs the sender's own forward grant.
                if m.kind == Kind::Request {
                    ensure!(policy.initiates(sender, &m.recipient), "route not allowed");
                }
                Ok(parent.hops + 1)
            }
        }
    }

    pub fn admit(&self, policy: &Policy, sender: &str, m: Message, at: u64) -> Result<Receipt> {
        ensure!(
            valid_id(&m.message_id)
                && valid_id(&m.conversation_id)
                && valid_id(&m.recipient)
                && m.reply_to.as_deref().is_none_or(valid_id)
                && m.expires_at > at
                && m.expires_at <= i64::MAX as u64
                && m.expires_at - at <= MAX_TTL
                && !m.text.trim().is_empty()
                && m.text.len() <= MAX_TEXT,
            "invalid or expired message"
        );
        let mut c = db(&self.0)?;
        let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        t.execute("DELETE FROM routed WHERE expiry<=?1", [at as i64])?;
        if let Some((raw, accepted)) = t
            .query_row(
                "SELECT envelope,accepted FROM routed WHERE sender=?1 AND id=?2",
                params![sender, m.message_id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?)),
            )
            .optional()?
        {
            let d: Delivery = serde_json::from_str(&raw)?;
            ensure!(d.message == m, "message ID conflict");
            return Ok(Receipt {
                message_id: m.message_id,
                state: if accepted { "accepted" } else { "queued" }.into(),
            });
        }
        let hops = Self::permitted(&t, policy, sender, &m, at)?;
        if let Some(parent) = &m.delegated_from {
            let n: i64 = t.query_row(
                "SELECT count(*) FROM routed WHERE sender=?1
              AND json_extract(envelope,'$.message.delegated_from.sender')=?2
              AND json_extract(envelope,'$.message.delegated_from.message_id')=?3",
                params![sender, parent.sender, parent.message_id],
                |r| r.get(0),
            )?;
            ensure!(n < 6, "delegation budget reached");
            let actor = policy.agents.get(sender).context("no sender policy")?;
            let members = serde_json::to_string(
                &policy
                    .agents
                    .iter()
                    .filter(|(_, a)| a.team == actor.team)
                    .map(|(id, _)| id)
                    .collect::<Vec<_>>(),
            )?;
            let task_nodes: i64 = t.query_row(
                "SELECT count(*) FROM routed
                WHERE json_extract(envelope,'$.message.conversation_id')=?1
                AND json_extract(envelope,'$.message.kind')='request'
                AND sender IN(SELECT value FROM json_each(?2))",
                params![m.conversation_id, members],
                |r| r.get(0),
            )?;
            ensure!(task_nodes < 32, "team conversation budget reached");
        }
        if m.kind.is_question() {
            let kind = if m.kind == Kind::Clarification {
                "clarification"
            } else {
                "feedback"
            };
            let existing: bool = t.query_row(
                "SELECT EXISTS(SELECT 1 FROM routed WHERE sender=?1 AND recipient=?2
                AND json_extract(envelope,'$.message.reply_to')=?3
                AND json_extract(envelope,'$.message.kind')=?4)",
                params![sender, m.recipient, m.reply_to, kind],
                |r| r.get(0),
            )?;
            ensure!(!existing, "question budget reached");
        }
        let queued: i64 = t.query_row(
            "SELECT count(*) FROM routed WHERE recipient=?1 AND accepted=0",
            [&m.recipient],
            |r| r.get(0),
        )?;
        let total: i64 = t.query_row("SELECT count(*) FROM routed", [], |r| r.get(0))?;
        ensure!(
            queued < MAX_PENDING && total < MAX_RECORDS,
            "router capacity reached"
        );
        let delivery = Delivery {
            sender: sender.into(),
            message: m,
            hops,
        };
        let m = &delivery.message;
        t.execute(
            "INSERT INTO routed(sender,id,recipient,expiry,envelope) VALUES (?1,?2,?3,?4,?5)",
            params![
                sender,
                m.message_id,
                m.recipient,
                m.expires_at as i64,
                serde_json::to_string(&delivery)?
            ],
        )?;
        t.commit()?;
        Ok(Receipt {
            message_id: m.message_id.clone(),
            state: "queued".into(),
        })
    }

    pub fn next(&self, policy: &Policy, recipient: &str, at: u64) -> Result<Option<Delivery>> {
        let c = db(&self.0)?;
        let mut s=c.prepare("SELECT envelope FROM routed WHERE recipient=?1 AND accepted=0 AND expiry>?2 ORDER BY rowid LIMIT 64")?;
        for row in s.query_map(params![recipient, at as i64], |r| r.get::<_, String>(0))? {
            let x: Delivery = serde_json::from_str(&row?)?;
            if Self::permitted(&c, policy, &x.sender, &x.message, at).is_ok() {
                return Ok(Some(x));
            }
        }
        Ok(None)
    }

    pub fn ready_for(&self, recipient: &str, sender: &str, id: &str, at: u64) -> Result<bool> {
        Ok(db(&self.0)?.query_row("SELECT EXISTS(SELECT 1 FROM routed WHERE sender=?1 AND id=?2 AND recipient=?3 AND accepted=1 AND expiry>?4)",
           params![sender,id,recipient,at as i64],|r|r.get(0))?)
    }
    pub fn acknowledge(&self, recipient: &str, d: &Delivery) -> Result<()> {
        db(&self.0)?.execute("UPDATE routed SET accepted=1 WHERE recipient=?1 AND sender=?2 AND id=?3 AND envelope=?4",
            params![recipient,d.sender,d.message.message_id,serde_json::to_string(d)?])?;
        Ok(())
    }
}

#[derive(Clone)]
pub struct Inbox {
    path: PathBuf,
    pub(crate) owner: String,
}

impl Inbox {
    pub fn open(path: PathBuf, owner: &str) -> Result<Self> {
        ensure!(valid_id(owner), "invalid inbox owner");
        let c = db(&path)?;
        c.execute_batch("CREATE TABLE IF NOT EXISTS owner (slot INTEGER PRIMARY KEY CHECK(slot=1), id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS inbox (sender TEXT NOT NULL, id TEXT NOT NULL, expiry INTEGER NOT NULL, envelope TEXT NOT NULL, PRIMARY KEY(sender,id));")?;
        c.execute("INSERT OR IGNORE INTO owner VALUES(1,?1)", [owner])?;
        let stored: String = c.query_row("SELECT id FROM owner WHERE slot=1", [], |r| r.get(0))?;
        ensure!(stored == owner, "inbox belongs to another peer");
        Ok(Self {
            path,
            owner: owner.into(),
        })
    }

    pub fn accept(&self, d: &Delivery, at: u64) -> Result<bool> {
        ensure!(
            d.message.recipient == self.owner
                && valid_id(&d.sender)
                && valid_id(&d.message.message_id)
                && d.message.expires_at > at
                && d.message.expires_at <= i64::MAX as u64
                && d.message.expires_at - at <= MAX_TTL
                && d.message.text.len() <= MAX_TEXT
                && d.hops <= MAX_HOPS,
            "invalid delivery"
        );
        let mut c = db(&self.path)?;
        let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        t.execute("DELETE FROM inbox WHERE expiry<=?1", [at as i64])?;
        let raw = serde_json::to_string(d)?;
        if let Some(existing) = t
            .query_row(
                "SELECT envelope FROM inbox WHERE sender=?1 AND id=?2",
                params![d.sender, d.message.message_id],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        {
            ensure!(existing == raw, "delivery ID conflict");
            return Ok(false);
        }
        let n: i64 = t.query_row("SELECT count(*) FROM inbox", [], |r| r.get(0))?;
        ensure!(n < MAX_RECORDS, "inbox capacity reached");
        t.execute(
            "INSERT INTO inbox VALUES(?1,?2,?3,?4)",
            params![
                d.sender,
                d.message.message_id,
                d.message.expires_at as i64,
                raw
            ],
        )?;
        t.commit()?;
        Ok(true)
    }

    pub fn messages(&self, at: u64) -> Result<Vec<Delivery>> {
        let c = db(&self.path)?;
        let mut s = c.prepare("SELECT envelope FROM inbox WHERE expiry>?1 ORDER BY rowid")?;
        s.query_map([at as i64], |r| r.get::<_, String>(0))?
            .map(|r| Ok(serde_json::from_str(&r?)?))
            .collect()
    }
}

/// A claim is durable before execution. A crash leaves Running rather than
/// authorizing another prompt; publishing a saved result is a separate operation.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkItem {
    pub source: Delivery,
    pub status: String,
    pub reply: Option<Message>,
}
impl Inbox {
    pub(crate) fn work_db(&self) -> Result<Connection> {
        let c = db(&self.path)?;
        c.execute_batch("CREATE TABLE IF NOT EXISTS work (
            sender TEXT NOT NULL, id TEXT NOT NULL, owner TEXT NOT NULL,
            source TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('running','ready','sent','attention')),
            reply TEXT, PRIMARY KEY(sender,id)
        );")?;
        crate::coordination::schema(&c)?;
        Ok(c)
    }

    pub fn reserve(&self, at: u64) -> Result<Option<Delivery>> {
        let mut c = self.work_db()?;
        let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let busy: bool = t.query_row(crate::coordination::BUSY_SQL, [], |r| r.get(0))?;
        ensure!(!busy, "another task is running or needs recovery");
        let size: i64 = t.query_row("SELECT count(*) FROM work", [], |r| r.get(0))?;
        ensure!(size < MAX_RECORDS, "work ledger capacity reached");
        let mut selection = None;
        {
            let mut s=t.prepare("SELECT i.envelope FROM inbox i
                WHERE i.expiry>?1 AND NOT EXISTS(SELECT 1 FROM work w WHERE w.id=i.id AND w.sender=i.sender)
                ORDER BY i.rowid LIMIT 4096")?;
            for row in s.query_map([at as i64], |r| r.get::<_, String>(0))? {
                let d: Delivery = serde_json::from_str(&row?)?;
                if d.message.kind.starts_turn() {
                    selection = Some(d);
                    break;
                }
            }
        }
        if let Some(ref d) = selection {
            t.execute(
                "INSERT INTO work(sender,id,owner,source,status) VALUES(?1,?2,?3,?4,'running')",
                params![
                    d.sender,
                    d.message.message_id,
                    self.owner,
                    serde_json::to_string(d)?
                ],
            )?;
        }
        t.commit()?;
        Ok(selection)
    }

    pub fn finish(&self, d: &Delivery, text: Option<String>) -> Result<()> {
        self.finish_turn(d, 0, text)
    }

    pub fn finish_turn(&self, d: &Delivery, round: u8, text: Option<String>) -> Result<()> {
        let mut c = self.work_db()?;
        let t = c.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        ensure!(
            crate::coordination::active(&t, &self.owner, d, round)?,
            "this native turn is no longer the active task generation"
        );
        if let Some(ref draft) = text {
            ensure!(
                !draft.trim().is_empty() && draft.len() <= MAX_TEXT,
                "invalid worker result"
            );
            let paused = t.execute(
                "UPDATE work_wait SET phase='paused',draft=?1
                WHERE sender=?2 AND id=?3 AND phase='planned' AND EXISTS(
                SELECT 1 FROM work WHERE sender=?2 AND id=?3 AND owner=?4 AND status='running')",
                params![draft, d.sender, d.message.message_id, self.owner],
            )?;
            if paused == 1 {
                let deadline: i64 = t.query_row(
                    "SELECT deadline FROM work_wait WHERE sender=?1 AND id=?2",
                    params![d.sender, d.message.message_id],
                    |r| r.get(0),
                )?;
                crate::coordination::enqueue_notice(
                    &t,
                    &self.owner,
                    d,
                    round,
                    "waiting",
                    format!(
                        "Stage {} checkpoint saved. Waiting for teammate replies until Unix time {deadline}.",
                        round + 1
                    ),
                )?;
                t.commit()?;
                return Ok(());
            }
        }
        let (status, reply) = if let Some(text) = text {
            ensure!(
                !text.trim().is_empty() && text.len() <= MAX_TEXT,
                "invalid worker result"
            );
            let key = serde_json::to_string(&(
                &self.owner,
                &d.sender,
                &d.message.message_id,
                &d.message.conversation_id,
            ))?;
            let reply = Message {
                message_id: format!("reply-{}", &verifier(&key)[..56]),
                conversation_id: d.message.conversation_id.clone(),
                reply_to: Some(d.message.message_id.clone()),
                delegated_from: None,
                recipient: d.sender.clone(),
                kind: Kind::Reply,
                text,
                expires_at: d.message.expires_at,
            };
            ("ready", Some(serde_json::to_string(&reply)?))
        } else {
            ("attention", None)
        };
        if status == "attention" {
            crate::coordination::enqueue_notice(
                &t,
                &self.owner,
                d,
                round,
                "attention",
                format!(
                    "Stage {} needs attention. I did not automatically rerun it.",
                    round + 1
                ),
            )?;
        }
        let updated=t.execute("UPDATE work SET status=?1,reply=?2 WHERE sender=?3 AND id=?4 AND owner=?5 AND status='running'",
           params![status,reply,d.sender,d.message.message_id,self.owner])?;
        ensure!(updated == 1, "task is not running");
        t.execute(
            "UPDATE work_wait SET phase='done' WHERE sender=?1 AND id=?2",
            params![d.sender, d.message.message_id],
        )?;
        t.commit()?;
        Ok(())
    }

    pub fn work(&self) -> Result<Vec<WorkItem>> {
        let c = self.work_db()?;
        let mut s = c.prepare("SELECT w.source,CASE WHEN w.status='running' AND p.phase='paused' THEN 'waiting' ELSE w.status END,w.reply
            FROM work w LEFT JOIN work_wait p ON p.sender=w.sender AND p.id=w.id ORDER BY w.rowid")?;
        s.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
            ))
        })?
        .map(|r| {
            let (d, status, reply) = r?;
            Ok(WorkItem {
                source: serde_json::from_str(&d)?,
                status,
                reply: reply.map(|s| serde_json::from_str(&s)).transpose()?,
            })
        })
        .collect()
    }

    pub fn is_running(&self, d: &Delivery) -> Result<bool> {
        let c = self.work_db()?;
        Ok(c.query_row("SELECT EXISTS(SELECT 1 FROM work WHERE sender=?1 AND id=?2 AND owner=?3 AND status='running'
            AND NOT EXISTS(SELECT 1 FROM work_wait p WHERE p.sender=work.sender AND p.id=work.id AND p.phase='paused'))",
            params![d.sender,d.message.message_id,self.owner],|r|r.get(0))?)
    }

    pub fn sent(&self, d: &Delivery) -> Result<()> {
        self.work_db()?.execute("UPDATE work SET status='sent' WHERE sender=?1 AND id=?2 AND owner=?3 AND status='ready'",
           params![d.sender,d.message.message_id,self.owner])?;
        Ok(())
    }
}
