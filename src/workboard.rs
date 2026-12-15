//! Optional operator-started mirror for one requester-owned ACP conversation.
//! Never grants agents Workboard keys or modifies issue state/ownership.
use acp2acp::{store, wire::Peer};
use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    process::Command,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    socket: PathBuf,
    requester: String,
    request_id: String,
    requester_token_file: PathBuf,
    issue_key: String,
    workboard_bin: PathBuf,
    workboard_db: PathBuf,
    workboard_key_file: PathBuf,
    state_dir: PathBuf,
}

fn issue_key(key: &str) -> bool {
    key.split_once('-').is_some_and(|(project, n)| {
        (1..=16).contains(&project.len())
            && project
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
            && (1..=12).contains(&n.len())
            && n.bytes().all(|b| b.is_ascii_digit())
            && !n.starts_with('0')
    })
}

impl Config {
    fn load(path: &Path) -> Result<Self> {
        let p: Self =
            serde_json::from_str(&super::read_bounded(std::fs::File::open(path)?, 16_384)?)?;
        ensure!(
            store::valid_id(&p.requester)
                && store::valid_id(&p.request_id)
                && issue_key(&p.issue_key),
            "invalid requester, ACP request ID, or Workboard issue key"
        );
        ensure!(
            [
                &p.socket,
                &p.requester_token_file,
                &p.workboard_bin,
                &p.workboard_db,
                &p.workboard_key_file,
                &p.state_dir
            ]
            .iter()
            .all(|x| x.is_absolute()),
            "configure absolute paths"
        );
        ensure!(
            p.workboard_bin.is_file() && p.workboard_db.is_file(),
            "install Workboard and select an existing local database"
        );
        super::private_dir(&p.state_dir)?;
        Ok(p)
    }
}

struct Board {
    bin: PathBuf,
    db: PathBuf,
    key: String,
}

impl Board {
    async fn cmd(&self, request: Value, idempotency: Option<&str>) -> Result<Value> {
        let mut command = Command::new(&self.bin);
        command
            .env_clear()
            .env("WORKBOARD_API_KEY", &self.key)
            .arg("--db")
            .arg(&self.db)
            .arg("run");
        if let Some(id) = idempotency {
            command.arg("--idempotency-key").arg(id);
        }
        let mut child = command
            .arg("-")
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("could not start the configured Workboard CLI")?;
        let answer = tokio::time::timeout(Duration::from_secs(10), async {
            let mut input = child.stdin.take().context("missing Workboard input")?;
            input.write_all(&serde_json::to_vec(&request)?).await?;
            input.shutdown().await?;
            drop(input);
            let mut output = Vec::new();
            child
                .stdout
                .take()
                .context("missing Workboard output")?
                .take(131_073)
                .read_to_end(&mut output)
                .await?;
            ensure!(output.len() <= 131_072, "Workboard response is too large");
            let status = child.wait().await?;
            let value: Value =
                serde_json::from_slice(&output).context("invalid Workboard JSON response")?;
            ensure!(
                status.success() && value["ok"] == true,
                "Workboard refused the command; check issue, access key, and database"
            );
            Ok::<_, anyhow::Error>(value)
        })
        .await
        .context("Workboard command timed out; rerun sync with the same binding")??;
        Ok(answer)
    }

    async fn verify_issue(&self, key: &str) -> Result<i64> {
        let r = self.cmd(json!({"op":"issue_get","key":key}), None).await?;
        let issue = &r["result"]["issue"];
        ensure!(issue["key"] == key, "Workboard returned a different issue");
        issue["created_at"]
            .as_i64()
            .context("Workboard issue has no creation timestamp")
    }
}

struct Journal(Connection);
impl Journal {
    fn open(dir: &Path) -> Result<Self> {
        let c = Connection::open(dir.join("workboard-links.sqlite3"))?;
        c.busy_timeout(Duration::from_secs(3))?;
        c.execute_batch("PRAGMA synchronous=FULL;
         CREATE TABLE IF NOT EXISTS link (request_id TEXT PRIMARY KEY,fingerprint TEXT NOT NULL);
         CREATE TABLE IF NOT EXISTS mirrored (request_id TEXT NOT NULL,event TEXT NOT NULL,PRIMARY KEY(request_id,event));")?;
        Ok(Self(c))
    }

    fn bind(&mut self, id: &str, fingerprint: &str) -> Result<()> {
        let t = self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let prior: Option<String> = t
            .query_row(
                "SELECT fingerprint FROM link WHERE request_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(prior) = prior {
            ensure!(
                prior == fingerprint,
                "binding changed; use the original issue, database, and credentials"
            );
        } else {
            t.execute("INSERT INTO link VALUES(?1,?2)", params![id, fingerprint])?;
        }
        t.commit()?;
        Ok(())
    }

    fn has_binding(&self, id: &str) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM link WHERE request_id=?1)",
            [id],
            |r| r.get(0),
        )?)
    }

    fn mirrored(&self, id: &str, event: &str) -> Result<bool> {
        Ok(self.0.query_row(
            "SELECT EXISTS(SELECT 1 FROM mirrored WHERE request_id=?1 AND event=?2)",
            params![id, event],
            |r| r.get(0),
        )?)
    }
    fn confirm(&self, id: &str, event: &str) -> Result<()> {
        self.0.execute(
            "INSERT OR IGNORE INTO mirrored VALUES(?1,?2)",
            params![id, event],
        )?;
        Ok(())
    }
}

fn milestone_text(event: &str) -> Option<String> {
    match event {
        "accepted" => Some("Coordinator accepted the ACP request.".into()),
        "reply-delivered" => Some(
            "Final reply delivered in ACP2ACP. This does not mark the Workboard issue done.".into(),
        ),
        "expired" => Some("ACP request expired without a confirmed final reply.".into()),
        _ => {
            let (kind, n) = event.split_once('-')?;
            let n: u8 = n.parse().ok()?;
            if !(1..=4).contains(&n) || n.to_string() != event.split_once('-')?.1 {
                return None;
            }
            match kind {
                "checkpoint" if n <= 3 => Some(format!(
                    "Stage {n} checkpoint saved; waiting for teammate replies."
                )),
                "attention" => Some(format!(
                    "Stage {n} needs operator attention; it was not automatically replayed."
                )),
                _ => None,
            }
        }
    }
}

/// The existing comment command provides the remote uniqueness guarantee:
/// if we lose its ACK, replay the same idempotency key before recording it.
async fn mirror(
    board: &Board,
    journal: &Journal,
    issue: &str,
    request: &str,
    events: &[String],
) -> Result<usize> {
    let mut wrote = 0;
    for event in events.iter().take(12) {
        let Some(text) = milestone_text(event) else {
            continue;
        };
        if journal.mirrored(request, event)? {
            continue;
        }
        let body = format!("ACP2ACP request {request}: {text}");
        let key = format!(
            "acp2acp:{}",
            store::verifier(&serde_json::to_string(&(issue, request, event))?)
        );
        board
            .cmd(
                json!({"op":"comment_add","key":issue,"body":body}),
                Some(&key),
            )
            .await?;
        journal.confirm(request, event)?;
        wrote += 1;
    }
    Ok(wrote)
}

pub async fn sync(config: &Path, watch: bool) -> Result<()> {
    let cfg = Config::load(config)?;
    let secret = super::secret(&cfg.requester_token_file)?;
    let wb_key = super::secret(&cfg.workboard_key_file)?;
    let db = std::fs::canonicalize(&cfg.workboard_db)?;
    let before = std::fs::metadata(&db)?;
    let board = Board {
        bin: cfg.workboard_bin,
        db,
        key: wb_key,
    };
    let mut journal = Journal::open(&cfg.state_dir)?;
    let mut logged = journal.has_binding(&cfg.request_id)?;
    let initial_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let mut expires_at = None;
    loop {
        let step = async {
            let peer = Peer::connect(
                UnixStream::connect(&cfg.socket).await?,
                Some((&cfg.requester, &secret)),
                None,
            )
            .await?;
            let receipt = peer.task_receipt(&cfg.request_id).await?;
            ensure!(
                receipt["request_id"] == cfg.request_id,
                "ACP returned a different request"
            );
            let events: Vec<String> = serde_json::from_value(receipt["milestones"].clone())
                .context("upgrade the ACP router to a version with typed milestones")?;
            let now = std::fs::metadata(&board.db)?;
            ensure!(
                (now.dev(), now.ino()) == (before.dev(), before.ino()),
                "Workboard database changed while the mirror was running"
            );
            // The ID and issue fingerprint prevent silent remapping. The key
            // digest pins retries to the same Workboard actor credentials.
            let created = board.verify_issue(&cfg.issue_key).await?;
            let fingerprint = store::verifier(&serde_json::to_string(&(
                &cfg.requester,
                &cfg.socket,
                receipt["coordinator"].as_str(),
                receipt["conversation_id"].as_str(),
                &board.db,
                before.dev(),
                before.ino(),
                &cfg.issue_key,
                created,
                store::verifier(&board.key),
            ))?);
            journal.bind(&cfg.request_id, &fingerprint)?;
            let count = mirror(&board, &journal, &cfg.issue_key, &cfg.request_id, &events).await?;
            let expiry = receipt["expires_at"]
                .as_u64()
                .context("ACP receipt has no expiration")?;
            let done = matches!(
                receipt["delivery_state"].as_str(),
                Some("expired" | "reply_delivered")
            );
            Ok::<_, anyhow::Error>((count, done, expiry))
        };
        let result = if watch {
            tokio::select! {r=tokio::signal::ctrl_c()=>{r?;return Ok(());},r=step=>r}
        } else {
            step.await
        };
        match result {
            Ok((count, done, expiry)) => {
                expires_at = Some(expiry);
                if !watch || count > 0 {
                    println!(
                        "{}",
                        json!({"issue":cfg.issue_key,"request_id":cfg.request_id,"confirmed_milestones":count})
                    );
                }
                if !watch || done {
                    return Ok(());
                }
                logged = true;
            }
            Err(e) if watch && logged => {
                if expires_at.is_none() && tokio::time::Instant::now() >= initial_deadline {
                    return Err(
                        e.context("previously linked router did not reconnect within one minute")
                    );
                }

                if expires_at.is_some_and(|x| x <= store::now()) {
                    return Err(
                        e.context("ACP request lifetime ended before the mirror could reconnect")
                    );
                }
                // A previously valid mirror can tolerate a brief disconnect.
                // Do not fall back onto a different issue or switch credentials.
                if e.to_string().contains("binding changed")
                    || e.to_string().contains("database changed")
                {
                    return Err(e);
                }
                eprintln!("Workboard sync unavailable; retrying this binding.");
            }
            Err(e) => return Err(e),
        }
        tokio::select! {r=tokio::signal::ctrl_c()=>{r?;break;},_=tokio::time::sleep(Duration::from_secs(5))=>{}}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    async fn trusted(bin: &Path, db: &Path, op: Value) -> Result<Value> {
        let r = Command::new(bin)
            .env_clear()
            .arg("--db")
            .arg(db)
            .arg("--actor")
            .arg("test-adapter")
            .arg("run")
            .arg(op.to_string())
            .output()
            .await?;
        let v: Value = serde_json::from_slice(&r.stdout)?;
        ensure!(
            r.status.success() && v["ok"] == true,
            "fixture setup failed: {}",
            v["error"]
        );
        Ok(v["result"].clone())
    }
    #[test]
    fn journal_refuses_to_rebind_a_request() -> Result<()> {
        let t = tempfile::tempdir()?;
        let mut j = Journal::open(t.path())?;
        j.bind("abc", "fingerprint-one")?;
        Journal::open(t.path())?.bind("abc", "fingerprint-one")?;
        assert!(j.bind("abc", "other-issue").is_err());
        assert!(!j.mirrored("abc", "accepted")?);
        assert!(milestone_text("free-form model message").is_none());
        assert!(milestone_text("checkpoint-01").is_none());
        assert!(milestone_text("checkpoint-9").is_none());
        Ok(())
    }
    #[tokio::test]
    #[ignore = "requires a real soulsteads-workboard v0.4.0 executable via ACP2ACP_TEST_WORKBOARD_BIN"]
    async fn actual_workboard_comments_replay_without_changing_issue() -> Result<()> {
        let bin: PathBuf = std::env::var_os("ACP2ACP_TEST_WORKBOARD_BIN")
            .context("set ACP2ACP_TEST_WORKBOARD_BIN")?
            .into();
        let t = tempfile::tempdir()?;
        let db = t.path().join("board.sqlite3");
        trusted(
            &bin,
            &db,
            json!({"op":"agent_register","id":"test-adapter","name":"Mirror test"}),
        )
        .await?;
        trusted(
            &bin,
            &db,
            json!({"op":"project_create","key":"ACP","name":"Mirror test"}),
        )
        .await?;
        let issue = trusted(
            &bin,
            &db,
            json!({"op":"issue_create","project":"ACP","kind":"story","title":"Synthetic notes"}),
        )
        .await?;
        let key = trusted(
            &bin,
            &db,
            json!({"op":"api_key_create","agent":"test-adapter","label":"Test mirror"}),
        )
        .await?["api_key"]
            .as_str()
            .unwrap()
            .to_owned();
        let board = Board {
            bin: bin.clone(),
            db: db.clone(),
            key,
        };
        let created = board.verify_issue("ACP-1").await?;
        assert_eq!(created, issue["created_at"].as_i64().unwrap());
        let journal = Journal::open(t.path())?;
        let events = vec![
            "accepted".into(),
            "checkpoint-1".into(),
            "PRIVATE TASK TEXT absent from board".into(),
            "reply-delivered".into(),
        ];
        assert_eq!(
            mirror(&board, &journal, "ACP-1", "orig-123", &events).await?,
            3
        );
        assert_eq!(
            mirror(&board, &journal, "ACP-1", "orig-123", &events).await?,
            0
        );
        // Simulate no local acknowledgements (for example lost after Workboard commit).
        let t2 = tempfile::tempdir()?;
        let replay = Journal::open(t2.path())?;
        mirror(&board, &replay, "ACP-1", "orig-123", &events).await?;
        let replies = trusted(&bin, &db, json!({"op":"comment_list","key":"ACP-1"})).await?;
        let rows = replies
            .as_array()
            .or_else(|| replies["comments"].as_array())
            .context("unknown comment response shape")?;
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|r| {
            r["body"]
                .as_str()
                .is_some_and(|t| !t.contains("PRIVATE") && t.contains("orig-123"))
        }));
        let after = trusted(&bin, &db, json!({"op":"issue_get","key":"ACP-1"})).await?;
        assert_eq!(after["issue"]["state"], issue["state"]);
        assert_eq!(after["issue"]["assignee"], issue["assignee"]);
        assert!(after["issue"]["submission"].is_null());
        assert!(after["issue"]["review"].is_null());
        Ok(())
    }
}
