use crate::{
    store::{self, Delivery, Inbox, Kind, Message, Policy, RouterStore},
    wire::{Peer, Router},
};
use anyhow::Result;
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::{
    io::{AsyncWriteExt, DuplexStream},
    task::JoinHandle,
    time::{sleep, timeout},
};

const WRITER: &str = "fixture-writer-secret-0123456789-abcdef";
const REVIEWER: &str = "fixture-reviewer-secret-0123456789-abcdef";
const CHECKER: &str = "fixture-fact-checker-secret-0123456789-abcdef";
const STRANGER: &str = "fixture-stranger-secret-0123456789-abcdef";

fn policy(_root: &Path) -> Value {
    json!({"agents":{
        "writer":{"team":"desk","token_sha256":store::verifier(WRITER),"allow":["reviewer","stranger"]},
        "reviewer":{"team":"desk","token_sha256":store::verifier(REVIEWER),"allow":["checker","writer"]},
        "checker":{"team":"desk","token_sha256":store::verifier(CHECKER)},
        "stranger":{"team":"other","token_sha256":store::verifier(STRANGER)}
    }})
}
fn install(path: &Path, p: &Value) -> Result<()> {
    let tmp = path.with_extension("new");
    std::fs::write(&tmp, serde_json::to_vec(p)?)?;
    std::fs::rename(tmp, path)?;
    Ok(())
}
struct Fixture {
    t: tempfile::TempDir,
    router: Router,
}
impl Fixture {
    fn new() -> Result<Self> {
        let t = tempfile::tempdir()?;
        let p = t.path().join("policy.json");
        install(&p, &policy(t.path()))?;
        let router = Router {
            policy: p,
            outbox: RouterStore::open(t.path().join("router.db"))?,
        };
        Ok(Self { t, router })
    }
    fn link(&self) -> (DuplexStream, JoinHandle<Result<()>>) {
        let (a, b) = tokio::io::duplex(128 * 1024);
        let r = self.router.clone();
        (a, tokio::spawn(async move { r.connection(b).await }))
    }
    fn inbox(&self, id: &str) -> Result<Inbox> {
        Inbox::open(self.t.path().join(format!("{id}.db")), id)
    }
}
fn msg(id: &str, to: &str, at: u64) -> Message {
    Message {
        message_id: id.into(),
        conversation_id: "edit".into(),
        recipient: to.into(),
        reply_to: None,
        kind: Kind::Request,
        text: format!("Review synthetic note {id}"),
        expires_at: at + 60,
    }
}
async fn wait<F, T>(mut f: F) -> Result<T>
where
    F: FnMut() -> Result<Option<T>>,
{
    timeout(Duration::from_secs(5), async {
        loop {
            if let Some(v) = f()? {
                return Ok(v);
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}
async fn delivered(i: &Inbox, id: &str) -> Result<Delivery> {
    wait(|| {
        Ok(i.messages(store::now())?
            .into_iter()
            .find(|d| d.message.message_id == id))
    })
    .await
}
async fn accepted(o: &RouterStore, p: &Policy, id: &str) -> Result<()> {
    wait(|| Ok(o.next(p, id, store::now())?.is_none().then_some(()))).await
}

#[tokio::test(flavor = "multi_thread")]
async fn three_peers_simultaneous_offline_and_reconnect() -> Result<()> {
    let mut f = Fixture::new()?;
    let wi = f.inbox("writer")?;
    let ri = f.inbox("reviewer")?;
    let ci = f.inbox("checker")?;
    let (a, ah) = f.link();
    let (b, bh) = f.link();
    let w = Peer::connect(a, Some(("writer", WRITER)), Some(wi.clone())).await?;
    let r = Peer::connect(b, Some(("reviewer", REVIEWER)), Some(ri.clone())).await?;
    assert_eq!(w.list().await?, ["reviewer"]);
    let t = store::now();
    let request = msg("assign", "reviewer", t);
    let incidental = msg("status", "writer", t);
    let (wr, rw) = tokio::join!(w.send(&request), r.send(&incidental));
    assert_eq!(wr?.state, "queued");
    assert_eq!(rw?.state, "queued");
    // A separate sending client exits; Writer's already-connected listener stays alive.
    let (s, sh) = f.link();
    let sender = Peer::connect(s, Some(("writer", WRITER)), None).await?;
    assert_eq!(sender.send(&request).await?.message_id, "assign");
    drop(sender);
    let _ = sh.await?;
    assert_eq!(delivered(&ri, "assign").await?.sender, "writer");
    assert_eq!(delivered(&wi, "status").await?.sender, "reviewer");
    let to_checker = msg("verify", "checker", t);
    // On the same idle reviewer link, with no human prompt in flight.
    r.send(&to_checker).await?;
    assert!(ci.messages(store::now())?.is_empty());
    drop(r);
    drop(w);
    let _ = ah.await?;
    let _ = bh.await?;
    f.router.outbox = RouterStore::open(f.t.path().join("router.db"))?;
    let (c, ch) = f.link();
    let check = Peer::connect(c, Some(("checker", CHECKER)), Some(ci.clone())).await?;
    let found = delivered(&ci, "verify").await?;
    let pol = Policy::load(&f.router.policy)?;
    accepted(&f.router.outbox, &pol, "checker").await?;
    let mut answer = msg("verified", "reviewer", t);
    answer.kind = Kind::Reply;
    answer.reply_to = Some(found.message.message_id);
    assert!(
        check
            .send(&msg("unauthorized", "reviewer", t))
            .await
            .is_err()
    );
    check.send(&answer).await?;
    drop(check);
    let _ = ch.await?;
    let (b, bh) = f.link();
    let r = Peer::connect(b, Some(("reviewer", REVIEWER)), Some(ri.clone())).await?;
    assert_eq!(delivered(&ri, "verified").await?.sender, "checker");
    accepted(&f.router.outbox, &pol, "reviewer").await?;
    let mut summary = msg("reviewed", "writer", t);
    summary.kind = Kind::Reply;
    summary.reply_to = Some("assign".into());
    r.send(&summary).await?;
    let (a, ah) = f.link();
    let w = Peer::connect(a, Some(("writer", WRITER)), Some(wi.clone())).await?;
    assert_eq!(delivered(&wi, "reviewed").await?.sender, "reviewer");
    assert_eq!(ci.messages(store::now())?.len(), 1);
    assert_eq!(ri.messages(store::now())?.len(), 2);
    assert_eq!(wi.messages(store::now())?.len(), 2);
    drop(w);
    drop(r);
    let _ = ah.await?;
    let _ = bh.await?;
    Ok(())
}

#[tokio::test]
async fn legacy_bad_credentials_and_sender_spoofing_are_separate() -> Result<()> {
    let f = Fixture::new()?;
    let (a, ah) = f.link();
    let old = Peer::connect(a, None, None).await?;
    assert!(old.list().await.is_err());
    assert!(
        old.send(&msg("unauth", "writer", store::now()))
            .await
            .is_err()
    );
    drop(old);
    let _ = ah.await?;
    let (b, bh) = f.link();
    assert!(
        Peer::connect(b, Some(("writer", REVIEWER)), None)
            .await
            .is_err()
    );
    let _ = bh.await?;
    let (c, ch) = f.link();
    let writer = Peer::connect(c, Some(("writer", WRITER)), None).await?;
    let mut forged = json!(msg("spoof", "reviewer", store::now()));
    forged["sender"] = json!("checker");
    assert!(
        writer
            .request("_soulsteads/team/send", forged)
            .await
            .is_err()
    );
    assert!(
        writer
            .send(&msg("different-team", "stranger", store::now()))
            .await
            .is_err()
    );
    let mut rotated = policy(f.t.path());
    rotated["agents"]["writer"]["token_sha256"] =
        json!(store::verifier("rotated fixture verifier 1234567890"));
    install(&f.router.policy, &rotated)?;
    assert!(writer.list().await.is_err());
    drop(writer);
    let _ = ch.await?;
    Ok(())
}

#[test]
fn durable_lost_ack_duplicate_expiry_and_revocation() -> Result<()> {
    let f = Fixture::new()?;
    let at = store::now();
    let p = Policy::load(&f.router.policy)?;
    let m = msg("one", "reviewer", at);
    let o = &f.router.outbox;
    assert_eq!(o.admit(&p, "writer", m.clone(), at)?.state, "queued");
    assert_eq!(o.admit(&p, "writer", m.clone(), at)?.state, "queued");
    let mut conflicting = m.clone();
    conflicting.text = "conflicting payload".into();
    assert!(o.admit(&p, "writer", conflicting, at).is_err());
    let d = o.next(&p, "reviewer", at)?.unwrap();
    let i = f.inbox("reviewer")?;
    assert!(i.accept(&d, at)?); // Intentionally lose the transport ACK.
    let restarted = RouterStore::open(o.0.clone())?;
    let i = f.inbox("reviewer")?;
    let replay = restarted.next(&p, "reviewer", at)?.unwrap();
    assert_eq!(d, replay);
    assert!(!i.accept(&replay, at)?);
    assert_eq!(i.messages(at)?.len(), 1);
    restarted.acknowledge("reviewer", &replay)?;
    assert_eq!(
        restarted.admit(&p, "writer", m.clone(), at)?.state,
        "accepted"
    );
    assert!(restarted.next(&p, "reviewer", at)?.is_none());
    let revoked = msg("revoked", "reviewer", at);
    restarted.admit(&p, "writer", revoked.clone(), at)?;
    let mut p = policy(f.t.path());
    p["agents"]["writer"]["allow"] = json!([]);
    install(&f.router.policy, &p)?;
    let p = Policy::load(&f.router.policy)?;
    assert!(restarted.next(&p, "reviewer", at)?.is_none());
    assert!(restarted.admit(&p, "writer", revoked, at + 61).is_err());
    assert!(i.messages(at + 61)?.is_empty());
    Ok(())
}

#[test]
fn queue_cap_and_same_message_id_on_separate_senders() -> Result<()> {
    let f = Fixture::new()?;
    let p = Policy::load(&f.router.policy)?;
    let o = &f.router.outbox;
    let at = store::now();
    for n in 0..64 {
        o.admit(&p, "writer", msg(&format!("id{n}"), "reviewer", at), at)?;
    }
    assert!(
        o.admit(&p, "writer", msg("overflow", "reviewer", at), at)
            .is_err()
    );
    assert!(
        o.admit(&p, "reviewer", msg("id0", "writer", at), at)
            .is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn rejects_oversized_line_before_json_parsing() -> Result<()> {
    let f = Fixture::new()?;
    let (mut io, r) = f.link();
    let _ = io.write_all(&vec![b'x'; 65_537]).await;
    assert!(timeout(Duration::from_secs(2), r).await.is_ok());
    Ok(())
}
