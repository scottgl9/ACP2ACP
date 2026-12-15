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
        delegated_from: None,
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

#[tokio::test]
async fn worker_process_keeps_peer_input_separate_from_permissions_and_replay() -> Result<()> {
    let f = Fixture::new()?;
    let at = store::now();
    let i = f.inbox("reviewer")?;
    let d = Delivery {
        sender: "writer".into(),
        message: msg("claim", "reviewer", at),
        hops: 0,
    };
    i.accept(&d, at)?;
    assert_eq!(i.reserve(at)?, Some(d.clone()));
    assert!(f.inbox("reviewer")?.reserve(at).is_err());
    let script = f.t.path().join("standard_acp_fixture.py");
    std::fs::write(
        &script,
        r#"
import sys,json
def send(msg):
    print(json.dumps(dict(jsonrpc='2.0',**msg)),flush=True)
for line in sys.stdin:
    q=json.loads(line)
    if q.get('method')=='initialize':
        send(dict(id=q['id'],result=dict(protocolVersion=1,agentCapabilities={})))
    if q.get('method')=='session/new':
        assert q['params']['mcpServers']==[]
        send(dict(id=q['id'],result=dict(sessionId='local-fixture')))
    if q.get('method')=='session/prompt':
        assert 'Review synthetic note claim' in q['params']['prompt'][0]['text']
        send(dict(id='permission',method='session/request_permission',params={}))
        denied=json.loads(sys.stdin.readline())
        assert denied['result']['outcome']['outcome']=='cancelled'
        send(dict(method='session/update',params=dict(sessionId='local-fixture',update=dict(sessionUpdate='agent_message_chunk',content=dict(type='text',text='Checked the synthetic note.')))))
        send(dict(id=q['id'],result=dict(stopReason='end_turn')))
"#,
    )?;
    let reply = crate::worker::prompt(
        f.t.path(),
        Path::new("/usr/bin/python3"),
        &[script.into_os_string()],
        &d.message.text,
    )
    .await?;
    assert_eq!(reply, "Checked the synthetic note.");
    i.finish(&d, Some(reply))?;
    assert!(!i.accept(&d, at)?);
    assert!(i.reserve(at)?.is_none());
    let jobs = i.work()?;
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status, "ready");
    let answer = jobs[0].reply.clone().unwrap();
    assert_eq!(answer.reply_to.as_deref(), Some("claim"));
    let reopened = f.inbox("reviewer")?;
    assert_eq!(reopened.work()?[0].reply, Some(answer));
    reopened.sent(&d)?;
    assert_eq!(reopened.work()?[0].status, "sent");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn four_profile_peers_delegate_via_mcp_and_acp() -> Result<()> {
    use rmcp::{ServiceExt, model::CallToolRequestParam};
    let f = Fixture::new()?;
    let fixture_ids = ["pi", "opencode", "codex", "claude-code"];
    let mut policies = serde_json::Map::new();
    for n in 0..4 {
        let id = fixture_ids[n];
        let token = format!("fixture-only-secret-at-least-32-bytes-{id}");
        policies.insert(
            id.into(),
            json!({"team":"desk","token_sha256":store::verifier(&token),
            "allow":[fixture_ids[(n+1)%4]]}),
        );
    }
    install(&f.router.policy, &json!({"agents":policies}))?;
    let mut peers = Vec::new();
    let mut inboxes = Vec::new();
    for id in fixture_ids {
        let inbox = f.inbox(id)?;
        let (a, h) = f.link();
        let token = format!("fixture-only-secret-at-least-32-bytes-{id}");
        peers.push((
            std::sync::Arc::new(Peer::connect(a, Some((id, &token)), Some(inbox.clone())).await?),
            h,
        ));
        inboxes.push(inbox);
    }
    let at = store::now();
    peers[0].0.send(&msg("leg0", fixture_ids[1], at)).await?;
    for i in 1..=3 {
        let d = delivered(&inboxes[i], &format!("leg{}", i - 1)).await?;
        let pol = Policy::load(&f.router.policy)?;
        accepted(&f.router.outbox, &pol, fixture_ids[i]).await?;
        assert_eq!(inboxes[i].reserve(at)?, Some(d.clone()));
        let (server, client) = tokio::io::duplex(16 * 1024);
        let tools =
            crate::team_mcp::TeamTools::new(peers[i].0.clone(), d.clone(), inboxes[i].clone());
        let serve = tokio::spawn(async move {
            tools.serve(server).await?.waiting().await?;
            Ok::<_, anyhow::Error>(())
        });
        let c = ().serve(client).await?;
        let tools = c.list_tools(Default::default()).await?.tools;
        assert_eq!(tools.len(), 4);
        let args = json!({"recipient":fixture_ids[(i+1)%4],"message_id":format!("leg{i}"),"text":"Check synthetic note"});
        let q = CallToolRequestParam {
            name: "send_peer".into(),
            arguments: args.as_object().cloned(),
        };
        let outcome = c.call_tool(q).await?;
        assert_ne!(outcome.is_error, Some(true));
        inboxes[i].finish(&d, Some("Checked.".into()))?;
        let dir = c
            .call_tool(CallToolRequestParam {
                name: "list_peers".into(),
                arguments: None,
            })
            .await;
        assert!(dir.is_err() || dir?.is_error == Some(true));
        c.cancel().await?;
        serve.await??;
    }
    let final_leg = delivered(&inboxes[0], "leg3").await?;
    assert_eq!(final_leg.sender, "claude-code");
    assert_eq!(final_leg.hops, 3);
    for (p, h) in peers {
        drop(p);
        let _ = h.await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn all_twelve_directed_harness_pairs_deliver_to_the_intended_peer() -> Result<()> {
    let f = Fixture::new()?;
    let roles = ["pi", "opencode", "codex", "claude-code"];
    let mut policies = serde_json::Map::new();
    for id in roles {
        let token = format!("fixture-only-capability-non-secret-{id}");
        let grants = roles
            .iter()
            .copied()
            .filter(|other| *other != id)
            .collect::<Vec<_>>();
        policies.insert(
            id.into(),
            json!({"team":"desk","token_sha256":store::verifier(&token),"allow":grants}),
        );
    }
    install(&f.router.policy, &json!({"agents":policies}))?;
    let mut connected = Vec::new();
    for id in roles {
        let inbox = f.inbox(id)?;
        let (io, h) = f.link();
        let token = format!("fixture-only-capability-non-secret-{id}");
        connected.push((
            Peer::connect(io, Some((id, &token)), Some(inbox.clone())).await?,
            inbox,
            h,
        ));
    }
    let at = store::now();
    let mut sends = Vec::new();
    for (a, sender) in roles.iter().enumerate() {
        for (b, recipient) in roles.iter().enumerate() {
            if a == b {
                continue;
            }
            let peer = &connected[a].0;
            let message = msg(&format!("{sender}-to-{recipient}"), recipient, at);
            sends.push(async move { peer.send(&message).await });
        }
    }
    for receipt in futures::future::join_all(sends).await {
        assert_eq!(receipt?.state, "queued");
    }
    for (idx, recipient) in roles.iter().enumerate() {
        let inbox = &connected[idx].1;
        for sender in roles.iter().filter(|id| *id != recipient) {
            let delivery = delivered(inbox, &format!("{sender}-to-{recipient}")).await?;
            assert_eq!(&delivery.sender, sender);
            assert_eq!(&delivery.message.recipient, recipient);
        }
        assert_eq!(inbox.messages(store::now())?.len(), 3);
    }
    for (p, _, h) in connected {
        drop(p);
        let _ = h.await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_addressed_agent_coordinates_and_answers_questions_while_waiting() -> Result<()> {
    use rmcp::{ServiceExt, model::CallToolRequestParam};
    use std::sync::Arc;
    for (owner, ot, helper, ht) in [
        ("writer", WRITER, "reviewer", REVIEWER),
        ("reviewer", REVIEWER, "writer", WRITER),
    ] {
        let f = Fixture::new()?;
        let mut p = policy(f.t.path());
        p["agents"]["checker"]["allow"] = json!([owner]);
        p["agents"][owner]["allow"] = json!([helper]);
        p["agents"][helper]["allow"] = json!([]);
        p["agents"][helper]["description"] =
            json!("Good at checking examples and explaining ambiguity");
        install(&f.router.policy, &p)?;
        let (wire, ow) = f.link();
        let oi = f.inbox(owner)?;
        let o = Arc::new(Peer::connect(wire, Some((owner, ot)), Some(oi.clone())).await?);
        let (wire, hw) = f.link();
        let hi = f.inbox(helper)?;
        let h = Arc::new(Peer::connect(wire, Some((helper, ht)), Some(hi.clone())).await?);
        let (wire, uw) = f.link();
        let ui = f.inbox("checker")?;
        let u = Peer::connect(wire, Some(("checker", CHECKER)), Some(ui.clone())).await?;
        let at = store::now();
        let mut brief = msg("original", owner, at);
        brief.text = "Check the documentation for clear setup instructions.".into();
        u.send(&brief).await?;
        let root = delivered(&oi, "original").await?;
        wait(|| {
            Ok(f.router
                .outbox
                .ready_for(owner, &root.sender, &root.message.message_id, store::now())?
                .then_some(()))
        })
        .await?;
        assert_eq!(oi.reserve(at)?, Some(root.clone()));

        let (srv, cli) = tokio::io::duplex(16384);
        let tools = crate::team_mcp::TeamTools::new(o.clone(), root.clone(), oi.clone());
        let os = tokio::spawn(async move {
            tools.serve(srv).await?.waiting().await?;
            Ok::<_, anyhow::Error>(())
        });
        let c = ().serve(cli).await?;
        let call = |name: &'static str, args: Value| CallToolRequestParam {
            name: name.into(),
            arguments: args.as_object().cloned(),
        };
        let directory = o.peer_cards().await?;
        assert_eq!(directory[0]["id"], helper);
        assert!(
            directory[0]["description"]
                .as_str()
                .unwrap()
                .contains("checking examples")
        );
        c.call_tool(call("send_peer",json!({"recipient":helper,"message_id":"check-example","text":"Review the installation example."}))).await?;
        c.call_tool(call(
            "wait_for_peers",
            json!({"request_ids":["check-example"],"timeout_seconds":20}),
        ))
        .await?;
        oi.finish(&root, Some("Waiting on a teammate".into()))?;
        assert_eq!(oi.work()?[0].status, "waiting");
        assert!(!oi.active_generation(&root, 0)?);
        assert!(oi.work()?[0].reply.is_none());
        c.cancel().await?;
        os.await??;

        let child = delivered(&hi, "check-example").await?;
        wait(|| {
            Ok(f.router
                .outbox
                .ready_for(
                    helper,
                    &child.sender,
                    &child.message.message_id,
                    store::now(),
                )?
                .then_some(()))
        })
        .await?;
        assert_eq!(hi.reserve(at)?, Some(child.clone()));
        assert!(h.list().await?.is_empty()); // No standing reverse grant.
        let (srv, cli) = tokio::io::duplex(16384);
        let tools = crate::team_mcp::TeamTools::new(h.clone(), child.clone(), hi.clone());
        let hs = tokio::spawn(async move {
            tools.serve(srv).await?.waiting().await?;
            Ok::<_, anyhow::Error>(())
        });
        let ch = ().serve(cli).await?;
        ch.call_tool(call(
            "ask_assigner",
            json!({"message_id":"q1","kind":"clarification","text":"Which OS matters?"}),
        ))
        .await?;
        ch.call_tool(call(
            "ask_assigner",
            json!({"message_id":"q2","kind":"feedback","text":"Would a short table work?"}),
        ))
        .await?;
        let q=ch.call_tool(call("ask_assigner",json!({"message_id":"extra","kind":"clarification","text":"Unbounded second question?"}))).await;
        assert!(q.is_err() || q?.is_error == Some(true));
        ch.call_tool(call(
            "wait_for_peers",
            json!({"request_ids":["q1","q2"],"timeout_seconds":15}),
        ))
        .await?;
        hi.finish_turn(
            &child,
            0,
            Some("Waiting for clarification and draft feedback".into()),
        )?;
        ch.cancel().await?;
        hs.await??;
        for (qid, kind, text) in [
            ("q1", Kind::Clarification, "Focus on Linux."),
            ("q2", Kind::Feedback, "The table is good."),
        ] {
            let q = delivered(&oi, qid).await?;
            assert_eq!(q.message.kind, kind);
            let qclaim = oi.reserve(at)?.unwrap();
            assert_eq!(qclaim, q);
            wait(|| {
                Ok(f.router
                    .outbox
                    .ready_for(owner, &q.sender, &q.message.message_id, store::now())?
                    .then_some(()))
            })
            .await?;
            let ctx = o.question_context(&q).await?;
            assert_eq!(ctx["asked_by"], helper);
            assert_eq!(ctx["original_task"], brief.text);
            assert_eq!(ctx["delegated_task"], "Review the installation example.");
            oi.finish(&q, Some(text.into()))?;
            let answer = oi
                .work()?
                .into_iter()
                .find(|x| x.source == q)
                .unwrap()
                .reply
                .unwrap();
            o.send(&answer).await?;
            oi.sent(&q)?;
        }
        let next = wait(|| hi.reserve_continuation(store::now())).await?;
        assert_eq!(next.task, child);
        assert_eq!(next.answers.len(), 2);
        assert!(next.prompt()?.contains("Focus on Linux."));
        assert!(next.prompt()?.contains("The table is good."));
        assert!(!hi.active_generation(&child, 0)?);
        assert!(hi.active_generation(&child, 1)?);
        assert!(hi.reserve_continuation(at).is_err()); // No parallel second continuation.
        hi.finish_turn(
            &child,
            next.generation,
            Some("The Linux setup example is ready for the table.".into()),
        )?;
        let reply = hi.work()?[0].reply.clone().unwrap();
        h.send(&reply).await?;
        let resumed = wait(|| oi.reserve_continuation(store::now())).await?;
        assert_eq!(resumed.task, root);
        assert!(resumed.prompt()?.contains("Linux setup example"));
        oi.finish_turn(
            &root,
            resumed.generation,
            Some("Final result: show a Linux setup table.".into()),
        )?;
        let summary = oi
            .work()?
            .into_iter()
            .find(|x| x.source == root)
            .unwrap()
            .reply
            .unwrap();
        o.send(&summary).await?;
        let final_answer = delivered(&ui, &summary.message_id).await?;
        assert_eq!(final_answer.sender, owner);
        assert_eq!(final_answer.message.reply_to.as_deref(), Some("original"));
        drop(h);
        drop(o);
        drop(u);
        let _ = ow.await?;
        let _ = hw.await?;
        let _ = uw.await?;
    }
    Ok(())
}

#[test]
fn waiting_is_durable_ignores_wrong_sender_and_resumes_once_on_timeout() -> Result<()> {
    let f = Fixture::new()?;
    let at = store::now();
    let w = f.inbox("writer")?;
    let root = Delivery {
        sender: "checker".into(),
        message: msg("task", "writer", at),
        hops: 0,
    };
    w.accept(&root, at)?;
    assert_eq!(w.reserve(at)?, Some(root.clone()));
    w.plan_wait(
        &root,
        &[crate::coordination::Child {
            id: "delegate".into(),
            recipient: "reviewer".into(),
        }],
        5,
        at,
    )?;
    w.finish(&root, Some("Draft".into()))?;
    let w = f.inbox("writer")?;
    let mut wrong = msg("unrelated", "writer", at);
    wrong.reply_to = Some("delegate".into());
    wrong.kind = Kind::Reply;
    w.accept(
        &Delivery {
            sender: "stranger".into(),
            message: wrong,
            hops: 1,
        },
        at,
    )?;
    assert!(w.reserve_continuation(at + 4)?.is_none());
    let resumed = w.reserve_continuation(at + 5)?.unwrap();
    assert_eq!(resumed.task, root);
    assert!(resumed.answers.is_empty());
    assert_eq!(resumed.missing[0].recipient, "reviewer");
    assert!(f.inbox("writer")?.reserve_continuation(at + 6).is_err());
    w.finish_turn(
        &root,
        resumed.generation,
        Some("Reviewer timed out.".into()),
    )?;
    assert!(w.reserve_continuation(at + 7)?.is_none());
    Ok(())
}

#[test]
fn checkpoints_survive_restarts_across_three_stages_and_reject_stale_turns() -> Result<()> {
    use crate::coordination::{Child, MAX_WAITS};
    let f = Fixture::new()?;
    let at = store::now();
    let d = Delivery {
        sender: "checker".into(),
        message: msg("long-task", "writer", at),
        hops: 0,
    };
    f.inbox("writer")?.accept(&d, at)?;
    assert_eq!(f.inbox("writer")?.reserve(at)?, Some(d.clone()));
    for round in 0..MAX_WAITS {
        let inbox = f.inbox("writer")?;
        let handle = Child {
            id: format!("phase-{round}"),
            recipient: "reviewer".into(),
        };
        assert!(inbox.active_generation(&d, round)?);
        if round > 0 {
            assert!(!inbox.active_generation(&d, round - 1)?);
            assert!(
                inbox
                    .finish_turn(&d, round - 1, Some("stale completion".into()))
                    .is_err()
            );
            let old = Child {
                id: "phase-0".into(),
                recipient: "reviewer".into(),
            };
            assert!(inbox.plan_wait_for(&d, round, &[old], 5, at).is_err());
        }
        inbox.plan_wait_for(&d, round, std::slice::from_ref(&handle), 5, at)?;
        inbox.finish_turn(&d, round, Some(format!("Draft phase {round}")))?;
        let notice = inbox.notices(at)?.pop().unwrap();
        assert!(notice.text.contains(&format!("Stage {}", round + 1)));
        let restarted = f.inbox("writer")?;
        assert_eq!(restarted.notices(at)?, [notice.clone()]);
        restarted.notice_sent(&notice.message_id)?;
        assert!(restarted.reserve_continuation(at)?.is_none());
        let mut reply = msg(&format!("result-{round}"), "writer", at);
        reply.kind = Kind::Reply;
        reply.reply_to = Some(handle.id);
        reply.text = format!("Separate proof {round}");
        restarted.accept(
            &Delivery {
                sender: "reviewer".into(),
                message: reply,
                hops: 1,
            },
            at,
        )?;
        let c = restarted.reserve_continuation(at)?.unwrap();
        assert_eq!(c.generation, round + 1);
        assert_eq!(c.history.len(), usize::from(round));
        assert_eq!(c.answers.len(), 1);
        for old in 0..=round {
            assert!(c.prompt()?.contains(&format!("Separate proof {old}")));
        }
        assert!(f.inbox("writer")?.reserve_continuation(at).is_err());
        // No terminal reply exists during these suspended or active stages.
        assert!(restarted.work()?[0].reply.is_none());
    }
    let inbox = f.inbox("writer")?;
    let extra = Child {
        id: "too-many".into(),
        recipient: "reviewer".into(),
    };
    assert!(inbox.plan_wait_for(&d, MAX_WAITS, &[extra], 5, at).is_err());
    inbox.finish_turn(
        &d,
        MAX_WAITS,
        Some("Final result uses all three checkpoints.".into()),
    )?;
    assert_eq!(inbox.work()?[0].status, "ready");
    assert!(inbox.notices(at)?.is_empty());
    Ok(())
}

#[test]
fn task_receipt_is_visible_only_to_its_original_requester() -> Result<()> {
    let f = Fixture::new()?;
    let at = store::now();
    let p = Policy::load(&f.router.policy)?;
    let o = &f.router.outbox;
    let d = msg("track-me", "reviewer", at);
    o.admit(&p, "writer", d.clone(), at)?;
    assert_eq!(
        o.task_receipt("writer", &d.message_id, at)?["delivery_state"],
        "queued"
    );
    assert!(o.task_receipt("reviewer", &d.message_id, at).is_err());
    o.acknowledge("reviewer", &o.next(&p, "reviewer", at)?.unwrap())?;
    let mut update = msg("checkpoint", "writer", at);
    update.kind = Kind::Update;
    update.reply_to = Some(d.message_id.clone());
    o.admit(&p, "reviewer", update, at)?;
    let receipt = o.task_receipt("writer", &d.message_id, at)?;
    assert_eq!(receipt["delivery_state"], "accepted");
    assert_eq!(receipt["updates"].as_array().unwrap().len(), 1);
    assert_eq!(receipt["milestones"], json!(["accepted"]));
    assert!(receipt.get("text").is_none());
    let mut last = msg("terminal", "writer", at);
    last.kind = Kind::Reply;
    last.reply_to = Some(d.message_id.clone());
    o.admit(&p, "reviewer", last, at)?;
    assert_eq!(
        o.task_receipt("writer", &d.message_id, at)?["delivery_state"],
        "reply_queued"
    );
    while let Some(accept) = o.next(&p, "writer", at)? {
        o.acknowledge("writer", &accept)?;
    }
    assert_eq!(
        o.task_receipt("writer", &d.message_id, at)?["delivery_state"],
        "reply_delivered"
    );
    Ok(())
}
