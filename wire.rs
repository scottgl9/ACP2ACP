use crate::store::{self, Delivery, Inbox, Message, Policy, Receipt, RouterStore};
use agent_client_protocol::{Agent, Client, ConnectionTo, Error, Lines, Responder, UntypedMessage};
use anyhow::{Result, ensure};
use futures::{Sink, Stream, StreamExt};
use serde_json::{Value, json};
use std::{
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{Notify, oneshot},
};

const EXT: &str = "soulsteads.team";
const SEND: &str = "_soulsteads/team/send";
const DELIVER: &str = "_soulsteads/team/deliver";
const TASK_RECEIPT: &str = "_soulsteads/team/task_receipt";
const QUESTION_CONTEXT: &str = "_soulsteads/team/question_context";
const CHILDREN: &str = "_soulsteads/team/children";
const LISTEN: &str = "_soulsteads/team/listen";
const READY: &str = "_soulsteads/team/ready";
const LIST: &str = "_soulsteads/team/list";
const MAX_LINE: usize = 64 * 1024;
const TIMEOUT: Duration = Duration::from_secs(6);

pub fn framing<T>(
    io: T,
) -> Lines<
    impl Sink<String, Error = io::Error> + Send,
    impl Stream<Item = Result<String, io::Error>> + Send,
>
where
    T: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (r, w) = tokio::io::split(io);
    let read = futures::stream::try_unfold(BufReader::new(r), |mut r| async move {
        let mut line = Vec::new();
        loop {
            let buf = r.fill_buf().await?;
            if buf.is_empty() {
                return if line.is_empty() {
                    Ok(None)
                } else {
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "partial ACP frame",
                    ))
                };
            }
            let eol = buf.iter().position(|b| *b == b'\n');
            let take = eol.map_or(buf.len(), |n| n + 1);
            if line.len() + take > MAX_LINE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "ACP frame too large",
                ));
            }
            line.extend_from_slice(&buf[..take]);
            r.consume(take);
            if eol.is_some() {
                break;
            }
        }
        let line =
            String::from_utf8(line).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(Some((line, r)))
    })
    .boxed();
    let write = Box::pin(futures::sink::unfold(w, |mut w, line: String| async move {
        if line.len() + 1 > MAX_LINE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ACP frame too large",
            ));
        }
        w.write_all(line.as_bytes()).await?;
        w.write_all(b"\n").await?;
        w.flush().await?;
        Ok(w)
    }));
    Lines::new(write, read)
}

enum Login {
    New,
    Legacy,
    Team { id: String, hash: String },
}

#[derive(Clone)]
pub struct Router {
    pub policy: PathBuf,
    pub outbox: RouterStore,
}

fn denied() -> Error {
    Error::new(-32010, "peer authorization or negotiation failed")
}
fn invalid() -> Error {
    Error::new(-32602, "invalid message parameters")
}
fn handling(e: anyhow::Error) -> Error {
    // Do not include SQLite details, paths, message bodies or credentials on the wire.
    let msg = match e.to_string().as_str() {
        "message ID conflict" => "message ID conflict",
        "router capacity reached" => "router capacity reached",
        "invalid or expired message" => "invalid or expired message",
        "route not allowed" | "return route not allowed" | "return route revoked" => {
            "route not allowed"
        }
        _ => "unable to process peer message",
    };
    Error::new(-32011, msg)
}

impl Router {
    pub async fn connection<T>(&self, io: T) -> Result<()>
    where
        T: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let inbox_state = Arc::new(Mutex::new(Login::New));
        let initialized = Arc::new(Notify::new());
        let s = inbox_state.clone();
        let n = initialized.clone();
        let subscribed = Arc::new(Notify::new());
        let signal = subscribed.clone();
        let router = self.clone();
        let pump = self.clone();
        Agent.builder().on_receive_request(
            async move |req:UntypedMessage, responder:Responder<Value>, _| {
                let result=if req.method=="initialize" {
                    let result=(||{
                        let mut state=s.lock().map_err(|_|denied())?;
                        if !matches!(*state,Login::New) {return Err(denied());}
                        if req.params["protocolVersion"].as_u64()!=Some(1) {return Err(invalid());}
                        let mut output=json!({"protocolVersion":1,"agentCapabilities":{}});
                        if let Some(ext)=req.params["_meta"].get(EXT) {
                            let id=ext["id"].as_str().filter(|v|store::valid_id(v)).ok_or_else(denied)?;
                            let token=ext["token"].as_str().filter(|v|(32..=128).contains(&v.len())).ok_or_else(denied)?;
                            if ext["version"]!=1 {return Err(denied());}
                            let hash=store::verifier(token);
                            let p=Policy::load(&router.policy).map_err(|_|denied())?;
                            if !p.authenticated(id,&hash) {return Err(denied());}
                            *state=Login::Team{id:id.into(),hash};
                            output["_meta"]=json!({EXT:{"version":1}});
                        } else {
                            *state=Login::Legacy;
                        }
                        Ok(output)
                    })();
                    // Writer enqueue precedes waking the delivery task.
                    let ok=result.is_ok();
                    let answer=responder.respond_with_result(result);
                    if ok {n.notify_one();}
                    return answer;
                } else if req.method==SEND || req.method==LIST || req.method==READY || req.method==LISTEN || req.method==CHILDREN || req.method==QUESTION_CONTEXT || req.method==TASK_RECEIPT {
                    let router=router.clone();
                    let auth=s.lock().ok().and_then(|state|match &*state {
                        Login::Team{id,hash,..}=>Some((id.clone(),hash.clone())), _=>None,
                    });
                    let Some((id,hash))=auth else {return responder.respond_with_error(denied());};
                    let subscribe=req.method==LISTEN;
                    let result=tokio::task::spawn_blocking(move||{
                        let p=Policy::load(&router.policy).map_err(|_|denied())?;
                        if !p.authenticated(&id,&hash) {return Err(denied());}
                        if req.method==LISTEN {return Ok(json!({"listening":true}));}
                        if req.method==LIST {return Ok(json!({"agents":p.directory(&id),"peers":p.peer_cards(&id)}));}
                        if req.method==TASK_RECEIPT {
                            let key=req.params["id"].as_str().filter(|v|store::valid_id(v)).ok_or_else(invalid)?;
                            return router.outbox.task_receipt(&id,key,store::now()).map_err(handling);
                        }
                        if req.method==QUESTION_CONTEXT {
                            let sender=req.params["sender"].as_str().filter(|x|store::valid_id(x)).ok_or_else(invalid)?;
                            let key=req.params["id"].as_str().filter(|x|store::valid_id(x)).ok_or_else(invalid)?;
                            return router.outbox.question_context(&id,sender,key,store::now()).map_err(handling);
                        }
                        if req.method==CHILDREN {
                            let parent=serde_json::from_value(req.params["parent"].clone()).map_err(|_|invalid())?;
                            let ids=serde_json::from_value::<Vec<String>>(req.params["ids"].clone()).map_err(|_|invalid())?;
                            return Ok(json!(router.outbox.children(&p,&id,&parent,&ids,store::now()).map_err(handling)?));
                        }
                        if req.method==READY {
                            let sender=req.params["sender"].as_str().filter(|x|store::valid_id(x)).ok_or_else(invalid)?;
                            let key=req.params["id"].as_str().filter(|x|store::valid_id(x)).ok_or_else(invalid)?;
                            let ready=router.outbox.ready_for(&id,sender,key,store::now()).map_err(handling)?;
                            return Ok(json!({"ready":ready}));
                        }
                        let m=serde_json::from_value(req.params).map_err(|_|invalid())?;
                        let r=router.outbox.admit(&p,&id,m,store::now()).map_err(handling)?;
                        Ok(json!(r))
                    }).await.unwrap_or_else(|_|Err(Error::internal_error()));
                    if subscribe && result.is_ok() {
                        let sent=responder.respond_with_result(result);
                        signal.notify_one();
                        return sent;
                    }
                    result
                } else {Err(Error::method_not_found())};
                responder.respond_with_result(result)
            }, agent_client_protocol::on_receive_request!(),
        ).connect_with(framing(io),async move|cx| {
            tokio::select!{
                _=cx.incoming_closed()=>return Ok(()),
                res=tokio::time::timeout(TIMEOUT, initialized.notified())=>if res.is_err(){return Ok(());},
            }
            let auth=inbox_state.lock().ok().and_then(|s|match &*s {
                Login::Team{id,hash}=>Some((id.clone(),hash.clone())), _=>None,
            });
            if let Some((id,hash))=auth {
                // The client confirms its initialize reply before subscribing.
                tokio::select!{
                    _=cx.incoming_closed()=>return Ok(()),
                    _=subscribed.notified()=>{},
                }
                loop {
                    let (router,lookup_id,hash)=(pump.clone(),id.clone(),hash.clone());
                    let decision=tokio::task::spawn_blocking(move|| {
                        let p=Policy::load(&router.policy).ok()?;
                        if !p.authenticated(&lookup_id,&hash) {return None;}
                        Some(router.outbox.next(&p,&lookup_id,store::now()))
                    }).await.map_err(|_|Error::internal_error())?;
                    match decision {
                        None=>break, // credential removed or rotated
                        Some(Ok(Some(d)))=>{
                            let rq=UntypedMessage::new(DELIVER,&d)?;
                            let accepted=tokio::time::timeout(TIMEOUT,cx.send_request(rq).block_task()).await;
                            match accepted {
                                Ok(Ok(v)) if v["accepted"]==true && v["id"]==d.message.message_id=>{
                                    let outbox=pump.outbox.clone();
                                    let id=id.clone();
                                    tokio::task::spawn_blocking(move||outbox.acknowledge(&id,&d)).await
                                        .map_err(|_|Error::internal_error())?.map_err(|_|Error::internal_error())?;
                                }
                                // No receipt: keep queued. Disconnect to avoid accumulating
                                // unresolved requests. The receiver may have already persisted it.
                                _=>break,
                            }
                        }
                        Some(Ok(None))=>{},
                        Some(Err(_))=>break,
                    }
                    tokio::select!{
                        _=cx.incoming_closed()=>break,
                        _=tokio::time::sleep(Duration::from_millis(150))=>{},
                    }
                }
            } else { cx.incoming_closed().await; }
            Ok(())
        }).await?;
        Ok(())
    }
}

pub struct Peer {
    pub cx: ConnectionTo<Agent>,
    task: tokio::task::JoinHandle<Result<(), Error>>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Peer {
    pub async fn connect<T>(
        io: T,
        credential: Option<(&str, &str)>,
        inbox: Option<Inbox>,
    ) -> Result<Self>
    where
        T: AsyncRead + AsyncWrite + Send + Unpin + 'static,
    {
        let (tx, rx) = oneshot::channel();
        let negotiated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = negotiated.clone();
        let receive = inbox.is_some();
        let task = tokio::spawn(async move {
            Client
                .builder()
                .on_receive_request(
                    async move |rq: UntypedMessage, responder: Responder<Value>, _| {
                        if rq.method != DELIVER || !flag.load(std::sync::atomic::Ordering::Acquire)
                        {
                            return responder.respond_with_error(Error::method_not_found());
                        }
                        let Some(inbox) = inbox.clone() else {
                            return responder.respond_with_error(denied());
                        };
                        let Ok(d) = serde_json::from_value::<Delivery>(rq.params) else {
                            return responder.respond_with_error(invalid());
                        };
                        let result = tokio::task::spawn_blocking(move || {
                            inbox.accept(&d, store::now()).map_err(handling)?;
                            Ok(json!({"accepted":true,"id":d.message.message_id}))
                        })
                        .await
                        .unwrap_or_else(|_| Err(Error::internal_error()));
                        responder.respond_with_result(result)
                    },
                    agent_client_protocol::on_receive_request!(),
                )
                .connect_with(framing(io), async move |cx| {
                    let _ = tx.send(cx.clone());
                    cx.incoming_closed().await;
                    Ok(())
                })
                .await
        });
        let cx = match tokio::time::timeout(TIMEOUT, rx).await {
            Ok(Ok(cx)) => cx,
            _ => {
                task.abort();
                anyhow::bail!("ACP connection did not start");
            }
        };
        let peer = Self { cx, task };
        let mut init = json!({"protocolVersion":1});
        if let Some((id, token)) = credential {
            init["_meta"] = json!({EXT:{"version":1,"id":id,"token":token}});
        }
        let response = peer.request("initialize", init).await?;
        ensure!(response["protocolVersion"] == 1, "not ACP v1");
        ensure!(
            credential.is_none() || response["_meta"][EXT]["version"] == 1,
            "peer extension not negotiated"
        );
        negotiated.store(credential.is_some(), std::sync::atomic::Ordering::Release);
        if receive && credential.is_some() {
            ensure!(
                peer.request(LISTEN, json!({})).await?["listening"] == true,
                "peer delivery subscription rejected"
            );
        }
        Ok(peer)
    }

    pub async fn request(&self, method: &str, args: Value) -> Result<Value> {
        Ok(tokio::time::timeout(
            TIMEOUT,
            self.cx
                .send_request(UntypedMessage::new(method, args)?)
                .block_task(),
        )
        .await??)
    }
    pub async fn send(&self, message: &Message) -> Result<Receipt> {
        Ok(serde_json::from_value(
            self.request(SEND, json!(message)).await?,
        )?)
    }
    pub async fn list(&self) -> Result<Vec<String>> {
        Ok(serde_json::from_value(
            self.request(LIST, json!({})).await?["agents"].clone(),
        )?)
    }
    pub async fn peer_cards(&self) -> Result<Value> {
        let value = self.request(LIST, json!({})).await?;
        Ok(value
            .get("peers")
            .cloned()
            .unwrap_or_else(|| value["agents"].clone()))
    }
    pub async fn task_receipt(&self, id: &str) -> Result<Value> {
        self.request(TASK_RECEIPT, json!({"id":id})).await
    }
    pub async fn question_context(&self, d: &Delivery) -> Result<Value> {
        self.request(
            QUESTION_CONTEXT,
            json!({"sender":d.sender,"id":d.message.message_id}),
        )
        .await
    }
    pub async fn child_handles(
        &self,
        source: &Delivery,
        ids: &[String],
    ) -> Result<Vec<crate::coordination::Child>> {
        Ok(serde_json::from_value(self.request(CHILDREN,json!({
            "parent":{"sender":source.sender,"message_id":source.message.message_id},"ids":ids
        })).await?)?)
    }
    pub async fn ready(&self, d: &Delivery) -> Result<bool> {
        Ok(self
            .request(READY, json!({"sender":d.sender,"id":d.message.message_id}))
            .await?["ready"]
            == true)
    }
    pub async fn wait_closed(&self) {
        self.cx.incoming_closed().await;
    }
}
