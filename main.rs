mod agent;
mod workboard;
#[cfg(not(unix))]
compile_error!("ACP2ACP currently supports Unix only");
use acp2acp::{
    store::{self, Inbox, Message, Policy, RouterStore},
    wire::{Peer, Router},
    worker,
};
use anyhow::{Context, Result, bail, ensure};
use std::{
    env,
    io::Read,
    os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{UnixListener, UnixStream},
    sync::Semaphore,
    task::JoinSet,
};

fn private_dir(p: &Path) -> Result<()> {
    if !p.exists() {
        match std::fs::DirBuilder::new().mode(0o700).create(p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
    }
    let m = std::fs::symlink_metadata(p)?;
    ensure!(
        m.is_dir() && m.mode() & 0o777 == 0o700 && m.uid() == unsafe { libc::geteuid() },
        "private state directory must be owned by this account and mode 0700"
    );
    Ok(())
}
fn read_bounded(source: impl Read, limit: usize) -> Result<String> {
    let mut bytes = Vec::new();
    source.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= limit, "input too large");
    Ok(String::from_utf8(bytes)?)
}
fn secret(path: &Path) -> Result<String> {
    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let m = f.metadata()?;
    ensure!(
        m.is_file() && m.uid() == unsafe { libc::geteuid() } && m.mode() & 0o077 == 0,
        "credential file must be owned by this account and private"
    );
    let s = read_bounded(f, 256)?.trim().to_owned();
    ensure!(
        (32..=128).contains(&s.len()),
        "credential must be 32–128 bytes"
    );
    Ok(s)
}
use std::os::unix::fs::OpenOptionsExt;

async fn serve(dir: PathBuf) -> Result<()> {
    private_dir(&dir)?;
    let policy = dir.join("policy.json");
    Policy::load(&policy).context("read policy.json")?;
    // Refuse even a stale path. Never unlink another listening router's socket.
    let socket = dir.join("router.sock");
    let listener=UnixListener::bind(&socket).context("bind router.sock (remove a stale socket only after confirming the previous router stopped)")?;
    struct SocketGuard(PathBuf, u64, u64);
    impl Drop for SocketGuard {
        fn drop(&mut self) {
            if std::fs::symlink_metadata(&self.0)
                .is_ok_and(|m| m.dev() == self.1 && m.ino() == self.2)
            {
                let _ = std::fs::remove_file(&self.0);
            }
        }
    }
    let m = std::fs::symlink_metadata(&socket)?;
    let _guard = SocketGuard(socket.clone(), m.dev(), m.ino());
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
    let outbox = RouterStore::open(dir.join("router.sqlite3"))?;
    let router = Router { policy, outbox };
    let cap = Arc::new(Semaphore::new(32));
    let mut tasks = JoinSet::new();
    eprintln!("ACP2ACP router ready");
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            r=&mut interrupt=>{r?;break;},
            _=terminate.recv()=>break,
            r=listener.accept()=>{
                let (stream,_)=r?;
                let Ok(p)=cap.clone().try_acquire_owned() else {drop(stream);continue;};
                let router=router.clone();
                tasks.spawn(async move{let _p=p;let _=router.connection(stream).await;});
            },
            Some(_)=tasks.join_next(),if !tasks.is_empty()=>{},
        }
    }
    tasks.shutdown().await;
    Ok(())
}

fn usage() -> &'static str {
    "Usage:\n  acp2acp serve ROUTER_DIR\n  acp2acp hash-token < TOKEN_FILE\n  acp2acp list SOCKET PEER TOKEN_FILE\n  acp2acp ask SOCKET PEER TOKEN_FILE RECIPIENT [--ttl-seconds N] < TASK.txt\n  acp2acp receipt SOCKET PEER TOKEN_FILE REQUEST_ID\n  acp2acp workboard-sync CONFIG.json [--watch]\n  acp2acp send SOCKET PEER TOKEN_FILE < MESSAGE.json\n  acp2acp listen SOCKET PEER TOKEN_FILE INBOX_DIR\n  acp2acp inbox PEER INBOX_DIR\n  acp2acp work PEER INBOX_DIR\n  acp2acp run-once PEER INBOX_DIR WORKSPACE -- ABSOLUTE_HARNESS [ARGS...]\n  acp2acp publish SOCKET PEER TOKEN_FILE INBOX_DIR\n  acp2acp agent SOCKET PEER TOKEN_FILE INBOX_DIR PROFILE.json"
}
#[tokio::main]
async fn main() -> Result<()> {
    let a: Vec<String> = env::args().skip(1).collect();
    match a.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["--help"] | ["-h"] => println!("{}", usage()),
        ["serve", dir] => serve(PathBuf::from(dir)).await?,
        ["hash-token"] => {
            let t = read_bounded(std::io::stdin(), 256)?;
            let t = t.trim();
            ensure!(
                (32..=128).contains(&t.len()),
                "credential must be 32–128 bytes"
            );
            println!("{}", store::verifier(t));
        }
        ["inbox", peer, dir] => {
            private_dir(Path::new(dir))?;
            let inbox = Inbox::open(Path::new(dir).join("inbox.sqlite3"), peer)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&inbox.messages(store::now())?)?
            );
        }
        ["ask", socket, peer, token, recipient, options @ ..] => {
            let ttl: u64 = match options {
                [] => 3600,
                ["--ttl-seconds", value] => value.parse().context("TTL must be seconds")?,
                _ => bail!("use --ttl-seconds N after the recipient"),
            };
            ensure!(
                (60..=86_400).contains(&ttl),
                "TTL must be 60 to 86400 seconds"
            );
            let text = read_bounded(std::io::stdin(), 8192)?;
            ensure!(!text.trim().is_empty(), "task text is required");
            let id = uuid::Uuid::new_v4().to_string();
            let message = Message {
                message_id: id.clone(),
                conversation_id: id.clone(),
                recipient: (*recipient).into(),
                kind: store::Kind::Request,
                reply_to: None,
                delegated_from: None,
                text,
                expires_at: store::now() + ttl,
            };
            let t = secret(Path::new(token))?;
            let p =
                Peer::connect(UnixStream::connect(socket).await?, Some((peer, &t)), None).await?;
            let receipt = p.send(&message).await?;
            println!(
                "{}",
                serde_json::json!({"coordinator":recipient,"conversation_id":id,"receipt":receipt})
            );
        }
        ["workboard-sync", file] => workboard::sync(Path::new(file), false).await?,
        ["workboard-sync", file, "--watch"] => workboard::sync(Path::new(file), true).await?,
        ["receipt", socket, peer, token, id] => {
            let t = secret(Path::new(token))?;
            let p =
                Peer::connect(UnixStream::connect(socket).await?, Some((peer, &t)), None).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&p.task_receipt(id).await?)?
            );
        }
        ["list" | "send", socket, peer, token] => {
            let t = secret(Path::new(token))?;
            let p =
                Peer::connect(UnixStream::connect(socket).await?, Some((peer, &t)), None).await?;
            if a[0] == "list" {
                println!("{}", serde_json::to_string(&p.list().await?)?);
            } else {
                let m: Message = serde_json::from_str(&read_bounded(std::io::stdin(), 65_536)?)?;
                println!("{}", serde_json::to_string(&p.send(&m).await?)?);
            }
        }
        ["agent", socket, id, token, dir, profile] => {
            agent::run(
                socket,
                id,
                Path::new(token),
                Path::new(dir),
                Path::new(profile),
            )
            .await?
        }
        [
            "team-tool",
            socket,
            id,
            token,
            dir,
            sender,
            mid,
            generation,
            extra @ ..,
        ] => {
            let proposal = match extra {
                [] => None,
                [path] => Some(Path::new(path)),
                _ => bail!("invalid internal tool arguments"),
            };
            agent::mcp(
                socket,
                id,
                Path::new(token),
                Path::new(dir),
                sender,
                mid,
                generation.parse()?,
                proposal,
            )
            .await?
        }
        ["patch-report", path] => {
            let p = acp2acp::patch_work::Proposal::load(Path::new(path))?;
            println!("{}", serde_json::to_string_pretty(&p.inspect(true)?)?);
        }

        ["work", peer, dir] => {
            private_dir(Path::new(dir))?;
            let i = Inbox::open(Path::new(dir).join("inbox.sqlite3"), peer)?;
            println!("{}", serde_json::to_string_pretty(&i.work()?)?);
        }
        ["run-once", peer, dir, cwd, "--", command, args @ ..] => {
            private_dir(Path::new(dir))?;
            private_dir(Path::new(cwd))?;
            ensure!(
                Path::new(command).is_absolute() && Path::new(command).is_file(),
                "select a real harness by absolute path"
            );
            let cwd = std::fs::canonicalize(cwd)?;
            let i = Inbox::open(Path::new(dir).join("inbox.sqlite3"), peer)?;
            if let Some(d) = i.reserve(store::now())? {
                let args = args
                    .iter()
                    .map(std::ffi::OsString::from)
                    .collect::<Vec<_>>();
                match worker::prompt(&cwd, Path::new(command), &args, &d.message.text).await {
                    Ok(text) => {
                        i.finish(&d, Some(text))?;
                        println!("Result saved; use publish to route it.");
                    }
                    Err(_) => {
                        i.finish(&d, None)?;
                        bail!(
                            "Harness did not complete; task marked attention, no automatic rerun."
                        );
                    }
                }
            } else {
                println!("No pending requests.");
            }
        }
        ["publish", socket, peer, token, dir] => {
            private_dir(Path::new(dir))?;
            let i = Inbox::open(Path::new(dir).join("inbox.sqlite3"), peer)?;
            let t = secret(Path::new(token))?;
            let p =
                Peer::connect(UnixStream::connect(socket).await?, Some((peer, &t)), None).await?;
            let mut total = 0;
            for task in i.work()? {
                if task.status != "ready" {
                    continue;
                }
                let m = task.reply.context("missing saved reply")?;
                if m.expires_at <= store::now() {
                    continue;
                }
                let _ = p.send(&m).await?;
                i.sent(&task.source)?;
                total += 1;
            }
            println!("Queued {total} saved replies.");
        }
        ["listen", socket, peer, token, dir] => {
            private_dir(Path::new(dir))?;
            let inbox = Inbox::open(Path::new(dir).join("inbox.sqlite3"), peer)?;
            // Read before retrying to fail clearly on missing or unsafe files.
            secret(Path::new(token))?;
            let work = async {
                let mut backoff = Duration::from_millis(250);
                loop {
                    if let (Ok(io), Ok(t)) =
                        (UnixStream::connect(socket).await, secret(Path::new(token)))
                        && let Ok(p) =
                            Peer::connect(io, Some((peer, &t)), Some(inbox.clone())).await
                    {
                        eprintln!("ACP2ACP peer connected");
                        p.wait_closed().await;
                        backoff = Duration::from_millis(250);
                    }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            };
            tokio::select! {r=tokio::signal::ctrl_c()=>r?,_=work=>{}}
        }
        _ => bail!("{}", usage()),
    }
    Ok(())
}
