//! Operator-configured, local proposal workspaces. No shell command or Git
//! mutation comes from a model, and this interface cannot publish or merge.
use crate::store::{now, valid_id, verifier};
use anyhow::{Context, Result, bail, ensure};
use rusqlite::{Connection, TransactionBehavior, params};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Component, Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{io::AsyncReadExt, process::Command};

const MAX_SOURCE: u64 = 64 * 1024;
const MAX_DIFF: usize = 48 * 1024;
static TEMP_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proposal {
    pub request_id: String,
    workspace: PathBuf,
    base: String,
    paths: BTreeSet<String>,
    git: PathBuf,
    check: PathBuf,
    #[serde(default)]
    check_args: Vec<String>,
    /// This must be a trusted command/set of arguments supplied by the
    /// operator, not sourced from the proposal or user-controlled strings.
    tests_approved_in_isolated_environment: bool,
    #[serde(skip)]
    state: PathBuf,
}

fn bounded(path: &Path, limit: u64) -> Result<String> {
    use std::io::Read;
    let mut buf = Vec::new();
    std::fs::File::open(path)?
        .take(limit + 1)
        .read_to_end(&mut buf)?;
    ensure!(buf.len() as u64 <= limit, "input is too large");
    Ok(String::from_utf8(buf)?)
}
fn safe_relative(p: &str) -> bool {
    !p.is_empty()
        && p.len() <= 240
        && p.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_./-".contains(&b))
        && !p.split('/').any(|v| v.is_empty() || v.starts_with('.'))
        && Path::new(p)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
}

impl Proposal {
    pub fn load(spec: &Path) -> Result<Self> {
        ensure!(spec.is_absolute(), "use an absolute proposal spec path");
        let mut s: Self = serde_json::from_str(&bounded(spec, 16_384)?)?;
        ensure!(
            valid_id(&s.request_id)
                && (40..=64).contains(&s.base.len())
                && s.base.bytes().all(|b| b.is_ascii_hexdigit())
                && (1..=16).contains(&s.paths.len())
                && s.paths.iter().all(|p| safe_relative(p)),
            "invalid request, base commit, or file allowlist"
        );
        ensure!(
            s.workspace.is_absolute()
                && s.workspace.is_dir()
                && s.git.is_absolute()
                && s.git.is_file()
                && s.check.is_absolute()
                && s.check.is_file()
                && s.check_args.len() <= 24,
            "configure absolute trusted clone, Git, and test paths"
        );
        let root = std::fs::symlink_metadata(&s.workspace)?;
        ensure!(
            root.is_dir()
                && root.mode() & 0o777 == 0o700
                && root.uid() == unsafe { libc::geteuid() },
            "proposal checkout must be a private disposable directory"
        );
        let parent = spec.parent().context("proposal spec has no directory")?;
        let p = std::fs::symlink_metadata(parent)?;
        ensure!(
            p.is_dir() && p.mode() & 0o777 == 0o700 && p.uid() == unsafe { libc::geteuid() },
            "proposal spec must live in its private run directory"
        );
        s.state = parent.join("proposal.sqlite3");
        Ok(s)
    }

    fn db(&self) -> Result<Connection> {
        let c = Connection::open(&self.state)?;
        c.busy_timeout(Duration::from_secs(2))?;
        c.execute_batch("PRAGMA synchronous=FULL;
          CREATE TABLE IF NOT EXISTS activity(num INTEGER PRIMARY KEY,actor TEXT NOT NULL, action TEXT NOT NULL,
             digest TEXT NOT NULL, detail TEXT NOT NULL,time INTEGER NOT NULL);
          CREATE TABLE IF NOT EXISTS claim(slot INTEGER PRIMARY KEY CHECK(slot=1),actor TEXT NOT NULL,kind TEXT NOT NULL);")?;
        Ok(c)
    }

    fn resolve(&self, file: &str) -> Result<PathBuf> {
        ensure!(
            self.paths.contains(file),
            "file is outside this task's allowlist"
        );
        let mut p = self.workspace.clone();
        for part in file.split('/') {
            p.push(part);
            ensure!(
                !std::fs::symlink_metadata(&p)?.file_type().is_symlink(),
                "symbolic links are not allowed"
            );
        }
        ensure!(p.is_file(), "not a regular proposal file");
        Ok(p)
    }

    pub fn read(&self, file: &str) -> Result<String> {
        bounded(&self.resolve(file)?, MAX_SOURCE)
    }

    fn git(&self, args: &[&str]) -> Result<Vec<u8>> {
        let o = std::process::Command::new(&self.git)
            .args(["-c", "core.hooksPath=/dev/null"])
            .args(args)
            .current_dir(&self.workspace)
            .env_clear()
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .output()?;
        ensure!(
            o.status.success() && o.stdout.len() <= MAX_DIFF,
            "could not read bounded proposal diff"
        );
        Ok(o.stdout)
    }

    pub fn diff(&self) -> Result<String> {
        let head = String::from_utf8(self.git(&["rev-parse", "HEAD"])?)?;
        ensure!(head.trim() == self.base, "proposal base moved");
        let names = String::from_utf8(self.git(&[
            "diff",
            "--no-renames",
            "--name-only",
            "-z",
            "HEAD",
            "--",
        ])?)?;
        ensure!(
            names
                .split('\0')
                .filter(|s| !s.is_empty())
                .all(|p| self.paths.contains(p)),
            "checkout contains edits outside the proposal allowlist"
        );
        for name in names.split('\0').filter(|s| !s.is_empty()) {
            self.resolve(name)?;
        }
        Ok(String::from_utf8(self.git(&[
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-renames",
            "HEAD",
            "--",
        ])?)?)
    }

    fn reserve(&self, actor: &str, kind: &str) -> Result<()> {
        let mut c = self.db()?;
        let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let busy: bool = t.query_row("SELECT EXISTS(SELECT 1 FROM claim)", [], |r| r.get(0))?;
        ensure!(
            !busy,
            "another operation owns the proposal, or an interrupted operation needs inspection"
        );
        t.execute("INSERT INTO claim VALUES(1,?1,?2)", params![actor, kind])?;
        t.commit()?;
        Ok(())
    }
    fn release(&self, actor: &str, kind: &str) -> Result<()> {
        self.db()?.execute(
            "DELETE FROM claim WHERE slot=1 AND actor=?1 AND kind=?2",
            params![actor, kind],
        )?;
        Ok(())
    }
    fn record(c: &Connection, actor: &str, action: &str, digest: &str, detail: &str) -> Result<()> {
        c.execute(
            "INSERT INTO activity(actor,action,digest,detail,time) VALUES(?1,?2,?3,?4,?5)",
            params![actor, action, digest, detail, now() as i64],
        )?;
        Ok(())
    }

    pub fn edit(&self, actor: &str, file: &str, old: &str, new: &str) -> Result<Value> {
        ensure!(
            !old.is_empty() && old != new && old.len() <= 16_384 && new.len() <= 16_384,
            "invalid exact replacement"
        );
        self.reserve(actor, "edit")?;
        let preparation = (|| {
            self.diff()?;
            let p = self.resolve(file)?;
            let previous = bounded(&p, MAX_SOURCE)?;
            ensure!(
                previous.matches(old).count() == 1,
                "expected text must appear exactly once"
            );
            let next = previous.replacen(old, new, 1);
            ensure!(next.len() as u64 <= MAX_SOURCE, "edited file is too large");
            Ok::<_, anyhow::Error>((p, next))
        })();
        let (p, next) = match preparation {
            Ok(x) => x,
            Err(e) => {
                self.release(actor, "edit")?;
                return Err(e);
            }
        };
        let temp = p.with_file_name(format!(
            ".acp2acp-edit-{}-{}",
            std::process::id(),
            TEMP_ID.fetch_add(1, Ordering::Relaxed)
        ));
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(std::fs::metadata(&p)?.mode() & 0o777)
                .open(&temp)?;
            f.write_all(next.as_bytes())?;
            f.sync_all()?;
        }
        // A crash after modifying the file leaves the claim intact. No
        // reviewer/tester can bless ambiguous changes as an attributed patch.
        std::fs::rename(temp, &p)?;
        let diff = self.diff()?;
        let digest = verifier(&diff);
        let mut c = self.db()?;
        let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::record(&t, actor, "edited", &digest, file)?;
        t.execute(
            "DELETE FROM claim WHERE slot=1 AND actor=?1 AND kind='edit'",
            [actor],
        )?;
        t.commit()?;
        Ok(json!({"file":file,"digest":digest}))
    }

    pub async fn check(&self, actor: &str, expected: &str) -> Result<Value> {
        ensure!(
            self.tests_approved_in_isolated_environment,
            "operator did not approve tests in an isolated environment"
        );
        self.reserve(actor, "test")?;
        let pre = self.diff();
        let Ok(diff) = pre else {
            self.release(actor, "test")?;
            bail!("could not inspect proposal");
        };
        if diff.is_empty() || verifier(&diff) != expected {
            self.release(actor, "test")?;
            bail!("proposal is empty or changed");
        }
        let temporary = tempfile_home(&self.state)?;
        let mut p = Command::new(&self.check)
            .args(&self.check_args)
            .current_dir(&self.workspace)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", &temporary)
            .env("TMPDIR", &temporary)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()?;
        let stdout = p.stdout.take().context("test stdout")?;
        let stderr = p.stderr.take().context("test stderr")?;
        let outcome = tokio::time::timeout(Duration::from_secs(120), async {
            let (status, output, error) = tokio::join!(p.wait(), capture(stdout), capture(stderr));
            Ok::<_, anyhow::Error>((status?, output?, error?))
        })
        .await;
        let _ = std::fs::remove_dir_all(temporary);
        let (status, out, err) =
            outcome.context("test interrupted; preserve work for inspection")??;
        ensure!(
            verifier(&self.diff()?) == expected,
            "tests changed the proposal; inspect before any review"
        );
        let detail = json!({"exit_code":status.code(),"stdout":out,"stderr":err});
        let mut c = self.db()?;
        let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::record(
            &t,
            actor,
            if status.success() {
                "tests-passed"
            } else {
                "tests-failed"
            },
            expected,
            &detail.to_string(),
        )?;
        t.execute(
            "DELETE FROM claim WHERE slot=1 AND actor=?1 AND kind='test'",
            [actor],
        )?;
        t.commit()?;
        Ok(json!({"digest":expected,"passed":status.success(),"evidence":detail}))
    }

    pub fn review(&self, actor: &str, expected: &str, approve: bool, note: &str) -> Result<Value> {
        ensure!(
            !note.trim().is_empty() && note.len() <= 2000,
            "review needs a concise assessment"
        );
        let mut c = self.db()?;
        let t = c.transaction_with_behavior(TransactionBehavior::Immediate)?;
        ensure!(
            !t.query_row("SELECT EXISTS(SELECT 1 FROM claim)", [], |r| r
                .get::<_, bool>(0))?,
            "proposal operation still in flight or interrupted"
        );
        let diff = self.diff()?;
        ensure!(
            !diff.is_empty() && verifier(&diff) == expected,
            "proposal is empty or changed"
        );
        ensure!(
            !t.query_row(
                "SELECT EXISTS(SELECT 1 FROM activity WHERE action='edited' AND actor=?1)",
                [actor],
                |r| r.get::<_, bool>(0)
            )?,
            "authors cannot independently review their proposal"
        );
        if approve {
            ensure!(
                last_action(&t, expected, "tests-%")?.as_deref() == Some("tests-passed"),
                "passing tests required for this exact diff"
            );
        }
        Self::record(
            &t,
            actor,
            if approve {
                "review-approved"
            } else {
                "review-changes"
            },
            expected,
            note,
        )?;
        t.commit()?;
        Ok(json!({"digest":expected,"approved":approve}))
    }

    pub fn inspect(&self, include_diff: bool) -> Result<Value> {
        let c = self.db()?;
        let t = c.unchecked_transaction()?;
        let busy = t.query_row("SELECT EXISTS(SELECT 1 FROM claim)", [], |r| {
            r.get::<_, bool>(0)
        })?;
        ensure!(!busy, "proposal operation still in flight or interrupted");
        let diff = self.diff()?;
        let digest = verifier(&diff);
        let tested = last_action(&t, &digest, "tests-%")?.as_deref() == Some("tests-passed");
        // Editing invalidates prior decisions even if an identical diff was
        // reconstructed after another review.
        let approved = last_action(&t, &digest, "review-%")?.as_deref() == Some("review-approved");
        let rows = {
            let mut s = t.prepare(
                "SELECT actor,action,digest,detail,time FROM activity ORDER BY num DESC LIMIT 32",
            )?;
            s.query_map([],|r|Ok(json!({"actor":r.get::<_,String>(0)?,"action":r.get::<_,String>(1)?,
                 "digest":r.get::<_,String>(2)?,"detail":r.get::<_,String>(3)?,"time":r.get::<_,i64>(4)?})))?
              .collect::<Result<Vec<_>,_>>()?
        };
        let ready = !diff.is_empty() && tested && approved;
        let mut out = json!({"base":self.base,"digest":digest,"allowed_files":self.paths,
           "tests_passed":tested,"review_approved":approved,"ready_for_human":ready,"audit":rows});
        if include_diff {
            out["diff"] = json!(diff);
        }
        Ok(out)
    }
}
fn last_action(c: &Connection, digest: &str, kind: &str) -> Result<Option<String>> {
    use rusqlite::OptionalExtension;
    Ok(c.query_row(
        "SELECT action FROM activity WHERE digest=?1 AND action LIKE ?2
        AND num>(SELECT coalesce(max(num),0) FROM activity WHERE action='edited')
        ORDER BY num DESC LIMIT 1",
        params![digest, kind],
        |r| r.get(0),
    )
    .optional()?)
}
fn tempfile_home(anchor: &Path) -> Result<PathBuf> {
    use std::os::unix::fs::DirBuilderExt;
    let p = anchor.with_file_name(format!(
        "check-{}-{}",
        std::process::id(),
        TEMP_ID.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::DirBuilder::new().mode(0o700).create(&p)?;
    Ok(p)
}
async fn capture(mut source: impl tokio::io::AsyncRead + Unpin) -> Result<String> {
    let mut buf = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        let n = source.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let keep = n.min(4096usize.saturating_sub(buf.len()));
        buf.extend_from_slice(&chunk[..keep]);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn git(path: &Path, args: &[&str]) -> Result<String> {
        let o = std::process::Command::new("/usr/bin/git")
            .args(args)
            .current_dir(path)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()?;
        ensure!(o.status.success(), "fixture git failed");
        Ok(String::from_utf8(o.stdout)?.trim().into())
    }

    #[tokio::test]
    async fn proposal_needs_current_tests_and_independent_review() -> Result<()> {
        let t = tempfile::tempdir()?;
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(t.path(), std::fs::Permissions::from_mode(0o700))?;
        let work = t.path().join("clone");
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(&work)?;
        git(&work, &["init", "-q"])?;
        std::fs::write(work.join("one.txt"), "base\n")?;
        std::fs::write(work.join("other.txt"), "do not edit\n")?;
        git(&work, &["add", "one.txt", "other.txt"])?;
        git(
            &work,
            &[
                "-c",
                "user.name=fixture",
                "-c",
                "user.email=fixture@example.invalid",
                "commit",
                "-qm",
                "base",
            ],
        )?;
        let spec = t.path().join("proposal.json");
        std::fs::write(
            &spec,
            serde_json::to_vec(&json!({"request_id":"task","workspace":work,
           "base":git(&work,&["rev-parse","HEAD"])?,"paths":["one.txt"],"git":"/usr/bin/git","check":"/usr/bin/true",
           "tests_approved_in_isolated_environment":true}))?,
        )?;
        let p = Proposal::load(&spec)?;
        assert!(
            p.edit("author", "other.txt", "do not edit", "wrong")
                .is_err()
        );
        let d = p.edit("author", "one.txt", "base", "first")?["digest"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(p.review("reviewer", &d, true, "No tests yet.").is_err());
        assert_eq!(p.check("tester", &d).await?["passed"], true);
        assert!(p.review("author", &d, true, "Self approval").is_err());
        assert_eq!(
            p.review("reviewer", &d, true, "Read exact diff and checks.")?["approved"],
            true
        );
        assert_eq!(p.inspect(true)?["ready_for_human"], true);
        p.edit("author", "one.txt", "first", "second")?;
        assert_eq!(p.inspect(true)?["ready_for_human"], false);
        assert!(p.review("reviewer", &d, true, "Old patch").is_err());
        assert!(p.read("../other.txt").is_err());
        Ok(())
    }
}
