#!/usr/bin/env python3
"""Run an explicitly configured ACP2ACP team in independent, local Git clones."""
import argparse
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import sqlite3
import subprocess
import tempfile
import time
import uuid

HERE = Path(__file__).resolve().parent
ROLES = {"pi", "opencode", "codex", "claude-code"}
GIT_ENV = {"PATH": "/usr/bin:/bin", "GIT_CONFIG_GLOBAL": "/dev/null",
           "GIT_CONFIG_NOSYSTEM": "1", "GIT_TERMINAL_PROMPT": "0"}

def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")

def git(args, repo, binary):
    return subprocess.check_output([binary, "-c", "core.hooksPath=/dev/null", *args],
        cwd=repo, env=GIT_ENV, text=True, timeout=30).strip()

def executable(value):
    p = Path(value).expanduser()
    if p.is_absolute() and p.is_file() and os.access(p, os.X_OK):
        return str(p)
    return None

def preflight(config, cli):
    missing = []
    for label, cmd in [("ACP2ACP",cli),("Git",config["git"]),("test command",config["check"]["command"])]:
        if not executable(cmd):
            missing.append(f"{label}: supply an installed absolute executable")
    names = config["peers"]
    if not 2 <= len(names) <= 4 or not set(names) <= ROLES:
        raise ValueError("configure two to four peers named pi, opencode, codex, or claude-code")
    for name, profile in names.items():
        if not executable(profile["command"]):
            missing.append(f"{name}: configured ACP executable is not installed")
        for key in profile.get("require_env", []):
            if not (profile.get("environment",{}).get(key) or os.environ.get(key)):
                missing.append(f"{name}: required environment variable {key} is absent")
    return missing

def validate_files(files, repo, base, binary):
    if not isinstance(files, list) or not files:
        raise ValueError("allowed_files must be a non-empty list")
    for file in files:
        if (not isinstance(file, str)
                or not re.fullmatch(r"[a-zA-Z0-9_/-][a-zA-Z0-9_./-]{0,239}", file)
                or any(not p or p.startswith(".") for p in file.split("/"))):
            raise ValueError("unsafe file in allowlist")
        entry = git(["--literal-pathspecs", "ls-tree", "-z", base, "--", file], repo, binary)
        metadata, _, name = entry.removesuffix("\0").partition("\t")
        if name != file or metadata.split()[:2] not in (["100644", "blob"], ["100755", "blob"]):
            raise ValueError(f"allowlisted file must be a normal tracked file: {file}")

def validate_plan(config, original, binary):
    tasks = config["tasks"]
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("configure at least one task")
    if (not original.is_dir() or
            Path(git(["rev-parse", "--show-toplevel"], original, binary)).resolve() != original):
        raise ValueError("repo must be the root of a local Git working tree")
    base = git(["rev-parse", "--verify", "HEAD^{commit}"], original, binary)
    for index, task in enumerate(tasks, 1):
        try:
            if not isinstance(task, dict):
                raise ValueError("expected a task object")
            lead = task.get("lead")
            if not isinstance(lead, str) or lead not in config["peers"]:
                raise ValueError(f"{lead}: task lead is not configured")
            if not isinstance(task.get("brief"), str) or not task["brief"].strip():
                raise ValueError("brief must be non-empty text")
            ttl = task.get("ttl_seconds", 900)
            if type(ttl) is not int or not 60 <= ttl <= 86400:
                raise ValueError("ttl_seconds must be an integer from 60 to 86400")
            validate_files(task.get("allowed_files"), original, base, binary)
        except ValueError as error:
            raise ValueError(f"task {index}: {error}") from error
    return base

def export_audit(db, key, dest):
    con=sqlite3.connect(db.as_uri()+"?mode=ro",uri=True)
    try:
        rows=con.execute("""SELECT sender,id,recipient,accepted,
          json_extract(envelope,'$.message.kind'),json_extract(envelope,'$.message.reply_to'),
          json_extract(envelope,'$.message.delegated_from.message_id') FROM routed
          WHERE json_extract(envelope,'$.message.conversation_id')=? ORDER BY rowid""",[key])
        save(dest,[dict(sender=s,id=i,recipient=r,accepted=bool(a),kind=k,reply_to=t,delegated_from=f)
                   for s,i,r,a,k,t,f in rows])
    finally:
        con.close()

def patch_prompt(brief, peer_count):
    if peer_count == 2:
        roles = (
            "Ask your only teammate to edit. Once their handoff arrives, you as the "
            "non-editing lead must test the resulting digest and independently review that same tested digest."
        )
    elif peer_count == 3:
        roles = (
            "Ask one teammate to edit. Once their handoff arrives, you as the non-editing lead "
            "must test the resulting digest, then ask the other teammate to independently review that tested digest."
        )
    else:
        roles = (
            "Ask a teammate to edit, another to test the resulting digest, and a third "
            "teammate to independently review that tested digest."
        )
    return (
        f"{brief}\nCoordinate this patch through the proposal MCP tools. {roles} "
        "Do not edit the proposal yourself. The editor must not review their own diff. "
        "Wait for each handoff before starting the next step; never merge or push. "
        "Tell the requester the final digest and any missing evidence."
    )

def team_task(config, task, cli, output, expected_base):
    # Unix socket lives in a private short directory. Nothing in the source
    # repo, user native profile, or Git remote is changed by this launcher.
    run=Path(tempfile.mkdtemp(prefix="patch-",dir=output)).resolve()
    print(f"Run artifacts: {run}",flush=True)
    original=Path(config["repo"]).expanduser().resolve()
    g=executable(config["git"])
    workspace=run/"round-repo"
    git(["clone","--no-local","--no-hardlinks","--quiet","--",str(original),str(workspace)],run,g)
    workspace.chmod(0o700)
    git(["remote","remove","origin"],workspace,g)
    base=git(["rev-parse","HEAD"],workspace,g)
    if base != expected_base:
        raise RuntimeError("input HEAD changed after preflight; recheck the plan before running")
    files=task["allowed_files"]
    validate_files(files, workspace, base, g)
    task_id=str(uuid.uuid4())
    spec=run/"proposal.json"
    save(spec,dict(request_id=task_id,workspace=str(workspace),base=base,paths=files,git=g,
        check=executable(config["check"]["command"]),check_args=config["check"].get("args",[]),
        tests_approved_in_isolated_environment=config["check"].get("approved_in_isolated_environment",False)))
    router=run/"router"
    router.mkdir(mode=0o700)
    socket=router/"router.sock"
    if len(os.fsencode(socket))>=100:
        raise ValueError("choose a shorter output directory so the Unix socket fits")
    labels=list(config["peers"])
    requester="patch-owner"
    keys={}
    auth={}
    for name in [requester,*labels]:
        token=secrets.token_hex(32)
        secret=run/(name+".key")
        secret.write_text(token+"\n")
        keys[name]=str(secret)
        digest=subprocess.check_output([cli,"hash-token"],input=token,text=True).strip()
        auth[name]=dict(team="patch-team",token_sha256=digest,
            allow=[task["lead"]] if name==requester else [x for x in labels if x!=name],
            description=config["peers"].get(name,{}).get("description",""))
    save(router/"policy.json",dict(agents=auth))
    processes=[]
    def start(args,label,env=None):
        with (run/(label+".log")).open("wb") as log:
            p=subprocess.Popen([cli,*args],stdout=log,stderr=log,env=env)
        processes.append(p)
        return p
    def call(args, data=None):
        return json.loads(subprocess.check_output([cli,*args],input=data,text=True,timeout=12))
    try:
        server=start(["serve",str(router)],"router")
        deadline=time.monotonic()+8
        while not socket.is_socket():
            if server.poll() is not None or time.monotonic()>=deadline:
                raise RuntimeError("ACP router did not start; see router.log")
            time.sleep(.05)
        start(["listen",str(socket),requester,keys[requester],str(run/requester)],requester)
        for name in labels:
            p=config["peers"][name]
            native=run/(name+".json")
            peer_workspace=run/(name+"-native")
            peer_workspace.mkdir(mode=0o700)
            overrides=p.get("environment",{})
            # Paths for isolated native profiles are fine; API keys go via
            # named inherited variables, never checked-in config.
            if any(re.search(r"TOKEN|SECRET|PASSWORD|API_KEY",v) for v in overrides):
                raise ValueError("forward credential variable names; never save their values in config")
            save(native,dict(harness=name,command=executable(p["command"]),args=p.get("args",[]),
                forward_env=sorted(set(p.get("forward_env",[]))|set(p.get("require_env",[]))|set(overrides)),
                workspace=str(peer_workspace),proposal_spec=str(spec),
                turn_timeout_seconds=p.get("turn_timeout_seconds",180)))
            start(["agent",str(socket),name,keys[name],str(run/name),str(native)],name,
                  {**os.environ,**overrides})
        ttl=task.get("ttl_seconds",900)
        prompt=patch_prompt(task["brief"], len(labels))
        r=call(["send",str(socket),requester,keys[requester]],json.dumps(dict(message_id=task_id,
            conversation_id=task_id,recipient=task["lead"],kind="request",text=prompt,
            expires_at=int(time.time())+ttl)))
        assert r["message_id"]==task_id
        deadline=time.monotonic()+min(ttl,task.get("runner_timeout_seconds",ttl))
        final=None
        while time.monotonic()<deadline:
            events=call(["inbox",requester,str(run/requester)])
            matches=[x for x in events if x["sender"]==task["lead"] and
                x["message"]["kind"]=="reply" and x["message"].get("reply_to")==task_id]
            if len(matches)==1:
                final=matches[0]["message"]["text"]
                break
            if len(matches)>1:
                raise RuntimeError("multiple terminal replies for one task")
            time.sleep(.5)
        export_audit(router/"router.sqlite3",task_id,run/"handoffs.json")
        report=call(["patch-report",str(spec)])
        diff=report.pop("diff")
        (run/"proposal.diff").write_text(diff)
        save(run/"result.json",dict(request_id=task_id,lead=task["lead"],terminal_reply=final,**report))
        if not final or not report["ready_for_human"]:
            raise RuntimeError(f"team did not complete a tested, independently reviewed patch; inspect {run}")
        print(f"Ready for human review: {run/'proposal.diff'}",flush=True)
    finally:
        for p in reversed(processes):
            if p.poll() is None: p.terminate()
        for p in reversed(processes):
            try:p.wait(timeout=4)
            except subprocess.TimeoutExpired:p.kill();p.wait()

def main():
    os.umask(0o077)
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config",type=Path)
    parser.add_argument("--check",action="store_true",help="check prerequisites without reading credentials or starting agents")
    args=parser.parse_args()
    config=json.loads(args.config.read_text())
    cli=str(Path(config.get("acp2acp",HERE/"target/debug/acp2acp")).expanduser().resolve())
    missing=preflight(config,cli)
    if missing:
        parser.error("; ".join(missing))
    original=Path(config["repo"]).expanduser().resolve()
    try:
        base=validate_plan(config,original,executable(config["git"]))
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        parser.error(str(error))
    if args.check:
        print(f"Validated {len(config['tasks'])} task(s) at {base}; executables and "
              "required environment variables are present; provider login not verified.")
        return
    if not config["check"].get("approved_in_isolated_environment"):
        parser.error("explicitly approve the test command and isolate its execution before starting")
    output=Path(config["output"]).expanduser().resolve()
    if original==output or original in output.parents:
        parser.error("the output directory must not be inside the input repo")
    output.mkdir(mode=0o700,parents=True,exist_ok=True)
    if output.stat().st_mode & 0o077:
        parser.error("use a private (0700) output directory")
    if git(["status","--porcelain","--untracked-files=no"],original,executable(config["git"])):
        parser.error("commit or stash tracked changes in the input repo before cloning")
    for task in config["tasks"]:
        team_task(config,task,cli,output,base)

if __name__=="__main__":
    main()
