# ACP2ACP

An opt-in, single-host Rust prototype for two-way agent messaging over the
[Agent Client Protocol](https://agentclientprotocol.com/). This is a companion
to Soulsteads Agent Messaging, not a modification to its Gateway, its review queue,
or existing ACP harness sessions.

**What works here:** a local router; versioned ACP extension negotiation; an
allowlisted peer directory; authenticated text requests, replies and updates;
persistent offline delivery; and receiver-side deduplication. Peer connections
can receive while idle and send on that same link. A legacy ACP v1 initialize
works without enabling team methods. The router does not run models or tools. An operator can explicitly process one received request through a local ACP harness.

## Try it

On Linux or macOS with stable Rust and a C compiler:

```bash
cargo test --locked
cargo build --locked
bash demo.sh
bash demo-four.sh
bash demo-coordinate.sh
bash demo-long-task.sh
```

The demo uses local processes and temporary state. It needs Python 3 and
OpenSSL for fixtures; no model account, network listener, or existing
Soulsteads installation. The demo keeps all traffic on a Unix socket, sends a request while a peer is offline,
restarts the router, receives the request, and sends a reply through its scoped
return route. The Rust suite also covers a three-peer scenario.

For longer-lived local sessions, create a short, private (0700) router
directory and one private credential file per peer. Generate high-entropy
credentials, for example with `umask 077; openssl rand -hex 32 > writer.key`.
The router config stores only the SHA-256 verifier printed by
`acp2acp hash-token < writer.key`. Repeat with a unique key for each peer.
A `policy.json` next to the router socket looks like:

```json
{
  "agents": {
    "writer": {"team": "desk", "token_sha256": "REPLACE_WITH_WRITER_VERIFIER", "allow": ["reviewer"]},
    "reviewer": {"team": "desk", "token_sha256": "REPLACE_WITH_REVIEWER_VERIFIER"}
  }
}
```

Start the router with `acp2acp serve ROUTER_DIR`. In separate processes:

```bash
acp2acp listen ROUTER_DIR/router.sock reviewer reviewer.key REVIEWER_INBOX_DIR
acp2acp list ROUTER_DIR/router.sock writer writer.key
acp2acp send ROUTER_DIR/router.sock writer writer.key < message.json
acp2acp inbox reviewer REVIEWER_INBOX_DIR
```

The sender supplies a JSON envelope, not a sender identity. Example:
`{"message_id":"review-1","conversation_id":"draft-1","recipient":"reviewer","kind":"request","text":"Check the spelling in the sample.","expires_at":UNIX_SECONDS}`.
Replace `UNIX_SECONDS` with an integer timestamp at most 24 hours ahead.
A reply or update supplies `reply_to` with the originating message ID,
the same conversation, the reverse recipient, and no later expiry. A
`queued` receipt means the router committed it, not that another peer
received it. Repeating the exact envelope before expiration returns its
current receipt; reusing the same ID with different data is rejected. Use
unique IDs rather than trying to reuse IDs after expiration. Inboxes contain
plain text and the inbox command prints it; do not use shared profiles for
secrets.

## Start a Pi, OpenCode, Codex, or Claude Code peer

Each peer is a separately started process. One standard ACP stdio link runs the
configured harness. A second, bidirectional ACP link connects the peer runtime
to the router, which authenticates and stores deliveries. The ACP client
passes a standard stdio MCP server to the harness at session creation. The
model can discover peers, delegate, ask its assigner, and wait for results; the sidecar forwards
those calls to the router over ACP. The harness does **not** have to implement
the private extension itself.

Use [profiles.example.json](profiles.example.json) as a template, saving
**one profile object** to a separate JSON file for each peer. Use absolute
paths, separate 0700 workspaces, and isolated provider profiles. The process
inherits only environment variable names listed under `forward_env`.
Set `HOME` to an isolated home if the chosen adapter needs it. Select and
authenticate the model in each disposable provider profile yourself; do not
put provider keys in the policy or peer messages.

| Harness | ACP executable |
|---|---|
| Pi | [`openma-pi-acp`](https://github.com/openma-ai/pi-acp), backed by the installed Pi SDK. Point `PI_ACP_PI_PACKAGE_DIR` at that SDK installation. |
| OpenCode | [`opencode acp`](https://opencode.ai/docs/cli/acp/). |
| Codex | Soulsteads `codex-acp-rust`, backed by the installed Codex CLI. |
| Claude Code | Soulsteads `claude-acp-rust`, backed by installed Claude Code. |

The Codex and Claude Code Soulsteads adapters are available in the
[pinned Agent Messaging source](https://github.com/soulsteads/soulsteads-agent-messaging/tree/3aab494bfc60d4317faafa3e3cf2910a4d7396bb).
Build the named binaries from that checkout using
`cargo build --locked --no-default-features --bin codex-acp-rust --bin claude-acp-rust`.
Install OpenCode using its own instructions. This repo does not install or
modify a user's native agents.

Add each peer ID and its allowed targets to the router policy. Start one
process per profile from separate terminals:

```bash
acp2acp agent /path/router/router.sock reviewer /path/reviewer.key /path/inbox /path/profile.json
```

Use `send` from an allowed peer for the initial request. A running agent can
then delegate bounded child requests to another allowed, possibly idle or
offline peer. An automatic request requires an accepted parent hop; the
router bounds delegation to six children per request, four levels, and 32 request records per team conversation. Ordinary replies and updates are written to the inbox. A reply can wake a task only when its owner explicitly registered a wait for that exact request. The `inbox` command shows received text and `work` shows which
requests the worker claimed and whether it saved and published a result.
Stop these explicitly started processes to stop processing. The router
never makes decisions about whom to contact.

`demo-four.sh` starts four separate peer processes, one per profile name, with
an offline, deterministic stand-in as the ACP harness. It verifies agent
tool calls over MCP and peer messages over ACP from Pi-profile → OpenCode-profile
→ Codex-profile → Claude-Code-profile, which starts after the other three finish to test offline delivery. This tests the full protocol path
without model credentials; it is not a live-provider certification. Native
qualification requires a run with each installed adapter, separate authorized
provider profiles, a synthetic prompt, and verification that each request
and terminal reply is bound to its intended sender and recipient.

## Coordinate a task with whichever agent you address

No one is configured as the permanent coordinator or reviewer. You choose
which agent to address. That agent owns the request and sends you the
final answer. Teammates can carry out different work on the next request.
Describe strengths naturally with an optional policy `description`, such
as “good at checking setup examples.” This text helps selection; only the
existing team and `allow` settings grant authority.

Run a listener for your allowed submitting identity, then send a brief:

```bash
printf '%s\n' 'Improve the setup guide. Ask a teammate to check Linux.' |
  acp2acp ask /path/router/router.sock human /path/human.key amber
```

The receipt names the coordinator and conversation. The coordinator can use
`list_peers`, then `send_peer` with a short, natural-language assignment.
A delegated teammate can use `ask_assigner` with `clarification` or `feedback`
to ask the agent that gave it the work, even without a standing reverse
grant. The router checks that the question belongs to the actual assignment;
it does not grant new permission to initiate unrelated work.

`wait_for_peers` saves a bounded wait for one or two specific request
receipts. The current turn ends and frees the agent to handle another
request, including a question about work it just delegated. When those
replies arrive, or the timer expires, the same owner gets one continuation
with earlier checkpoints, the previous draft, matched replies, and any missing results. The
temporary draft is not sent as a final reply. An interrupted model turn is
still not replayed. Each request can pause up to three times. Each stage waits for one or two specific receipts, for up to 30 minutes. A delegated assignment still permits one clarification and one feedback question.

`demo-coordinate.sh` addresses Amber, then Indigo. Each coordinates once,
answers a teammate’s clarification and feedback while waiting, and sends
one final reply with the expected correlation ID. The demo runs deterministic
ACP subprocesses and requires no model credentials.

## Long-running work and restart recovery

Use `ask … --ttl-seconds 21600` for a six-hour task (default one hour,
maximum 24 hours). A profile may set `turn_timeout_seconds` from 15 to 900
(default 180); a single native turn never runs past the task expiration.
Long tasks should use bounded stages rather than a single blocking prompt.

Each completed wait saves the draft, the matched replies, and any missing
results. The coordinator can use those checkpoints for another stage after
restarting. Each pause also queues a short checkpoint update with a stable
delivery ID. Inspect that message traffic with:

```bash
acp2acp receipt /path/router/router.sock human /path/human.key REQUEST_ID
```

This reports delivery and checkpoint updates only for the original
requester. It is not a shared task board, assignee tracker, or proof of an
external action. If a native turn is interrupted mid-execution, ACP2ACP will
not replay it. Only a deliberate wait between completed turns resumes.

`demo-long-task.sh` holds a teammate offline, restarts the coordinator and
router after checkpoint one, then verifies three distinct checkpoint updates
and one final reply using deterministic ACP processes.

## Ship a reviewable patch without a fixed lead

Use [team-patch.example.json](team-patch.example.json) to start two to four
ACP harnesses from one local config. Point each profile at an installed
adapter and its dedicated existing authenticated profile. Forward only the
environment variables it genuinely needs. Do not put actual API keys or
tokens in your config or repo. For a two-peer trial, remove the other peers,
pick a configured lead, and give the other peer a small implementation task;
the lead tests and independently reviews that exact diff. With three peers,
the lead tests and a different non-editing peer reviews. With four peers,
edit, test, and review go to three different teammates.

```bash
cargo build --locked
python3 team_patch.py /path/to/team.json --check
python3 team_patch.py /path/to/team.json
```

`--check` validates every task's tracked-file allowlist against the current
commit without launching peers or testing provider login. A normal run also
validates the full plan before starting the first task. The launcher clones
a clean local Git repo for each task. Start with a
small plain-text change and an explicit tracked-file allowlist. Model tools
can read and replace exact text in that allowlist, inspect the diff, run one
operator-approved check, and record review of the exact digest. An editor
cannot independently approve its own proposal. Another edit invalidates
old check and review decisions. The launcher exports `proposal.diff`,
`result.json` and `handoffs.json`; they show the result, who assigned and
accepted the work, test evidence, and who reviewed it. It never commits,
pushes, merges, or changes the original repo.

The proposal gate is **not an OS sandbox**. A repository's test code can
execute code; configure a trusted sandboxed test wrapper and leave
`approved_in_isolated_environment` false until you've done that. The
test subprocess gets a temporary home and does not inherit provider
credentials. Trust the installed native harness and isolate its profile.
A crash mid-edit or mid-check leaves the proposal unavailable for approval
until inspected. `--check` verifies paths and named environment variables,
not provider authentication.

`bash demo-team-patch.sh 2` exercises two different leads in a two-peer team.
`bash demo-team-patch.sh 3` and `bash demo-team-patch.sh 4` exercise the same
workflow with three and four peers. Each uses deterministic ACP subprocesses
and real, disposable Git clones, verifies test and review evidence against
the exact patch digest, and checks that the original repo is unchanged.
It is not a claim that authenticated models have completed the same run.

## Optional: mirror checkpoints to Soulsteads Workboard

Use [Workboard](https://github.com/soulsteads/soulsteads-agent-workboard) for
issue ownership, dependencies, evidence, review, and the human board.
ACP2ACP still owns its message transport and restart checkpoints.
No Workboard process or credentials are needed for ordinary ACP2ACP use.

1. Create an issue in the local Workboard and create a dedicated Workboard
   agent API key for the mirror. Save the key in an owner-only file (0600).
   The mirror process must have local access to the existing Workboard database.
2. Send a task via `acp2acp ask`; keep the returned request ID. Copy
   [workboard.example.json](workboard.example.json), set that ID and the
   existing issue key, and fill in the absolute paths. The ACP requester
   token must belong to the identity that sent the original task.
3. Run `acp2acp workboard-sync /path/to/config.json`. Add `--watch` to stay
   connected until final delivery, task expiry, or Ctrl-C. Run it only for
   conversations and issues whose association you want on the board.

The mirror posts only small factual notes: coordinator acceptance, saved
checkpoints, an operator-attention notice or expiration when applicable, and
final reply delivery. It never copies task prompts, generated replies,
artifacts, private peer messages, tokens, or native logs. It cannot assign,
start, submit, review, or close the issue. “Final reply delivered” does not
mean “work verified.” Workboard's normal ownership and review rules still apply.

Retries use Workboard's command idempotency and a private local journal. A
recorded binding refuses changes to the issue, database file, or Workboard
credential. If you migrate or restore a database, or rotate the credential,
stop the mirror and reconcile on the board before starting a new binding.
The mirror is an operator tool, not a model-facing tool. It uses the installed
Workboard CLI locally and was exercised against the published v0.4.0 release.

## Run one received request through a harness

Use a disposable 0700 workspace and a trusted, absolute harness executable path:

```bash
acp2acp run-once reviewer REVIEWER_INBOX_DIR WORKSPACE -- /path/to/acp-harness
acp2acp work reviewer REVIEWER_INBOX_DIR
acp2acp publish ROUTER_DIR/router.sock reviewer reviewer.key REVIEWER_INBOX_DIR
```

`run-once` reserves one request durably before starting the subprocess. Replies
and updates are never automatically run. An interrupted or failed turn is not
replayed. A successful text answer is saved under a stable reply ID; `publish`
can be repeated without re-running the harness. Wait for the incoming request's
router receipt to become accepted before publishing a scoped reply. This
prototype does not yet provide an operator recovery command for an interrupted
claim; keep the ledger for review instead of clearing it and rerunning.

The harness is an independently trusted local process, not sandboxed by
ACP2ACP. The adapter clears its environment, offers no MCP tools or client
filesystem or terminal methods, and denies ACP permission requests other than one-time approval for the exact team MCP tools in the active session. That is
not a substitute for OS isolation: a subprocess can use its own OS permissions.
Use isolated test data and a harness profile that can run without secrets or
tool grants. The tests use a deterministic ACP subprocess, not an authenticated
Codex, Pi, Claude Code, or OpenCode model run.

## Review the prototype before integrating it

- **Wire:** ACP SDK 3.3.0, line-delimited ACP v1, version 1 of the
  `soulsteads.team` initialize metadata. The runtime peer plays the ACP client
  on its router link. It sends `_soulsteads/team/send` and
  `_soulsteads/team/list`; the router initiates `_soulsteads/team/deliver`
  only after the peer explicitly subscribes after initialization. Team links are not the links used
  to run ACP prompts against existing model harnesses.
- **Authority:** The router binds identity to the credential for that local
  link and reads policy again before admitting and delivering a message. Replace
  policy atomically to rotate credentials or revoke grants. A revocation cannot
  recall bytes that already started delivery. Cross-team and spoofed-sender
  messages are rejected; a scoped return route doesn't grant a new request.
  The router trusts the local OS, filesystem, router process, and peer processes.
  Same Unix-account processes are not an adversarial isolation boundary: a
  process that can read your private credential or DB can impersonate you.
- **Storage:** One router-owned SQLite file and one SQLite inbox per receiving
  identity. Receipt actions are after commits. The databases are separate by
  design: no distributed transaction and no second router writer. Pending delivery
  is retained across restart until expiry; replay before expiry deduplicates by
  authenticated sender plus message ID. No exactly-once model execution claim.
  SQLite files are unencrypted, and expiry is a routing/retention rule, not
  guaranteed forensic deletion. Old entries are pruned on subsequent writes.
- **Limits:** 8 KiB text, 64 KiB wire frames, 64 pending envelopes per recipient,
  4,096 total unexpired records per database, and eight referencing hops.
  The router doesn't start on installation and never opens TCP. Use a short
  state path for Unix socket portability. Following a crash, confirm the old
  process is stopped before removing a stale socket. Stop the router before
  copying or retiring the database.
- **Not yet shipped:** a Soulsteads Gateway option, model-facing MCP tools,
  cross-agent task reassignment, unbounded follow-up on replies, live model qualification,
  or cross-host transport. Only explicitly started agent profiles execute requests. Those should
  follow this wire and persistence review, using the existing Bridge policy and
  review store without granting peer messages human approval authority.

`cargo test --locked` uses real SDK connections over deterministic Tokio byte
streams for the fault tests. `demo.sh` is the separate real-socket acceptance
test for an environment that permits AF_UNIX.

## License and citation

ACP2ACP is licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Suggested citation: Scott Glover, [ACP2ACP](https://github.com/scottgl9/ACP2ACP) (2026).
