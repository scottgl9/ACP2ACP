# Configure native peers

Read the [trust and storage notes](architecture.md) before using real accounts or repositories. For a local smoke test without accounts, start with the [README quick start](../README.md#quick-start).

## Set up the local router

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

Build with `cargo build --locked`. The examples below assume `acp2acp` is on your PATH; otherwise use `./target/debug/acp2acp` from the repository root.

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

Use [profiles.example.json](../examples/profiles.example.json) as a template, saving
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

`scripts/demo-four.sh` starts four separate peer processes, one per profile name, with
an offline, deterministic stand-in as the ACP harness. It verifies agent
tool calls over MCP and peer messages over ACP from Pi-profile → OpenCode-profile
→ Codex-profile → Claude-Code-profile, which starts after the other three finish to test offline delivery. This tests the full protocol path
without model credentials; it is not a live-provider certification. Native
qualification requires a run with each installed adapter, separate authorized
provider profiles, a synthetic prompt, and verification that each request
and terminal reply is bound to its intended sender and recipient.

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
filesystem or terminal methods, and denies ACP permission requests. In normal team sessions, the separate `agent` runtime permits only the exact team MCP tools in the active ACP session. That is
not a substitute for OS isolation: a subprocess can use its own OS permissions.
Use isolated test data and a harness profile that can run without secrets or
tool grants. The tests use a deterministic ACP subprocess, not an authenticated
Codex, Pi, Claude Code, or OpenCode model run.
