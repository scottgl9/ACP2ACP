# ACP2ACP

An opt-in, single-host Rust prototype for two-way agent messaging over the
[Agent Client Protocol](https://agentclientprotocol.com/). This is a companion
to Soulsteads Agent Messaging, not a modification to its Gateway, its review queue,
or existing ACP harness sessions.

**What works here:** a local router; versioned ACP extension negotiation; an
allowlisted peer directory; authenticated text requests, replies and updates;
persistent offline delivery; and receiver-side deduplication. Peer connections
can receive while idle and send on that same link. A legacy ACP v1 initialize
works without enabling team methods. The router does not run models or tools.

## Try it

On Linux or macOS with stable Rust and a C compiler:

```bash
cargo test --locked
cargo build --locked
bash demo.sh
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

## Review the prototype before integrating it

- **Wire:** ACP SDK 3.3.0, line-delimited ACP v1, version 1 of the
  `soulsteads.team` initialize metadata. The runtime peer plays the ACP client
  on its router link. It sends `_soulsteads/team/send` and
  `_soulsteads/team/list`; the router initiates `_soulsteads/team/deliver`
  only after the peer opted in to receiving. Team links are not the links used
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
  worker admission and a task ownership journal, native harness qualification,
  or cross-host transport. Receiving a request does not execute it. Those should
  follow this wire and persistence review, using the existing Bridge policy and
  review store without granting peer messages human approval authority.

`cargo test --locked` uses real SDK connections over deterministic Tokio byte
streams for the fault tests. `demo.sh` is the separate real-socket acceptance
test for an environment that permits AF_UNIX.
