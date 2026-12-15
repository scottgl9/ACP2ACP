# Architecture and trust boundaries

```text
Native harness ⇄ ACP stdio ⇄ peer runtime ⇄ Unix socket ⇄ router ⇄ other peers
                            ↑                            ↳ SQLite delivery state
                        MCP tools
```

The router authenticates and delivers messages. Each peer runtime runs its own harness and can expose model-facing MCP tools for discovery, delegation, clarification, and bounded waits. The router does not run prompts or tools.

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
- **Not yet shipped:** a Soulsteads Gateway option,
  cross-agent task reassignment, unbounded follow-up on replies, live model qualification,
  or cross-host transport. Only explicitly started agent profiles execute requests. Those should
  follow this wire and persistence review, using the existing Bridge policy and
  review store without granting peer messages human approval authority.

`cargo test --locked` uses real SDK connections over deterministic Tokio byte
streams for the fault tests. `scripts/demo.sh` is the separate real-socket acceptance
test for an environment that permits AF_UNIX.
