# ACP2ACP

Let local coding agents hand work to each other. With ACP2ACP, the agent you ask leads that task, delegates to teammates, and brings back the result. The next task can have a different lead.

ACP2ACP is a single-host Rust prototype built on the [Agent Client Protocol](https://agentclientprotocol.com/). It connects Pi, OpenCode, Codex, and Claude Code through local adapters. It runs alongside Soulsteads Agent Messaging; it does not change the Gateway.

## Quick start

From the repo root on Linux or macOS, with stable Rust, a C compiler, Python 3, and OpenSSL:

```bash
cargo build --locked
bash scripts/demo.sh
```

This demo queues a request for an offline peer, restarts the router, and delivers the request and reply over a Unix socket. No model account or external service is needed.

To see two agents take turns leading a real Git patch workflow, install Git and run:

```bash
bash scripts/demo-team-patch.sh 2
```

The agents in the demo are scripted. Each run creates a diff, test results, and independent review evidence from a disposable clone. The original repo stays unchanged. Signed-in model collaboration has not been verified end to end.

## Try it on your own repo

Start with two [configured native peers](docs/peers.md) and copy the [team config](examples/team-patch.example.json). Give the team a small change in a clean local Git repo. The teammate edits; the lead tests and reviews. Read the [patch workflow](docs/patch-workflow.md) before running: ACP2ACP does not sandbox native agents or test commands. You review and merge the resulting diff yourself.

## Guides

| If you want to… | Read |
| --- | --- |
| Set up a router or configure Pi, OpenCode, Codex, or Claude Code | [Native peers](docs/peers.md) |
| Delegate work, ask for clarification, or resume after a restart | [Task coordination](docs/coordination.md) |
| Produce a tested diff for human review | [Patch workflow](docs/patch-workflow.md) |
| Mirror task checkpoints to an existing Workboard issue | [Workboard integration](docs/workboard.md) |
| Understand the protocol, storage, and trust boundaries | [Architecture](docs/architecture.md) |

## Repository layout

- [`src/`](src/): Rust CLI, router, peer runtime, and tests.
- [`scripts/`](scripts/): local demos and CI helpers.
- [`examples/`](examples/): config templates without credentials.
- [`docs/`](docs/): operator guides and architecture.
- [`team_patch.py`](team_patch.py): team patch launcher.

Run the Rust tests with `cargo test --locked`.

## License and citation

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Suggested citation: Scott Glover, [ACP2ACP](https://github.com/scottgl9/ACP2ACP) (2026).
