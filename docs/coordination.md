# Coordinate and resume work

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

`scripts/demo-coordinate.sh` addresses Amber, then Indigo. Each coordinates once,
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

`scripts/demo-long-task.sh` holds a teammate offline, restarts the coordinator and
router after checkpoint one, then verifies three distinct checkpoint updates
and one final reply using deterministic ACP processes.

See the [patch workflow](patch-workflow.md) for an edit, test, and review run, or [Workboard](workboard.md) for mirroring checkpoints into an existing issue.
