# Mirror checkpoints to Soulsteads Workboard

Use [Workboard](https://github.com/soulsteads/soulsteads-agent-workboard) for
issue ownership, dependencies, evidence, review, and the human board.
ACP2ACP still owns its message transport and restart checkpoints.
No Workboard process or credentials are needed for ordinary ACP2ACP use.

1. Create an issue in the local Workboard and create a dedicated Workboard
   agent API key for the mirror. Save the key in an owner-only file (0600).
   The mirror process must have local access to the existing Workboard database.
2. Send a task via `acp2acp ask`; keep the returned request ID. Copy
   [workboard.example.json](../examples/workboard.example.json), set that ID and the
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
