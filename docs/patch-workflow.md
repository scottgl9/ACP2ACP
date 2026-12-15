# Ship a reviewable patch

First [install the native adapters](peers.md#start-a-pi-opencode-codex-or-claude-code-peer). Use [team-patch.example.json](../examples/team-patch.example.json) to start two to four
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

The launcher clones a clean local Git repo for each task. Start with a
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
until inspected. `--check` verifies required executables, named environment variables, and configured leads. It does not check provider authentication or guarantee that every task can run.

`bash scripts/demo-team-patch.sh 2` exercises two different leads in a two-peer team.
`bash scripts/demo-team-patch.sh 3` and `bash scripts/demo-team-patch.sh 4` exercise the same
workflow with three and four peers. Each uses deterministic ACP subprocesses
and real, disposable Git clones, verifies test and review evidence against
the exact patch digest, and checks that the original repo is unchanged.
It is not a claim that authenticated models have completed the same run.
