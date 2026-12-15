#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
TEAM_SIZE="${1:-4}"
case "$TEAM_SIZE" in
    2|3|4) ;;
    *) echo "Usage: $0 [2|3|4]" >&2; exit 2 ;;
esac
DIR="$(mktemp -d /tmp/acp2acp-team.XXXXXX)"
trap 'rm -rf "$DIR"' EXIT
mkdir -m 700 "$DIR/source" "$DIR/output"
git -C "$DIR/source" init -q
git -C "$DIR/source" config user.name "Patch fixture"
git -C "$DIR/source" config user.email "fixture@example.invalid"
cat > "$DIR/source/app.py" <<'PY'
def greeting():
    return "hello"

def farewell():
    return "bye"
PY
cat > "$DIR/source/check.py" <<'PY'
from app import greeting, farewell
assert (greeting(), farewell()) in [("Hello", "bye"), ("hello", "Bye")]
print("TEST_EVIDENCE: exactly one requested behavior changed.")
PY
git -C "$DIR/source" add app.py check.py
git -C "$DIR/source" commit -qm fixture
base="$(git -C "$DIR/source" rev-parse HEAD)"
python3 - "$DIR" "$ROOT" "$(command -v git)" "$(command -v python3)" "$TEAM_SIZE" <<'PY'
import pathlib,json,sys
p,root,git,python,size=pathlib.Path(sys.argv[1]),pathlib.Path(sys.argv[2]),*sys.argv[3:]
role_names=["pi","codex","opencode","claude-code"][:int(size)]
config=dict(repo=str(p/"source"), output=str(p/"output"),acp2acp=str(root/"target/debug/acp2acp"),git=git,
  check=dict(command=python,args=["check.py"],approved_in_isolated_environment=True),
  peers={s:dict(command=python,args=[str(root/"scripts"/"fixtures"/"patch_fixture.py"),s,*role_names]) for s in role_names},
  tasks=[dict(lead="codex",brief="PATCH_WORKFLOW_GREET: capitalize hello",allowed_files=["app.py"],runner_timeout_seconds=30),
         dict(lead="pi",brief="PATCH_WORKFLOW_FAREWELL: capitalize bye",allowed_files=["app.py"],runner_timeout_seconds=30)])
(p/"team.json").write_text(json.dumps(config))
PY
python3 "$ROOT/team_patch.py" "$DIR/team.json"
python3 - "$DIR/output" "$TEAM_SIZE" <<'PY'
import pathlib,json,sys
root=pathlib.Path(sys.argv[1]); size=int(sys.argv[2]); roles={}
for p in root.iterdir():
    r=json.loads((p/"result.json").read_text()); a=json.loads((p/"handoffs.json").read_text()); d=(p/"proposal.diff").read_text()
    assert r["ready_for_human"] and r["tests_passed"] and r["review_approved"],r
    assert r["terminal_reply"].endswith(r["digest"]),r
    assert sum(x["sender"]==r["lead"] and x["recipient"]=="patch-owner" and x["kind"]=="reply" for x in a)==1,a
    observed={x["action"]:x["actor"] for x in r["audit"]}
    assert observed["edited"] != r["lead"], observed
    assert observed["review-approved"] != observed["edited"], observed
    if size == 2:
        assert observed["tests-passed"] == observed["review-approved"] == r["lead"], observed
    elif size == 3:
        assert observed["tests-passed"] == r["lead"] and observed["review-approved"] != r["lead"], observed
    else:
        assert len({observed["edited"],observed["tests-passed"],observed["review-approved"],r["lead"]}) == 4, observed
    for action in ("edited", "tests-passed", "review-approved"):
        assert [x["digest"] for x in r["audit"] if x["action"] == action] == [r["digest"]], r
    assert sum(x["sender"] == r["lead"] and x["kind"] == "request" for x in a) == size - 1, a
    assert any(x["action"]=="tests-passed" and "TEST_EVIDENCE" in x["detail"] for x in r["audit"]),r
    assert ('+    return "Hello"' if r["lead"]=="codex" else '+    return "Bye"') in d
    roles[r["lead"]]=observed
assert set(roles)=={"codex","pi"},roles
assert roles["pi"]["edited"] != roles["codex"]["edited"], roles
print(f"PASS: {size} peers, two leads, distinct tested and independently reviewed real Git diffs.")
PY
[[ "$base" == "$(git -C "$DIR/source" rev-parse HEAD)" ]]
[[ -z "$(git -C "$DIR/source" status --porcelain)" ]]
