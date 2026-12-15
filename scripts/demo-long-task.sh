#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
BIN="$(cd "$(dirname "${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}")" && pwd)/$(basename "${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}")"
FIXTURE="$ROOT/scripts/fixtures/coordination_fixture.py"
DIR="$(mktemp -d /tmp/acp2acp-long.XXXXXX)"
router=; lead=; helper=; listener=; mirror=
cleanup() {
  local code=$?
  for pid in "$mirror" "$lead" "$helper" "$listener" "$router"; do
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
  if ((code != 0)); then
    "$BIN" work amber "$DIR/amber" || true
    "$BIN" work indigo "$DIR/indigo" || true
  fi
  rm -rf -- "$DIR"
}
trap cleanup EXIT
mkdir -m 700 "$DIR/router"
for id in human amber indigo; do
  mkdir -m 700 "$DIR/$id"
  openssl rand -hex 32 > "$DIR/$id.key"
  "$BIN" hash-token < "$DIR/$id.key" > "$DIR/$id.verifier"
done
python3 - "$DIR" "$FIXTURE" "$(command -v python3)" <<'PY'
import json,pathlib,sys
base,fixture,python=pathlib.Path(sys.argv[1]),sys.argv[2],sys.argv[3]
grants={}
for name,allowed in {"human":["amber"],"amber":["indigo"],"indigo":[]}.items():
    grants[name]=dict(team="desk",token_sha256=(base/f"{name}.verifier").read_text().strip(),allow=allowed)
    if name!="human":
        (base/f"{name}.json").write_text(json.dumps(dict(harness="opencode",command=python,
            args=[fixture,name,"indigo" if name=="amber" else "amber"],workspace=str(base/name/"work"))))
(base/"router"/"policy.json").write_text(json.dumps(dict(agents=grants)))
PY
SOCK="$DIR/router/router.sock"
start_router() {
  "$BIN" serve "$DIR/router" & router=$!
  for _ in {1..100}; do [[ -S "$SOCK" ]] && return; sleep .05; done
  echo "Router did not start" >&2; return 1
}
start_lead() {
  "$BIN" agent "$SOCK" amber "$DIR/amber.key" "$DIR/amber" "$DIR/amber.json" & lead=$!
}
start_router
start_lead
"$BIN" listen "$SOCK" human "$DIR/human.key" "$DIR/human" & listener=$!
ack="$(printf 'PRIMARY LONG: run three stages.\n' |
  "$BIN" ask "$SOCK" human "$DIR/human.key" amber --ttl-seconds 7200)"
key="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["conversation_id"])' "$ack")"
checkpoint=false
for _ in {1..140}; do
  state="$("$BIN" receipt "$SOCK" human "$DIR/human.key" "$key")"
  if [[ "$state" == *"Stage 1 checkpoint saved"* ]]; then checkpoint=true; break; fi
  sleep .1
done
[[ "$checkpoint" == true ]]
if [[ -n "${ACP2ACP_TEST_WORKBOARD_BIN:-}" ]]; then
  BOARD="$ACP2ACP_TEST_WORKBOARD_BIN"
  run_board() {
    "$BOARD" --db "$DIR/board.sqlite3" --actor board-mirror run "$1"
  }
  run_board '{"op":"agent_register","id":"board-mirror","name":"Board mirror"}' >/dev/null
  run_board '{"op":"project_create","key":"TEAM","name":"Disposable team demo"}' >/dev/null
  run_board '{"op":"issue_create","project":"TEAM","kind":"story","title":"Collect example review"}' >/dev/null
  run_board '{"op":"issue_create","project":"TEAM","kind":"story","title":"Unrelated issue"}' >/dev/null
  run_board '{"op":"api_key_create","agent":"board-mirror","label":"ACP fixture mirror"}' |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["result"]["api_key"])' > "$DIR/board.key"
  mkdir -m 700 "$DIR/mirror"
  python3 - "$DIR" "$key" "$BOARD" <<'PYBOARD'
import json,pathlib,sys
root,key,binary=pathlib.Path(sys.argv[1]),sys.argv[2],sys.argv[3]
cfg=dict(socket=str(root/"router/router.sock"),requester="human",request_id=key,
  requester_token_file=str(root/"human.key"),issue_key="TEAM-1",workboard_bin=binary,
  workboard_db=str(root/"board.sqlite3"),workboard_key_file=str(root/"board.key"),state_dir=str(root/"mirror"))
(root/"mirror.json").write_text(json.dumps(cfg))
PYBOARD
  "$BIN" workboard-sync "$DIR/mirror.json"
  "$BIN" workboard-sync "$DIR/mirror.json" --watch &
  mirror=$!
fi
kill "$lead"; wait "$lead"; lead=
kill "$router"; wait "$router"; router=
start_router
start_lead
"$BIN" agent "$SOCK" indigo "$DIR/indigo.key" "$DIR/indigo" "$DIR/indigo.json" & helper=$!
complete=false
for _ in {1..175}; do
  got="$("$BIN" inbox human "$DIR/human")"
  if python3 -c 'import json,sys; rows=[x["message"] for x in json.loads(sys.argv[1]) if x["message"]["conversation_id"]==sys.argv[2]]; r=[x for x in rows if x["kind"]=="reply"]; u=[x for x in rows if x["kind"]=="update"]; sys.exit(not(len(r)==1 and r[0]["text"].startswith("FINAL_LONG") and len(u)==3 and len({x["message_id"] for x in u})==3))' "$got" "$key"; then complete=true;break;fi
  sleep .15
done
[[ "$complete" == true ]]
echo "PASS: router and coordinator restarted after stage one; three checkpoint updates and one final reply."

if [[ -n "${ACP2ACP_TEST_WORKBOARD_BIN:-}" ]]; then
  mirror_done=false
  for _ in {1..100}; do
    if ! kill -0 "$mirror" 2>/dev/null; then mirror_done=true; break; fi
    sleep .15
  done
  [[ "$mirror_done" == true ]]
  wait "$mirror"; mirror=
  "$BIN" workboard-sync "$DIR/mirror.json"
  run_board '{"op":"comment_list","key":"TEAM-1"}' | python3 -c '
import json,sys
result=json.load(sys.stdin)["result"]
items=result if isinstance(result,list) else result["comments"]
text=[i["body"] for i in items]
assert len(text)==5 and len(set(text))==5,text
assert all("ACP2ACP request " in t for t in text),text
assert sum("checkpoint saved" in t for t in text)==3,text
assert sum("Final reply delivered" in t for t in text)==1,text
assert not any(("PRIMARY LONG" in t or "LONG_EVIDENCE" in t or "FINAL_LONG" in t) for t in text),text
'
  run_board '{"op":"comment_list","key":"TEAM-2"}' | python3 -c '
import json,sys
result=json.load(sys.stdin)["result"];assert (result if isinstance(result,list) else result["comments"])==[]
'
  # A conflicting configuration is not another authorization for this local binding.
  sed -e 's/TEAM-1/TEAM-2/' "$DIR/mirror.json" >"$DIR/changed.json"
  if "$BIN" workboard-sync "$DIR/changed.json"; then echo "Mirror allowed changing a bound issue" >&2; exit 1; fi
  run_board '{"op":"issue_get","key":"TEAM-1"}' | python3 -c '
import json,sys
issue=json.load(sys.stdin)["result"]["issue"]
assert issue["state"]=="backlog" and issue["assignee"] is None and issue["lease"] is None
assert issue["submission"] is None and issue["review"] is None
'
  echo "PASS: Workboard received only five safe milestone comments, once each; issue state and unrelated issue unchanged."
fi
