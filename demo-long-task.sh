#!/usr/bin/env bash
set -euo pipefail
umask 077
BIN="$(cd "$(dirname "${ACP2ACP_BIN:-target/debug/acp2acp}")" && pwd)/$(basename "${ACP2ACP_BIN:-target/debug/acp2acp}")"
FIXTURE="$(pwd)/coordination_fixture.py"
DIR="$(mktemp -d /tmp/acp2acp-long.XXXXXX)"
router=; lead=; helper=; listener=
cleanup() {
  local code=$?
  for pid in "$lead" "$helper" "$listener" "$router"; do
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
