#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
BIN="$(cd "$(dirname "${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}")" && pwd)/$(basename "${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}")"
FIXTURE="$ROOT/scripts/fixtures/coordination_fixture.py"
DIR="$(mktemp -d /tmp/acp2acp-coord.XXXXXX)"
pids=()
cleanup() {
  local status=$?
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  if ((status != 0)); then
    for id in amber indigo; do
      "$BIN" work "$id" "$DIR/$id" || true
    done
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
for name,allowed in {"human":["amber","indigo"],"amber":["indigo"],"indigo":["amber"]}.items():
    grants[name]=dict(team="desk",token_sha256=(base/f"{name}.verifier").read_text().strip(),
                      allow=allowed,description="Good at checking setup examples")
    if name!="human":
        (base/f"{name}.json").write_text(json.dumps(dict(harness="opencode", command=python,
            args=[fixture,name,allowed[0]],workspace=str(base/name/"work"))))
(base/"router"/"policy.json").write_text(json.dumps(dict(agents=grants)))
PY
SOCK="$DIR/router/router.sock"
"$BIN" serve "$DIR/router" & pids+=("$!")
for _ in {1..100}; do [[ -S "$SOCK" ]] && break; sleep .05; done
[[ -S "$SOCK" ]]
"$BIN" listen "$SOCK" human "$DIR/human.key" "$DIR/human" & pids+=("$!")
for id in amber indigo; do
  "$BIN" agent "$SOCK" "$id" "$DIR/$id.key" "$DIR/$id" "$DIR/$id.json" & pids+=("$!")
done
for owner in amber indigo; do
  receipt="$(printf 'PRIMARY: Make the setup guide clearer.\n' | "$BIN" ask "$SOCK" human "$DIR/human.key" "$owner")"
  key="$(python3 -c 'import json,sys; x=json.loads(sys.argv[1]); assert x["coordinator"]==sys.argv[2]; print(x["conversation_id"])' "$receipt" "$owner")"
  complete=false
  for _ in {1..120}; do
    result="$("$BIN" inbox human "$DIR/human")"
    if python3 -c 'import json,sys; a=json.loads(sys.argv[1]); key,owner=sys.argv[2:]; rows=[x for x in a if x["message"]["conversation_id"]==key and x["message"]["kind"]=="reply"]; sys.exit(not (len(rows)==1 and rows[0]["sender"]==owner and rows[0]["message"]["reply_to"]==key and rows[0]["message"]["text"].startswith("FINAL_"+owner)))' "$result" "$key" "$owner"; then
      complete=true
      break
    fi
    sleep .15
  done
  [[ "$complete" == true ]] || { echo "$owner did not return the final answer" >&2; exit 1; }
  echo "PASS: $owner coordinated, answered questions while paused, and sent one final reply."
done
