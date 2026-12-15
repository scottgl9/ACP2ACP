#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
BIN="$(cd "$(dirname "${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}")" && pwd)/$(basename "${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}")"
FIXTURE="$ROOT/scripts/fixtures/four_fixture.py"
DIR="$(mktemp -d /tmp/acp2acp-four.XXXXXX)"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  rm -rf -- "$DIR"
}
trap cleanup EXIT
mkdir -m 700 "$DIR/router"
roles=(pi opencode codex claude-code)
for role in observer "${roles[@]}"; do
  mkdir -m 700 "$DIR/$role"
  openssl rand -hex 32 > "$DIR/$role.key"
  "$BIN" hash-token < "$DIR/$role.key" > "$DIR/$role.verifier"
done
python3 - "$DIR" "$FIXTURE" "$(command -v python3)" <<'PY'
import json,pathlib,sys,time
base,fixture,python=pathlib.Path(sys.argv[1]),sys.argv[2],sys.argv[3]
roles=['observer','pi','opencode','codex','claude-code']
grants={}
for n,role in enumerate(roles):
    following=roles[n+1] if n+1<len(roles) else ''
    grants[role]=dict(team='desk',token_sha256=(base/f'{role}.verifier').read_text().strip(),
                     allow=[following] if following else [])
    if role!='observer':
        (base/f'{role}.json').write_text(json.dumps(dict(harness=role,command=python,
            args=[fixture,role,following],workspace=str(base/role/'work'))))
(base/'router'/'policy.json').write_text(json.dumps(dict(agents=grants)))
(base/'start.json').write_text(json.dumps(dict(message_id='start',conversation_id='four',
    recipient='pi',kind='request',text='Check the sample note.',expires_at=int(time.time())+300)))
PY
SOCK="$DIR/router/router.sock"
"$BIN" serve "$DIR/router" & pids+=("$!")
for _ in {1..100}; do [[ -S "$SOCK" ]] && break; sleep .05; done
[[ -S "$SOCK" ]]
"$BIN" listen "$SOCK" observer "$DIR/observer.key" "$DIR/observer" & pids+=("$!")
start_peer() {
  local role=$1
  "$BIN" agent "$SOCK" "$role" "$DIR/$role.key" "$DIR/$role" "$DIR/$role.json" & pids+=("$!")
}
for role in pi opencode codex; do start_peer "$role"; done
"$BIN" send "$SOCK" observer "$DIR/observer.key" < "$DIR/start.json" | grep -Fq '"queued"'
for i in 0 1 2 3; do
  role="${roles[$i]}"
  if [[ "$role" == claude-code ]]; then
    # The Codex-profile fixture only reports a finished turn after it has
    # received the router's durable queue receipt for its offline teammate.
    "$BIN" inbox "$role" "$DIR/$role" | python3 -c 'import json,sys; assert json.load(sys.stdin)==[]'
    start_peer "$role"
  fi
  done_ok=0
  for _ in {1..100}; do
    if "$BIN" work "$role" "$DIR/$role" | grep -Fq '"status": "sent"'; then done_ok=1; break; fi
    sleep .1
  done
  [[ "$done_ok" == 1 ]] || { echo "$role did not finish" >&2; exit 1; }
  "$BIN" work "$role" "$DIR/$role" | python3 -c 'import json,sys; a=json.load(sys.stdin); assert len(a)==1 and a[0]["status"]=="sent";'
  echo "PASS: $role fixture began one ACP turn and published its result"
done
