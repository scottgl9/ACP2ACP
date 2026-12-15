#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
umask 077
BIN="${ACP2ACP_BIN:-$ROOT/target/debug/acp2acp}"
DIR="$(mktemp -d /tmp/acp2acp.XXXXXX)"
router=
reviewer=
writer=
cleanup() {
  for pid in "$reviewer" "$writer" "$router"; do
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
  rm -rf -- "$DIR"
}
trap cleanup EXIT
mkdir -m 700 "$DIR/router" "$DIR/reviewer" "$DIR/writer"
openssl rand -hex 32 > "$DIR/writer.key"
openssl rand -hex 32 > "$DIR/reviewer.key"
w=$("$BIN" hash-token < "$DIR/writer.key")
r=$("$BIN" hash-token < "$DIR/reviewer.key")
printf '{"agents":{"writer":{"team":"desk","token_sha256":"%s","allow":["reviewer"]},"reviewer":{"team":"desk","token_sha256":"%s"}}}\n' "$w" "$r" > "$DIR/router/policy.json"
SOCK="$DIR/router/router.sock"
start_router() {
  "$BIN" serve "$DIR/router" &
  router=$!
  for _ in {1..100}; do [[ -S "$SOCK" ]] && return; sleep .05; done
  echo 'Router did not start' >&2
  return 1
}
want() {
  local peer=$1 pattern=$2
  for _ in {1..100}; do
    if "$BIN" inbox "$peer" "$DIR/$peer" | grep -Fq -- "$pattern"; then return 0; fi
    sleep .05
  done
  echo "Missing $pattern from $peer inbox" >&2
  return 1
}
expires=$(python3 -c 'import time; print(int(time.time())+300)')
printf '{"message_id":"assignment","conversation_id":"draft","recipient":"reviewer","kind":"request","text":"Proofread the sample.","expires_at":%d}\n' "$expires" > "$DIR/request.json"
printf '{"message_id":"answer","conversation_id":"draft","reply_to":"assignment","recipient":"writer","kind":"reply","text":"Sample checked.","expires_at":%d}\n' "$expires" > "$DIR/reply.json"
start_router
"$BIN" send "$SOCK" writer "$DIR/writer.key" < "$DIR/request.json" | grep -Fq '"queued"'
kill "$router"
wait "$router"
router=
start_router
"$BIN" listen "$SOCK" reviewer "$DIR/reviewer.key" "$DIR/reviewer" &
reviewer=$!
"$BIN" listen "$SOCK" writer "$DIR/writer.key" "$DIR/writer" &
writer=$!
want reviewer '"message_id": "assignment"'
# The receiver commits before the router marks its acknowledgement. Wait for
# the router receipt before sending a reply on the scoped return route.
accepted=0
for _ in {1..100}; do
  if "$BIN" send "$SOCK" writer "$DIR/writer.key" < "$DIR/request.json" | grep -Fq '"accepted"'; then accepted=1; break; fi
  sleep .05
done
[[ "$accepted" == 1 ]]
"$BIN" send "$SOCK" reviewer "$DIR/reviewer.key" < "$DIR/reply.json" | grep -Fq '"queued"'
want writer '"message_id": "answer"'
echo "PASS: persisted offline request, router restart, and scoped reply"
