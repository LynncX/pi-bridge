#!/usr/bin/env bash
# pi-bridge E2E test — spawns a real pi instance with the bridge extension
# and exercises the unified multi-client protocol against it.
# Created: 2026-02-13; extended 2026-12-04 for multi-client/events/replay/inject-cap.
# Goal: discovery, liveness, command round-trip, multi-client serial ack,
# dual-subscriber fan-out, replay catch-up, inject cap, clean shutdown.
#
# Usage: bash test/e2e.sh   (requires: pi, node_modules installed)

set -u
cd "$(dirname "$0")/.."
TSX="node_modules/.bin/tsx"
LOGDIR="$(mktemp -d)"
fail() { echo "FAIL: $1"; kill "$BPID" 2>/dev/null; kill "${S1:-}" "${S2:-}" 2>/dev/null; exit 1; }

pi --mode rpc --no-extensions -e ./extensions/pi-bridge.ts \
   < <(sleep 120) >"$LOGDIR/pi-stdout.log" 2>"$LOGDIR/pi-stderr.log" &
BPID=$!
trap 'kill $BPID 2>/dev/null; kill "${S1:-}" "${S2:-}" 2>/dev/null' EXIT
sleep 4

echo "--- list"
$TSX cli/pi-bridge.ts --id "$BPID" list | grep -q "pid=$BPID" || fail "list: instance not discovered"

echo "--- ping"
$TSX cli/pi-bridge.ts --id "$BPID" ping | grep -q '"pong": true' || fail "ping"

echo "--- get_state"
STATE=$($TSX cli/pi-bridge.ts --id "$BPID" get_state)
echo "$STATE" | grep -q '"isIdle": true' || fail "get_state idle"
echo "$STATE" | grep -q '"sessionFile"' || fail "get_state sessionFile"

echo "--- unknown command -> exit 4"
$TSX cli/pi-bridge.ts --id "$BPID" --timeout 3000 frobnicate >/dev/null 2>&1
[ $? -eq 4 ] || fail "unknown command exit code"

echo "--- two live subscribers"
$TSX cli/pi-bridge.ts --id "$BPID" subscribe --since 0 --duration 60000 >"$LOGDIR/sub1.jsonl" 2>/dev/null &
S1=$!
$TSX cli/pi-bridge.ts --id "$BPID" subscribe --since 0 --duration 60000 >"$LOGDIR/sub2.jsonl" 2>/dev/null &
S2=$!
sleep 1.5

echo "--- small inject buffers"
$TSX cli/pi-bridge.ts --id "$BPID" inject "context for the next prompt" | grep -q '"buffered": 1' || fail "inject buffer"

echo "--- concurrent prompts from two clients (serial ack, per-request responses)"
$TSX cli/pi-bridge.ts --id "$BPID" --timeout 30000 prompt "e2e prompt one" >"$LOGDIR/p1.out" 2>"$LOGDIR/p1.err" &
WP1=$!
$TSX cli/pi-bridge.ts --id "$BPID" --timeout 30000 prompt "e2e prompt two" >"$LOGDIR/p2.out" 2>"$LOGDIR/p2.err" &
WP2=$!
wait $WP1 || fail "prompt one failed: $(cat "$LOGDIR/p1.err")"
wait $WP2 || fail "prompt two failed: $(cat "$LOGDIR/p2.err")"
grep -q '"disposition"' "$LOGDIR/p1.out" || fail "prompt one response shape"
grep -q '"disposition"' "$LOGDIR/p2.out" || fail "prompt two response shape"

echo "--- both subscribers see settled frames (live fan-out)"
for i in $(seq 1 60); do
  if grep -q '"type":"settled"' "$LOGDIR/sub1.jsonl" 2>/dev/null && \
     grep -q '"type":"settled"' "$LOGDIR/sub2.jsonl" 2>/dev/null; then
    break
  fi
  sleep 1
done
grep -q '"type":"settled"' "$LOGDIR/sub1.jsonl" || fail "subscriber 1 missed settled"
grep -q '"type":"settled"' "$LOGDIR/sub2.jsonl" || fail "subscriber 2 missed settled"

echo "--- reconnect replay: third client catches up from journal via since:0"
$TSX cli/pi-bridge.ts --id "$BPID" subscribe --since 0 --duration 4000 >"$LOGDIR/sub3.jsonl" 2>/dev/null
grep -q '"type":"settled"' "$LOGDIR/sub3.jsonl" || fail "replay did not deliver journaled frames"

echo "--- inject accumulation hits the cap -> exit 4 with overflow error"
# One argv argument cannot exceed MAX_ARG_STRLEN (128KB), so the 256KiB cap is
# reached by accumulating several 100KB injects — also proves accumulation works.
CHUNK=$(head -c 100000 /dev/zero | tr '\0' 'x')
CODE=0
for i in 1 2 3 4; do
  OUT=$($TSX cli/pi-bridge.ts --id "$BPID" --timeout 5000 inject "$CHUNK" 2>&1)
  CODE=$?
  [ $CODE -eq 4 ] && break
done
[ $CODE -eq 4 ] || fail "inject cap exit code (got $CODE)"
echo "$OUT" | grep -q "overflow" || fail "inject cap error message"

echo "--- get_state busy (relaxed)"
sleep 1
$TSX cli/pi-bridge.ts --id "$BPID" get_state | grep -q '"isIdle": false' || echo "note: run already settled (fast provider), skipping busy check"

kill "$S1" "$S2" 2>/dev/null
kill "$BPID" 2>/dev/null; wait "$BPID" 2>/dev/null
sleep 1

echo "--- clean shutdown"
grep -q "\"pid\": $BPID" ~/.cache/pi-bridge/registry.json && fail "registry entry not removed"  # own entry must be gone; other live instances are fine
[ ! -e ~/.cache/pi-bridge/$BPID.sock ] || fail "socket not removed"

echo "ALL PASSED"
