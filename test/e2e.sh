#!/usr/bin/env bash
# pi-bridge E2E test — spawns a real pi instance with the bridge extension
# and exercises every phase-1 CLI command against it.
# Created: 2026-02-13. Goal: verify discovery, liveness, command round-trip,
# error handling, and clean shutdown.
#
# Usage: bash test/e2e.sh   (requires: pi, node_modules installed)

set -u
cd "$(dirname "$0")/.."
TSX="node_modules/.bin/tsx"
LOGDIR="$(mktemp -d)"
fail() { echo "FAIL: $1"; kill "$BPID" 2>/dev/null; exit 1; }

pi --mode rpc --no-extensions -e ./extensions/pi-bridge.ts \
   < <(sleep 60) >"$LOGDIR/pi-stdout.log" 2>"$LOGDIR/pi-stderr.log" &
BPID=$!
trap 'kill $BPID 2>/dev/null' EXIT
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

echo "--- prompt"
$TSX cli/pi-bridge.ts --id "$BPID" --timeout 30000 prompt "e2e test ping" | grep -q '"disposition"' || fail "prompt"

sleep 1
echo "--- get_state busy"
$TSX cli/pi-bridge.ts --id "$BPID" get_state | grep -q '"isIdle": false' || echo "note: run already settled (fast provider), skipping busy check"

kill "$BPID" 2>/dev/null; wait "$BPID" 2>/dev/null
sleep 1

echo "--- clean shutdown"
grep -q "\"pid\": $BPID" ~/.cache/pi-bridge/registry.json && fail "registry entry not removed"  # own entry must be gone; other live instances are fine
[ ! -e ~/.cache/pi-bridge/$BPID.sock ] || fail "socket not removed"

echo "ALL PASSED"
