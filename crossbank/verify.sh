#!/usr/bin/env bash
# Acceptance gate for the crossbank package.
# Runs vet, the Go test suite (race optional via RACE=1), builds the CLI and
# exercises the headline latency-isolation and SIGKILL recovery scenarios.
set -euo pipefail

cd "$(dirname "$0")/.."

GO="${GO:-go}"
command -v "$GO" >/dev/null 2>&1 || { echo "go not found on PATH"; exit 1; }

echo "== go vet =="
"$GO" vet ./crossbank/ ./crossbanktest/

echo "== go test =="
if [ "${RACE:-0}" = "1" ]; then
  "$GO" test -race -count=1 -timeout 600s ./crossbanktest/
else
  "$GO" test -count=1 -timeout 300s ./crossbanktest/
fi

echo "== build CLI =="
WORK="$(mktemp -d)"
BIN="$WORK/crossbank"
"$GO" build -o "$BIN" ./crossbank/cmd/crossbank/
trap 'rm -rf "$WORK"' EXIT

echo "== CLI init/transfer/get =="
ROOT="$WORK/bankroot"
"$BIN" init -root "$ROOT" -a-accounts 6 -b-accounts 6 -initial 1000000000 >/dev/null
"$BIN" transfer -root "$ROOT" -from a0 -to b0 -amount 100 >/dev/null
[ "$("$BIN" get -root "$ROOT" -side a -key a0)" = "999999900" ]
[ "$("$BIN" get -root "$ROOT" -side b -key b0)" = "100" ]

echo "== CLI latency isolation (single process; stall bank A 5s, load bank B 10/s) =="
"$BIN" latency -root "$ROOT" -slow-side a -stall 5s -rate 10 -duration 6s

echo "== CLI latency isolation reverse orientation (stall bank B, load bank A) =="
"$BIN" latency -root "$ROOT" -slow-side b -stall 5s -rate 10 -duration 6s

echo "== CLI crash/recover via SIGKILL worker =="
CRASH="$WORK/crash"
"$BIN" init -root "$CRASH" -a-accounts 6 -b-accounts 6 >/dev/null
"$BIN" worker -root "$CRASH" -accounts 6 -ack "$CRASH/ack.log" &
WPID=$!
for _ in $(seq 1 200); do
  n=0; [ -f "$CRASH/ack.log" ] && n=$(wc -l <"$CRASH/ack.log")
  [ "$n" -ge 30 ] && break
  sleep 0.05
done
sleep 0.1
kill -9 "$WPID" 2>/dev/null || true
wait "$WPID" 2>/dev/null || true
"$BIN" recover -root "$CRASH" >/dev/null
TOTAL=0
for i in 0 1 2 3 4 5; do
  a=$("$BIN" get -root "$CRASH" -side a -key "a$i")
  b=$("$BIN" get -root "$CRASH" -side b -key "b$i")
  TOTAL=$((TOTAL + a + b))
done
[ "$TOTAL" -eq 6000000000 ] || { echo "crash total invariant broken: $TOTAL"; exit 1; }
echo "crash recovery total conserved: $TOTAL"

echo
echo "ALL CROSSBANK CHECKS PASSED"
