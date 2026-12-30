#!/usr/bin/env bash
# Kills the engine with SIGKILL several times while orders arrive, then checks that the
# trades topic holds exactly the trades of an uninterrupted in-process run.
#
# Usage: Kafka/crash_test.sh <build-dir> SYMBOL=message.csv [SYMBOL=message.csv ...]
# Needs a running broker with empty orders and trades topics.
set -euo pipefail

if [ $# -lt 2 ]; then
    echo "usage: $0 <build-dir> SYMBOL=message.csv ..." >&2
    exit 2
fi

build=$1
shift
kills=5
rate=${RATE:-40000}

expected=$("$build/lob_feed" --local "$@")
echo "expected: $expected"

"$build/lob_feed" --rate "$rate" "$@" &
feed=$!
trap 'kill "$feed" 2>/dev/null || true' EXIT

for i in $(seq "$kills"); do
    "$build/lob_engine" &
    engine=$!
    sleep 3
    if ! kill -9 "$engine" 2>/dev/null; then
        echo "FAIL: the engine stopped by itself" >&2
        exit 1
    fi
    wait "$engine" 2>/dev/null || true
    echo "--- killed the engine ($i of $kills)"
done

wait "$feed"
"$build/lob_engine" --exit-when-idle 5

actual=$("$build/lob_trades" --summary)
echo "actual:   $actual"
if [ "$actual" != "$expected" ]; then
    echo "FAIL: the trades differ" >&2
    exit 1
fi
echo "PASS: every trade was published exactly once across $kills crashes"
