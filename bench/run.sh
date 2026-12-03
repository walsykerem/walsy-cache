#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

ROUNDS=${ROUNDS:-3}
rm -rf bench/results
mkdir -p bench/results
export WALSY_ADDR=127.0.0.1:8123

for round in $(seq 1 "$ROUNDS"); do
  cargo run --release --quiet --example cache_server &
  SERVER=$!
  for _ in $(seq 1 240); do
    if curl -s -X POST -d '["PING"]' "http://$WALSY_ADDR" >/dev/null 2>&1; then
      break
    fi
    sleep 0.1
  done

  echo "== round $round"
  python3 bench/py_client.py
  node bench/ts_client.ts
  go run bench/go_client.go
  cargo run --release --quiet --example bench_client

  kill "$SERVER" 2>/dev/null || true
  wait "$SERVER" 2>/dev/null || true
  mkdir -p "bench/results/round-$round"
  mv bench/results/*.json "bench/results/round-$round/"
done

python3 bench/report.py
