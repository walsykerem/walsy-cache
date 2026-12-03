#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

rm -rf bench/results
mkdir -p bench/results

cargo run --release --quiet --example cache_server &
SERVER=$!
trap 'kill "$SERVER" 2>/dev/null || true' EXIT

for _ in $(seq 1 240); do
  if curl -s -X POST -d '["PING"]' http://127.0.0.1:8123 >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

echo "== Python"
python3 bench/py_client.py
echo "== TypeScript"
node bench/ts_client.ts
echo "== Go"
go run bench/go_client.go
echo "== Rust"
cargo run --release --quiet --example bench_client

python3 bench/report.py
