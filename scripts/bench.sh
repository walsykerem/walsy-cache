#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
addr=${WALSY_ADDR:-127.0.0.1:8123}

cargo build --release --example cache_server --example bench_client
WALSY_ADDR="$addr" ./target/release/examples/cache_server &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT

ready=0
i=0
while [ "$i" -lt 50 ]; do
    if ! kill -0 "$server" 2>/dev/null; then
        echo "fixture server exited before ready on $addr" >&2
        exit 1
    fi
    if curl -fsS "http://$addr/health" >/dev/null 2>&1; then
        ready=1
        break
    fi
    i=$((i + 1))
    sleep 0.1
done
[ "$ready" = 1 ] || { echo "fixture server not ready on $addr" >&2; exit 1; }

WALSY_ADDR="$addr" ./target/release/examples/bench_client
