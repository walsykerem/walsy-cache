#!/bin/sh
# Language-neutral HTTP/REST cache contract. Transport: curl, no language client.
set -eu

addr=${WALSY_ADDR:-127.0.0.1:8123}
case $addr in
  http://*|https://*) base=$addr ;;
  *) base=http://$addr ;;
esac

key=${WALSY_CONTRACT_KEY:-global-http-contract-$$}
case $key in
  *[!A-Za-z0-9._-]*) printf 'FAIL invalid key: %s\n' "$key" >&2; exit 2 ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' 0 1 2 3 15
hdr=$tmp/headers
body=$tmp/body

fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }

fetch() {
  : > "$hdr"
  : > "$body"
  curl -sS -D "$hdr" -o "$body" -w '%{http_code}' "$@"
}

header() {
  tr -d '\r' < "$hdr" | awk -v name="$1:" \
    'tolower($1) == name { sub(/^[^:]*:[[:space:]]*/, ""); print; exit }'
}

expect() {
  [ "$1" = "$2" ] || fail "$3 expected $2, got $1"
}

value=walsy-http-contract
payload="{\"value\":\"$value\"}"
if [ -n "${WALSY_CONTRACT_TTL_MS:-}" ]; then
  ttl=$WALSY_CONTRACT_TTL_MS
  case $ttl in
    ''|*[!0-9]*) fail 'WALSY_CONTRACT_TTL_MS must be digits' ;;
  esac
  payload="{\"value\":\"$value\",\"ttl_ms\":$ttl}"
fi

code=$(fetch -X PUT -H 'Content-Type: application/json' \
  -d "$payload" "$base/k/$key") || fail 'PUT transport failed'
case $code in
  200|201) ;;
  *) fail "PUT expected 200 or 201, got $code" ;;
esac
printf 'ok PUT /k/%s -> %s\n' "$key" "$code"

code=$(fetch "$base/k/$key") || fail 'GET transport failed'
expect "$code" 200 GET
etag=$(header etag)
[ -n "$etag" ] || fail 'GET missing ETag'
printf 'ok GET /k/%s -> 200 etag=%s\n' "$key" "$etag"

code=$(fetch -H "If-None-Match: $etag" "$base/k/$key") || fail 'conditional GET transport failed'
expect "$code" 304 'conditional GET'
[ ! -s "$body" ] || fail 'conditional GET 304 had a body'
printf 'ok conditional GET /k/%s -> 304\n' "$key"

if [ "${WALSY_CONTRACT_STALE:-0}" = 1 ]; then
  stale_key=$key-stale
  stale_sleep=${WALSY_CONTRACT_STALE_SLEEP_SECS:-1}
  max_stale=${WALSY_CONTRACT_MAX_STALE_SECS:-5}
  case $max_stale in
    ''|*[!0-9]*) fail 'WALSY_CONTRACT_MAX_STALE_SECS must be digits' ;;
  esac
  code=$(fetch -X PUT -H 'Content-Type: application/json' \
    -d '{"value":"walsy-http-contract","ttl_ms":100}' \
    "$base/k/$stale_key") || fail 'stale PUT transport failed'
  case $code in
    200|201) ;;
    *) fail "stale PUT expected 200 or 201, got $code" ;;
  esac
  sleep "$stale_sleep"
  code=$(fetch -H "Cache-Control: max-stale=$max_stale" \
    "$base/k/$stale_key") || fail 'max-stale GET transport failed'
  expect "$code" 200 'max-stale GET'
  code=$(fetch -H 'Cache-Control: max-stale=0' \
    "$base/k/$stale_key") || fail 'max-stale=0 GET transport failed'
  expect "$code" 404 'max-stale=0 GET'
  printf 'ok max-stale boundary /k/%s -> %s then 0 -> 404\n' "$stale_key" "$max_stale"
fi

printf 'PASS global HTTP cache contract\n'
