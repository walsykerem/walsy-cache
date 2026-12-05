# Global HTTP cache contract

Language-neutral contract for any REST cache exposing `/k/{key}`. No language
client, SDK, package file or new dependency is required: the runner is POSIX
`sh` plus `curl`, a generic HTTP CLI.

## Base URL

`WALSY_ADDR` defaults to `127.0.0.1:8123`. A value beginning with `http://` or
`https://` is used as-is; otherwise `http://` is prepended.

## Required requests

| Step | Request | Required response |
| --- | --- | --- |
| Write | `PUT /k/<key>` with `Content-Type: application/json` and body `{"value":"..."}` | `200` or `201` |
| Write with TTL | same body plus `"ttl_ms":<non-negative integer>` | `200` or `201` |
| Read | `GET /k/<key>` | `200`, non-empty `ETag` |
| Revalidate | `GET /k/<key>` with `If-None-Match: <ETag>` | `304`, empty body |

Header names are case-insensitive. `ttl_ms` is optional; omitting it means no
expiry. Keys used by the runner match `[A-Za-z0-9._-]+`.

## Optional stale boundary

Set `WALSY_CONTRACT_STALE=1` to add a timing check. The runner writes a key with
`ttl_ms:100`, waits, then requires:

1. `GET` with `Cache-Control: max-stale=<WALSY_CONTRACT_MAX_STALE_SECS>` (default `5`) -> `200`
2. `GET` with `Cache-Control: max-stale=0` -> `404`

The server must be started with a stale window longer than the wait, for example
`WALSY_STALE_WINDOW_MS=5000`. Default wait is one second; override with
`WALSY_CONTRACT_STALE_SLEEP_SECS`.

## Run

```sh
sh scripts/global_http_contract.sh
```

Environment:

| Variable | Default | Purpose |
| --- | --- | --- |
| `WALSY_ADDR` | `127.0.0.1:8123` | Base URL or host:port |
| `WALSY_CONTRACT_KEY` | `global-http-contract-<pid>` | Safe cache key |
| `WALSY_CONTRACT_TTL_MS` | unset | Add `ttl_ms` to the main PUT |
| `WALSY_CONTRACT_STALE` | `0` | Run the optional max-stale check |
| `WALSY_CONTRACT_STALE_SLEEP_SECS` | `1` | Seconds between stale PUT and GET |
| `WALSY_CONTRACT_MAX_STALE_SECS` | `5` | `max-stale` seconds in the first stale GET |

Success prints `PASS global HTTP cache contract` and exits `0`; each mismatch
prints `FAIL ...` on stderr and exits non-zero.
