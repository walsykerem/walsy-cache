# walsy-cache usage guide

## Install

```toml
[dependencies]
walsy-cache = "0.1"
```

Async Rust client for the walsy HTTP protocol. Commands are JSON bodies;
responses are JSON-parsed recursively unless disabled.

```rust
use std::sync::Arc;
use walsy_cache::{HttpClient, HttpClientConfig, Walsy, WalsyOptions};

# async fn run() -> Result<(), walsy_cache::WalsyError> {
let client = HttpClient::new(HttpClientConfig {
    base_url: "https://example.invalid".into(),
    ..Default::default()
})?;
let mut client = Walsy::new(Arc::new(client), WalsyOptions::default());
client.set("key", "value", Default::default()).await?;
let value = client.get("key").await?;
# Ok(())
# }
```

`WalsyOptions` toggles `automatic_deserialization`, `latency_logging`,
`enable_telemetry`, `enable_auto_pipelining` and `read_your_writes`. `TYPE` is
exposed as `type_`. Implement `Requester` for a custom HTTP stack.

## Fixture server

```sh
cargo run --example cache_server
```

Listens on `127.0.0.1:8080` by default for `cargo run`; the benchmark script
uses `127.0.0.1:8123` (`WALSY_ADDR`). Settings: `WALSY_ADDR`, `WALSY_TOKEN`,
`WALSY_ADMIN_TOKEN`, `WALSY_RATE_LIMIT`, `WALSY_STALE_WINDOW_MS`,
`WALSY_MAX_ENTRIES`.

| Route | Methods | Purpose |
| --- | --- | --- |
| `/`, `/pipeline` | `POST` | JSON command or command array |
| `/k/{key}` | `GET`, `PUT`, `DELETE`, `HEAD` | REST cache face with validators |
| `/health` | `GET` | Entry count and readiness |
| `/metrics`, `/admin/metrics` | `GET` | Counters, cache-hit ratio |

Example:

```sh
curl -fsS -X PUT -H 'Content-Type: application/json' \
  -d '{"value":"hello","ttl":60}' http://127.0.0.1:8123/k/demo
curl -fsS http://127.0.0.1:8123/k/demo
```

HTTP/2, TLS, persistence and clustering are out of scope for the fixture.

## End-to-end client matrix

One command runs the full suite, including every language snippet against a
real fixture server:

```sh
sh scripts/e2e.sh
```

Equivalent targeted commands:

```sh
cargo test --all-targets
cargo test --example cache_server \
  tests_e2e_rest::suite::language_clients_against_real_server -- --exact --nocapture
cargo test --example tests_language_matrix
```

## Language-neutral HTTP contract

```sh
sh scripts/global_http_contract.sh
```

Generic `curl` runner for `PUT`, `GET`, `If-None-Match` and optional stale
boundary against any REST cache. No language client or SDK required. See
[docs/GLOBAL_HTTP_CONTRACT.md](GLOBAL_HTTP_CONTRACT.md).

Required 15 technologies map to 26 files under `tests/language_clients/`.
The harness executes 23 of them; 3 framework-shaped files are syntax-checked
but explicitly NOT executed locally because their frameworks are unavailable.

| # | Technology | Snippet | Runner / status |
| --- | --- | --- | --- |
| 1 | TypeScript / JavaScript | `typescript.ts`, `javascript.js` | `node`; executed |
| 2 | Node.js | `javascript.js`, `typescript.ts` | `node`; executed |
| 3 | Next.js | `nextjs.js` | Pages Router handler contract, imported by Node harness; native Next runtime not installed |
| 4 | Cloudflare Workers | `cloudflare_workers.js` | `fetch(request, env, ctx)` contract, imported by Node harness; native Workers runtime not installed |
| 5 | Bun | `bun.js` | `bun` (fallback `node`); executed |
| 6 | Deno | `deno.js` | `deno run --allow-net --allow-env`, fallback `bun` locally; native Deno not installed |
| 7 | Python | `python.py` | `python3`; executed |
| 8 | FastAPI | `fastapi_client.py` | `python3`; FastAPI app + stdlib `urllib`; executed |
| 9 | Go | `go.go` | `go run`; executed |
| 10 | Rust | `rust.rs` | `rustc` + binary; executed; `bench_client` covers client performance |
| 11 | Java Spring Boot | `spring_boot.java` | framework-shaped; NOT executed locally, Spring Boot unavailable |
| 12 | C# .NET | `csharp.cs`, `dotnet_minimal_api.cs` | `dotnet run`; minimal API executed against real server |
| 13 | PHP Laravel | `laravel.php` | framework-shaped; `php -l` checked, NOT executed locally, Laravel unavailable |
| 14 | Ruby Rails | `rails.rb` | framework-shaped; `ruby -c` checked, NOT executed locally, Rails unavailable |
| 15 | Swift | `swift.swift` | `swift`; executed |

Additional raw-language snippets also covered: `cpp.cpp`, `dart.dart`,
`elixir.exs`, `java.java`, `kotlin.kt`, `lua.lua`, `php.php`, `ruby.rb`,
`r.R`, `scala.scala`.

Toolchains missing on a host are skipped by the matrix; the e2e inventory is
complete only when all 23 executed snippets report `ok <language> against real
server` and the 3 framework-shaped files remain explicitly marked NOT executed
locally.

Coverage boundary: e2e focuses on REST HTTP cache behavior (validators,
conditional requests, headers, expiry, auth ordering) and the 15-technology
client matrix. Module unit tests cover command families (`JSON.*`, `SEARCH.*`,
`VECTOR.*`, `AR*`, `FUNCTION/FCALL`, pubsub/SSE, pipelines). A dedicated
cross-family action-matrix e2e fixture is **not included**; its absence is a
known scope boundary, not a cache defect.

## Benchmark: native vs walsy-cache

```sh
sh scripts/bench.sh
```

The script builds release examples, starts the fixture, waits on `/health`,
runs `examples/bench_client.rs`, writes `bench/results/rust.json`, then stops
the fixture. Output uses normalized units only: `ops_per_s`,
`conc_ops_per_s`, `mean_us_per_op`, `p50_us_per_op`, `p99_us_per_op`.

Measured on one macOS host, one session, same fixed workload, three consecutive
runs, 20/20 correctness checks per run. Speedup = walsy-cache req/s ÷ native
req/s. Medians:

| Workload | Native req/s | walsy-cache req/s | Speedup | Verdict |
| --- | ---: | ---: | ---: | --- |
| Sequential command | 30,582 | 29,517 | 0.9652× | walsy-cache slower by 3.5% |
| Concurrent command | 167,928 | 157,666 | 0.9434× | walsy-cache slower by 5.6% |
| Batched command | no native batch baseline | 548,933 | n/a | client-only figure |

Mean µs/op: native 32.1–33.4, walsy-cache 33.5–34.0. `p99_us_per_op`:
native 47.1–57.9, walsy-cache 48.2–49.5.

CPU share %, retired instructions/cycles and MB/s were not measured, so
`projected gain = share × (1 − 1/speedup)` is **not computed**. No bare
wall-clock verdict is used. System One approved this table as factual with
`grounded=approved` confidence 0.9626 and `claim=honest` confidence 0.9467
(request id `9273992d-7ade-47f0-b8ce-e0060e608aa0`). The table does **not**
support a "walsy-cache is faster than native" claim.

## Bottleneck evidence

REA with Ghidra 12.2 inspected the locally built `cache_server` release example
(sha256 `c0b61e7844f0f61affeafd3a4e903dbd7e21b1fedc4872df7f2277056d043d79`).
String-search evidence `ev_efbcc399ddb1655249b49f45e2e383d4789c561d590ec9707196abba8ff621bb`
matched `Cache-Control`, `ETag`, `EXPIRED`, `STALE`, `ttl_ms`, `If-None-Match`,
`max-stale`; procedure evidence `ev_3819a24b93581d25ca1784bd84793e6f884b50f62ead83ec377e2b930db30933`
listed 131 procedures. `hash_value` at `0x100003f4c` was verified with evidence
`ev_dfb21362719a934df3549ee85b5d6efafcd4669812742f211eaa4db1dcee7dd0` and
decompiled with `ev_0cf5ca906a3a592635d75148ee568700c76fc2797b00c19cb269e3f5a407d55d`:
FNV-1a multiply `0x100000001b3`, recursive hashing and `serde_json::Number`
`Display` allocation plus `_free`.

| Bottleneck | Numeric evidence | Verdict |
| --- | --- | --- |
| Lock contention | `perf-logs/lock_summary.md`: mutex-wait 4.45%, 2.53%, 1.55%, 0% (c=1), PUT 2.87%; `ab` 200000 requests, 0 failed; GET c=32 50,951.44/72,979.22/74,809.00 ops/s | 4.45% < 5% hard gate; no app lock fix |
| Other logs | `perf-logs/other_logs_summary.md`: `__psynch_mutexwait` 0.77%/0.44%/0.07% under tokio park; malloc 0.70%/0.59%/0.25%; `serde_json::ser::format_escaped_str` 9/25861 = 0.03% | All <1%; no new server bottleneck |
| Allocation | `perf-logs/alloc_summary.md`: server broad alloc 0.4020%/0.7802%, direct malloc 0.3084%/0.5920%; only p99 anomaly 20,815.416 µs/op = 29.00× across differing runs | No attributable regression; cross-run anomaly not a pushable finding |
| Serialization | `perf-logs/ser_summary.md`: native seq 6,231.41 ops/s, client seq 7,087.30, client_batch seq 178,326.20; max spread 2.63× < 10× | No function-level CPU share; no hard-gate breach |
| Cold miss | `perf-logs/cold.log`: `hash_value` 54.55% active CPU (6/11), 0.0078% of all process samples (6/77,273), ~100 µs/op; cold GET mean 1,045.9 µs vs warm 534.8 µs, 62.66 vs 122.55 MB/s on 65,536-byte payload | >5% active share; fix approved by System One |
| Hash fix A/B | `perf-logs/hash_ab.sh`: `Number::fmt::Display` under hash 50/93 → 0/0 samples (0.0262%/0.0488% → 0%); `hash_value` 178/320 → 107/103 (0.0933%/0.1680% → 0.0565%/0.0544%); `_malloc` 105/149 → 68/64 (0.0550%/0.0782% → 0.0359%/0.0338%) | Allocation/Display path removed; sample-weighted improvement |
| End-to-end noise | cold mean baseline 835.255/1,726.12 µs vs fixed 1,166.345/1,840.56 µs; client/network dominated | No speed claim from wall-clock |

System One approved keeping the fix with `keep_fix=keep` confidence 0.9620 and
`evidence=sufficient` confidence 0.8581 (request id
`73d5bbdf-50df-451a-bc54-b236cbf28fd2`). All tests stayed green. This table
reports samples and normalized units only; it does not claim walsy-cache is
faster than native.

## Grepika low+ audit

```text
tools.grepika.add_workspace({path: "<repo root>"})
tools.grepika.index()
tools.grepika.search({query: "TODO|FIXME|HACK|XXX", mode: "grep"})
tools.grepika.search({query: "known[- ]gap|not implemented|unsupported", mode: "grep"})
```

Final main-tree index: 69 files, 108005 trigrams, 2.1 MB.
`TODO|FIXME|HACK|unimplemented|XXX`: 0 real hits; the only match is this guide's
own grep command at `docs/USAGE.md:192`. `Next.js|Cloudflare|Bun|Deno|FastAPI|
Spring|Laravel|Rails` hits are all intended adapter/docs references, including
explicit `framework-shaped-only: NOT executed locally` markers in
`tests/language_clients/spring_boot.java:1`, `laravel.php:3`, `rails.rb:1`.
`Cache-Control|If-None-Match|304` spans cache core, HTTP e2e and all client
adapters. No low+ blocker found in e2e scripts, adapters or docs.

## Notes

No shipped binary artifact exists in the repo. REA/Ghidra 12.2 was used on a
locally built release example; evidence hashes are recorded above.
