# walsy-cache

Full usage guide, e2e inventory, benchmark method and results:
[docs/USAGE.md](docs/USAGE.md).

## Install

```toml
[dependencies]
walsy-cache = "0.1"
```

Async Walsy client for the walsy HTTP protocol. Every command goes out as a
JSON body to the configured base URL, and the response body is JSON-parsed
recursively unless you disable automatic deserialization.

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

## What is included

- String, key, hash, list, set, sorted set, stream, geo, HyperLogLog, bit,
  server and `ar*` array commands, plus the `JSON.*` and `FUNCTION` families.
- `pipeline()` and `multi()` for batched round trips. Concurrent futures are
  batched by default; writes and reads are dispatched in the same tick, so
  order on the wire is scheduler-dependent. Set
  `enable_auto_pipelining: false` to send each command on its own.
- `Subscriber` for SSE streaming (`subscribe`/`psubscribe`).
- Search and vector index builders.
- The `TYPE` command is exposed as `type_` since `type` is a reserved word.
- Automatic retries with exponential backoff, `ReadYourWrites` sync tokens,
  base64 response decoding and opt-in telemetry headers.

## Fixture server

`examples/cache_server.rs` is a dependency-free HTTP/1.1 server used by the test
suites and the benchmarks. Run it with `cargo run --example cache_server`; it
listens on `127.0.0.1:8080` and reads its settings from the environment.

| Route | Methods | Purpose |
| --- | --- | --- |
| `/`, `/pipeline` | `POST` | JSON command, or an array of commands |
| `/k/{key}` | `GET`, `PUT`, `DELETE` | REST cache face with validators |
| `/health` | `GET` | Entry count and readiness |
| `/metrics`, `/admin/metrics` | `GET` | Counters and cache-hit ratio |

Settings: `WALSY_TOKEN` and `WALSY_ADMIN_TOKEN` require `Authorization: Bearer`,
`WALSY_RATE_LIMIT` caps requests per second per peer, `WALSY_STALE_WINDOW_MS`
allows serving a stale value when the request permits `max-stale`, and
`WALSY_MAX_ENTRIES` bounds the store.

The REST face follows RFC 9110/9111 for conditional requests: strong `ETag` and
`Last-Modified` are derived from the stored value, `If-None-Match`,
`If-Modified-Since`, `If-Match` and `If-Unmodified-Since` are evaluated before
the response is built. HTTP `Range` is not implemented; full representations are
returned. Framing is strict:
`Content-Length` must be present and single, `Transfer-Encoding: chunked` is
decoded, `obs-fold` lines and duplicate `Host` fields are rejected, and
pipelined requests on one connection keep their order.

HTTP/2, TLS, persistence and clustering are out of scope for the fixture.

## Custom transport

Implement `Requester` to route requests through your own HTTP stack, then hand
it to `Walsy::new`.

## Options

`WalsyOptions` toggles `automatic_deserialization`, `latency_logging`,
`enable_telemetry`, `enable_auto_pipelining` and `read_your_writes`.

## License

MIT
