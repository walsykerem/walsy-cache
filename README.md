# walsy-cache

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
- The `TYPE` command is exposed as `type_` because `type` is a reserved word.

## Custom transport

Implement `Requester` to route requests through your own HTTP stack, then hand
it to `Walsy::new`. `tests/transport.rs` shows a mock implementation.

## Options

`WalsyOptions` toggles `automatic_deserialization`, `latency_logging`,
`enable_telemetry`, `enable_auto_pipelining` and `read_your_writes`.

## License

MIT
