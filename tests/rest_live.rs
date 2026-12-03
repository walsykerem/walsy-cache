// Live smoke suite against a real endpoint. Every test is `#[ignore]` so a
// plain `cargo test` stays offline, and every test returns early unless both
// WALSY_REST_URL and WALSY_REST_TOKEN are set.
//
//   WALSY_REST_URL=https://endpoint.example WALSY_REST_TOKEN=secret \
//     cargo test --test rest_live -- --ignored --nocapture

use std::time::{Duration, Instant};

use serde_json::{json, Value};
use walsy_cache::{HttpClientConfig, JsonGetOptions, Walsy, ZAddOptions, ZRangeOptions};

const TIMEOUT: Duration = Duration::from_secs(5);

fn env_ready() -> bool {
    let url = std::env::var("WALSY_REST_URL").unwrap_or_default();
    let token = std::env::var("WALSY_REST_TOKEN").unwrap_or_default();
    if url.is_empty() || token.is_empty() {
        eprintln!("skipping live test: WALSY_REST_URL and WALSY_REST_TOKEN must both be set");
        return false;
    }
    true
}

fn connect() -> Option<Walsy> {
    if !env_ready() {
        return None;
    }
    let config = HttpClientConfig {
        timeout: Some(TIMEOUT),
        ..HttpClientConfig::default()
    };
    match Walsy::from_env(config) {
        Ok(client) => Some(client),
        Err(error) => {
            eprintln!("skipping live test: cannot build client: {error}");
            None
        }
    }
}

fn prefixed(name: &str) -> String {
    format!("walsy-live-{}-{name}", std::process::id())
}

/// Best-effort cleanup; a failing delete must not mask the test result.
async fn cleanup(client: &Walsy, keys: &[String]) {
    if keys.is_empty() {
        return;
    }
    let result = client.unlink(keys.iter().cloned().map(Value::from)).await;
    eprintln!("cleanup unlink {:?} -> {:?}", keys, result);
}

#[tokio::test]
#[ignore]
async fn live_ping_and_set_get() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("string");

    let written = client
        .set(key.as_str(), "hello-live", Default::default())
        .await;
    let read = client.get(key.as_str()).await;
    let deleted = client.del([key.as_str()]).await;

    eprintln!("SET {key} -> {written:?}");
    eprintln!("GET {key} -> {read:?}");
    eprintln!("DEL {key} -> {deleted:?}");
    cleanup(&client, &[key]).await;

    assert_eq!(written.expect("SET failed"), json!("OK"));
    assert_eq!(read.expect("GET failed"), json!("hello-live"));
    assert_eq!(deleted.expect("DEL failed"), json!(1));
}

#[tokio::test]
#[ignore]
async fn live_hash_and_expiry() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("hash");

    let written = client
        .hset(key.as_str(), [("field", "value"), ("other", "second")])
        .await;
    let fields = client.hgetall(key.as_str()).await;
    let expired = client.expire(key.as_str(), 60, None).await;
    let ttl = client.ttl(key.as_str()).await;
    cleanup(&client, std::slice::from_ref(&key)).await;

    eprintln!("HSET {key} -> {written:?}");
    eprintln!("HGETALL {key} -> {fields:?}");
    eprintln!("EXPIRE {key} -> {expired:?}");
    eprintln!("TTL {key} -> {ttl:?}");

    assert_eq!(written.expect("HSET failed"), json!(2));
    let fields = fields.expect("HGETALL failed");
    assert_eq!(
        fields,
        json!({ "field": "value", "other": "second" }),
        "expected a flat object, got {fields}"
    );
    assert_eq!(expired.expect("EXPIRE failed"), json!(1));
    let ttl = ttl
        .expect("TTL failed")
        .as_i64()
        .expect("TTL is an integer");
    assert!(ttl > 0 && ttl <= 60, "TTL must be positive, got {ttl}");
}

#[tokio::test]
#[ignore]
async fn live_list_and_set() {
    let Some(client) = connect() else {
        return;
    };
    let list = prefixed("list");
    let members = prefixed("members");

    let pushed = client.rpush(list.as_str(), ["first", "second"]).await;
    let range = client.lrange(list.as_str(), 0, -1).await;
    let added = client.sadd(members.as_str(), ["alpha", "beta"]).await;
    let card = client.scard(members.as_str()).await;
    cleanup(&client, &[list.clone(), members.clone()]).await;

    eprintln!("RPUSH {list} -> {pushed:?}");
    eprintln!("LRANGE {list} -> {range:?}");
    eprintln!("SADD {members} -> {added:?}");
    eprintln!("SCARD {members} -> {card:?}");

    assert_eq!(pushed.expect("RPUSH failed"), json!(2));
    assert_eq!(range.expect("LRANGE failed"), json!(["first", "second"]));
    assert_eq!(added.expect("SADD failed"), json!(2));
    assert_eq!(card.expect("SCARD failed"), json!(2));
}

#[tokio::test]
#[ignore]
async fn live_zset_scores() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("zset");

    let added = client
        .zadd(
            key.as_str(),
            [(1, "one"), (2, "two")],
            ZAddOptions::default(),
        )
        .await;
    let range = client
        .zrange(
            key.as_str(),
            0,
            -1,
            ZRangeOptions {
                with_scores: true,
                ..ZRangeOptions::default()
            },
        )
        .await;
    cleanup(&client, std::slice::from_ref(&key)).await;

    eprintln!("ZADD {key} -> {added:?}");
    eprintln!("ZRANGE {key} WITHSCORES -> {range:?}");

    assert_eq!(added.expect("ZADD failed"), json!(2));
    let range = range.expect("ZRANGE failed");
    let items = range.as_array().expect("ZRANGE returns an array");
    assert_eq!(
        items.len(),
        4,
        "expected two member/score pairs, got {items:?}"
    );
    let scores = items.iter().filter(|item| item.is_number()).count();
    assert_eq!(scores, 2, "scores must come back numbers, got {items:?}");
}

#[tokio::test]
#[ignore]
async fn live_pipeline_round_trip() {
    let Some(client) = connect() else {
        return;
    };
    let first = prefixed("pipe-a");
    let second = prefixed("pipe-b");

    let mut pipeline = client.pipeline();
    pipeline
        .set(first.as_str(), "one", Default::default())
        .set(second.as_str(), "two", Default::default())
        .get(first.as_str());
    let results = pipeline.exec().await;
    cleanup(&client, &[first.clone(), second.clone()]).await;

    eprintln!("PIPELINE results -> {results:?}");

    let results = results.expect("pipeline failed");
    assert_eq!(results.len(), 3, "one result per command, got {results:?}");
    assert_eq!(results[0], json!("OK"));
    assert_eq!(results[1], json!("OK"));
    assert_eq!(results[2], json!("one"));
}

#[tokio::test]
#[ignore]
async fn live_auto_pipeline() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("auto");

    let written = client
        .set(key.as_str(), "batched", Default::default())
        .await;
    let read = client.get(key.as_str()).await;
    cleanup(&client, std::slice::from_ref(&key)).await;

    eprintln!("SET {key} -> {written:?}");
    eprintln!("GET {key} -> {read:?}");

    assert_eq!(written.expect("SET failed"), json!("OK"));
    assert_eq!(read.expect("GET failed"), json!("batched"));
}

#[tokio::test]
#[ignore]
async fn live_json_namespace() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("json");

    let written = client
        .json()
        .set(key.as_str(), "$", json!({ "a": 1 }), None)
        .await;
    if let Err(error) = &written {
        if error.text().to_lowercase().contains("unknown command") {
            eprintln!("skipping JSON test: endpoint does not expose JSON.SET");
            cleanup(&client, std::slice::from_ref(&key)).await;
            return;
        }
    }
    let read = client
        .json()
        .get(key.as_str(), JsonGetOptions::default(), vec!["$"])
        .await;
    cleanup(&client, std::slice::from_ref(&key)).await;

    eprintln!("JSON.SET {key} -> {written:?}");
    eprintln!("JSON.GET {key} -> {read:?}");

    assert_eq!(written.expect("JSON.SET failed"), json!("OK"));
    let read = format!("{:?}", read.expect("JSON.GET failed"));
    assert!(
        read.contains("a"),
        "expected the stored object back, got {read}"
    );
}

#[tokio::test]
#[ignore]
async fn live_latency() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("latency");

    let written = client.set(key.as_str(), "timed", Default::default()).await;
    let started = Instant::now();
    let read = client.get(key.as_str()).await;
    let elapsed = started.elapsed();
    cleanup(&client, std::slice::from_ref(&key)).await;

    eprintln!("SET {key} -> {written:?}");
    eprintln!("GET {key} took {:.2} ms", elapsed.as_secs_f64() * 1000.0);
    eprintln!("GET {key} -> {read:?}");

    assert_eq!(written.expect("SET failed"), json!("OK"));
    assert_eq!(read.expect("GET failed"), json!("timed"));
    assert!(elapsed < TIMEOUT, "GET took {elapsed:?}, over {TIMEOUT:?}");
}

#[tokio::test]
#[ignore]
async fn live_sync_token() {
    let Some(client) = connect() else {
        return;
    };
    let key = prefixed("token");

    let written = client
        .set(key.as_str(), "tokenized", Default::default())
        .await;
    let token = client.read_your_writes_sync_token();
    let read = client.get(key.as_str()).await;
    cleanup(&client, std::slice::from_ref(&key)).await;

    eprintln!("SET {key} -> {written:?}");
    eprintln!("sync token present: {}", token.is_some());
    eprintln!("GET {key} -> {read:?}");

    assert_eq!(written.expect("SET failed"), json!("OK"));
    assert_eq!(read.expect("GET failed"), json!("tokenized"));
}
