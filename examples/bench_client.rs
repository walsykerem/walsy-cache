// Correctness checks and speed measurement with the walsy-cache client itself.
use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};
use walsy_cache::{HttpClient, HttpClientConfig, Walsy, WalsyOptions};

const ADDR: &str = "http://127.0.0.1:8123";
const SEQ: usize = 1000;
const WORKERS: usize = 32;
const PER_WORKER: usize = 100;

fn check(actual: Value, expected: Value, label: &str) {
    assert_eq!(actual, expected, "{label}");
}

async fn correctness(client: &Walsy) -> Result<(), Box<dyn std::error::Error>> {
    check(client.ping(None).await?, json!("PONG"), "ping");
    check(
        client.set("a", 1, Default::default()).await?,
        json!("OK"),
        "set",
    );
    check(client.get("a").await?, json!(1), "get");
    check(client.incr("a").await?, json!(2), "incr");
    check(
        client.mset([("b", 2), ("c", 3)]).await?,
        json!("OK"),
        "mset",
    );
    check(client.mget(["b", "c"]).await?, json!([2, 3]), "mget");
    check(client.del(["b"]).await?, json!(1), "del");
    check(client.exists(["b", "c"]).await?, json!(1), "exists");
    check(client.get("missing").await?, Value::Null, "missing");
    Ok(())
}

fn percentile(sorted: &[f64], fraction: f64) -> f64 {
    sorted[(sorted.len() as f64 * fraction) as usize]
}

async fn sequential(client: &Walsy) -> Result<Value, Box<dyn std::error::Error>> {
    for index in 0..SEQ {
        client
            .set(format!("k{index}"), index, Default::default())
            .await?;
    }
    let mut durations = Vec::with_capacity(SEQ);
    let start = Instant::now();
    for index in 0..SEQ {
        let tick = Instant::now();
        let value = client.get(format!("k{index}")).await?;
        durations.push(tick.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(value, json!(index));
    }
    let elapsed = start.elapsed().as_secs_f64();
    durations.sort_by(|left, right| left.partial_cmp(right).unwrap());
    let mean = durations.iter().sum::<f64>() / durations.len() as f64;
    Ok(json!({
        "seq_ops_per_s": SEQ as f64 / elapsed,
        "seq_mean_ms": mean,
        "seq_p50_ms": percentile(&durations, 0.5),
        "seq_p99_ms": percentile(&durations, 0.99),
    }))
}

async fn concurrent(client: Arc<Walsy>) -> Result<Value, Box<dyn std::error::Error>> {
    let total = WORKERS * PER_WORKER;
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(WORKERS);
    for _ in 0..WORKERS {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            for index in 0..PER_WORKER {
                client.get(format!("k{index}")).await.unwrap();
            }
        }));
    }
    for task in tasks {
        task.await?;
    }
    let elapsed = start.elapsed().as_secs_f64();
    Ok(json!({ "conc_ops_per_s": total as f64 / elapsed }))
}

async fn raw_call(
    http: &reqwest::Client,
    body: Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    let reply: Value = http.post(ADDR).json(&body).send().await?.json().await?;
    Ok(reply["result"].clone())
}

/// Same wire calls with no client layer, to show what the wrapper itself costs.
async fn raw_sequential(http: &reqwest::Client) -> Result<Value, Box<dyn std::error::Error>> {
    for index in 0..SEQ {
        raw_call(http, json!(["SET", format!("k{index}"), index])).await?;
    }
    let mut durations = Vec::with_capacity(SEQ);
    let start = Instant::now();
    for index in 0..SEQ {
        let tick = Instant::now();
        assert_eq!(
            raw_call(http, json!(["GET", format!("k{index}")])).await?,
            json!(index)
        );
        durations.push(tick.elapsed().as_secs_f64() * 1000.0);
    }
    let elapsed = start.elapsed().as_secs_f64();
    durations.sort_by(|left, right| left.partial_cmp(right).unwrap());
    let mean = durations.iter().sum::<f64>() / durations.len() as f64;
    Ok(json!({
        "raw_seq_ops_per_s": SEQ as f64 / elapsed,
        "raw_seq_mean_ms": mean,
        "raw_seq_p50_ms": percentile(&durations, 0.5),
        "raw_seq_p99_ms": percentile(&durations, 0.99),
    }))
}

async fn raw_concurrent(http: reqwest::Client) -> Result<Value, Box<dyn std::error::Error>> {
    let total = WORKERS * PER_WORKER;
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(WORKERS);
    for _ in 0..WORKERS {
        let http = http.clone();
        tasks.push(tokio::spawn(async move {
            for index in 0..PER_WORKER {
                raw_call(&http, json!(["GET", format!("k{index}")]))
                    .await
                    .unwrap();
            }
        }));
    }
    for task in tasks {
        task.await?;
    }
    let elapsed = start.elapsed().as_secs_f64();
    Ok(json!({ "raw_conc_ops_per_s": total as f64 / elapsed }))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let http = Arc::new(HttpClient::new(HttpClientConfig {
        base_url: ADDR.into(),
        headers: vec![("authorization".into(), "Bearer bench".into())],
        ..Default::default()
    })?);
    // Single round trip per command, like the other three clients, for a fair comparison.
    let client = Arc::new(Walsy::new(
        http.clone(),
        WalsyOptions {
            enable_auto_pipelining: false,
            ..Default::default()
        },
    ));
    let pipelined = Arc::new(Walsy::new(http, WalsyOptions::default()));

    correctness(&client).await?;
    for index in 0..200 {
        client
            .set(format!("k{index}"), index, Default::default())
            .await?;
    }
    let mut result = json!({ "language": "Rust" });
    let map = result.as_object_mut().unwrap();
    if let Value::Object(seq) = sequential(&client).await? {
        map.extend(seq);
    }
    if let Value::Object(conc) = concurrent(client.clone()).await? {
        map.extend(conc);
    }
    if let Value::Object(conc) = concurrent(pipelined).await? {
        map.insert("pipelined_ops_per_s".into(), conc["conc_ops_per_s"].clone());
    }
    // Same transport, no client layer: the delta is the library itself.
    let raw = reqwest::Client::builder()
        .pool_max_idle_per_host(64)
        .build()?;
    if let Value::Object(seq) = raw_sequential(&raw).await? {
        map.extend(seq);
    }
    if let Value::Object(conc) = raw_concurrent(raw).await? {
        map.extend(conc);
    }
    std::fs::create_dir_all("bench/results")?;
    std::fs::write("bench/results/rust.json", result.to_string())?;
    correctness(&client).await?;
    println!("{result}");
    Ok(())
}
