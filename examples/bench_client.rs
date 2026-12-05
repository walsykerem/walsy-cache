// Correctness checks and speed measurement for the walsy protocol.
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use futures_util::future::join_all;
use serde_json::{json, Value};
use walsy_cache::{HttpClient, HttpClientConfig, Walsy, WalsyError, WalsyOptions};

fn addr() -> &'static str {
    static ADDR: OnceLock<String> = OnceLock::new();
    ADDR.get_or_init(|| {
        std::env::var("WALSY_ADDR")
            .map(|addr| format!("http://{addr}"))
            .unwrap_or_else(|_| "http://127.0.0.1:8123".to_owned())
    })
}

const SEQ: usize = 1000;
const WORKERS: usize = 32;
const PER_WORKER: usize = 100;
const SEQ_OPS: usize = SEQ * 5;
const CONC_OPS: usize = WORKERS * PER_WORKER;
const BATCH_COMMANDS: usize = 100;
const BATCH_REQUESTS: usize = 100;

#[derive(Default)]
struct Tally {
    passed: u32,
    failed: u32,
}

impl Tally {
    fn record<E: std::fmt::Debug>(&mut self, actual: Result<Value, E>, expected: Value) {
        match actual {
            Ok(value) if value == expected => self.passed += 1,
            Ok(value) => {
                self.failed += 1;
                eprintln!("check mismatch: expected {expected}, got {value}");
            }
            Err(error) => {
                self.failed += 1;
                eprintln!("check error: {error:?}");
            }
        }
    }
}

async fn correctness(client: &Walsy) -> Tally {
    let _ = client.del(["a", "b", "c", "d", "q", "z", "s", "hk"]).await;
    let mut tally = Tally::default();
    tally.record(client.ping(None).await, json!("PONG"));
    tally.record(client.set("a", 1, Default::default()).await, json!("OK"));
    tally.record(client.get("a").await, json!(1));
    tally.record(client.incr("a").await, json!(2));
    tally.record(client.mset([("b", 2), ("c", 3)]).await, json!("OK"));
    tally.record(client.mget(["b", "c"]).await, json!([2, 3]));
    tally.record(client.del(["b"]).await, json!(1));
    tally.record(client.exists(["b", "c"]).await, json!(1));
    tally.record(client.get("missing").await, Value::Null);
    tally.record(client.setnx("d", 4).await, json!(1));
    tally.record(client.setnx("d", 5).await, json!(0));
    tally.record(client.lpush("q", ["a", "b", "c"]).await, json!(3));
    tally.record(client.llen("q").await, json!(3));
    tally.record(client.lrange("q", 0, -1).await, json!(["c", "b", "a"]));
    tally.record(
        client
            .zadd("z", [(1, "a"), (2, "b")], Default::default())
            .await,
        json!(2),
    );
    tally.record(
        client.zrange("z", 0, -1, Default::default()).await,
        json!(["a", "b"]),
    );
    tally.record(client.sadd("s", ["x", "y"]).await, json!(2));
    tally.record(client.scard("s").await, json!(2));
    tally.record(client.hset("hk", [("f", 7)]).await, json!(1));
    tally.record(client.hget("hk", "f").await, json!(7));
    tally
}

fn microseconds(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1_000_000.0
}

fn percentile(sorted: &[f64], fraction: f64) -> f64 {
    sorted[(sorted.len() as f64 * fraction) as usize]
}

fn stats(durations: &mut [f64], ops: usize, elapsed: f64) -> Value {
    durations.sort_by(|left, right| left.partial_cmp(right).unwrap());
    let mean = durations.iter().sum::<f64>() / durations.len() as f64;
    json!({
        "ops_per_s": ops as f64 / elapsed,
        "mean_us_per_op": mean,
        "p50_us_per_op": percentile(durations, 0.5),
        "p99_us_per_op": percentile(durations, 0.99),
    })
}

fn attach(mut seq: Value, conc_ops_per_s: f64) -> Value {
    seq.as_object_mut()
        .unwrap()
        .insert("conc_ops_per_s".into(), json!(conc_ops_per_s));
    seq
}

async fn prefill(client: &Walsy) -> Result<(), Box<dyn std::error::Error>> {
    for index in 0..CONC_OPS {
        client
            .set(format!("bench:{index}"), json!(index), Default::default())
            .await?;
        client
            .hset(format!("h:{index}"), [("f", json!(index))])
            .await?;
    }
    Ok(())
}

async fn client_sequential(client: &Walsy) -> Result<Value, Box<dyn std::error::Error>> {
    let mut durations = Vec::with_capacity(SEQ_OPS);
    let start = Instant::now();
    for index in 0..SEQ {
        let tick = Instant::now();
        client
            .set(format!("bench:{index}"), json!(index), Default::default())
            .await?;
        durations.push(microseconds(tick));

        let tick = Instant::now();
        let read = client.get(format!("bench:{index}")).await?;
        durations.push(microseconds(tick));
        assert_eq!(read, json!(index));

        let tick = Instant::now();
        client.incr("counter").await?;
        durations.push(microseconds(tick));

        let tick = Instant::now();
        client
            .hset(format!("h:{index}"), [("f", json!(index))])
            .await?;
        durations.push(microseconds(tick));

        let tick = Instant::now();
        let read = client.hget(format!("h:{index}"), "f").await?;
        durations.push(microseconds(tick));
        assert_eq!(read, json!(index));
    }
    Ok(stats(
        &mut durations,
        SEQ_OPS,
        start.elapsed().as_secs_f64(),
    ))
}

async fn batch_sequential(client: &Walsy) -> Result<Value, Box<dyn std::error::Error>> {
    let mut durations = Vec::with_capacity(BATCH_REQUESTS);
    let start = Instant::now();
    for _ in 0..BATCH_REQUESTS {
        let tick = Instant::now();
        let calls: Vec<_> = (0..BATCH_COMMANDS)
            .map(|step| batch_call(client, step))
            .collect();
        let results = join_all(calls).await;
        durations.push(microseconds(tick));
        for (step, result) in results.into_iter().enumerate() {
            let value = result?;
            if step % 5 == 1 || step % 5 == 4 {
                assert_eq!(value, json!(step / 5), "batch step {step}");
            }
        }
    }
    Ok(stats(
        &mut durations,
        BATCH_REQUESTS * BATCH_COMMANDS,
        start.elapsed().as_secs_f64(),
    ))
}

fn batch_call(
    client: &Walsy,
    step: usize,
) -> Pin<Box<dyn Future<Output = Result<Value, WalsyError>> + '_>> {
    let index = step / 5;
    match step % 5 {
        0 => Box::pin(client.set(format!("bench:{index}"), json!(index), Default::default())),
        1 => Box::pin(client.get(format!("bench:{index}"))),
        2 => Box::pin(client.incr("counter")),
        3 => Box::pin(client.hset(format!("h:{index}"), [("f", json!(index))])),
        _ => Box::pin(client.hget(format!("h:{index}"), "f")),
    }
}

async fn concurrent(client: Walsy) -> Result<f64, Box<dyn std::error::Error>> {
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(WORKERS);
    for worker in 0..WORKERS {
        let client = client.clone();
        tasks.push(tokio::spawn(async move {
            for step in 0..PER_WORKER {
                let index = worker * PER_WORKER + step;
                match step % 5 {
                    0 => {
                        client
                            .set(format!("bench:{index}"), json!(index), Default::default())
                            .await
                            .unwrap();
                    }
                    1 => {
                        client.get(format!("bench:{index}")).await.unwrap();
                    }
                    2 => {
                        client.incr("counter").await.unwrap();
                    }
                    3 => {
                        client
                            .hset(format!("h:{index}"), [("f", json!(index))])
                            .await
                            .unwrap();
                    }
                    _ => {
                        client.hget(format!("h:{index}"), "f").await.unwrap();
                    }
                }
            }
        }));
    }
    for task in tasks {
        task.await?;
    }
    Ok(CONC_OPS as f64 / start.elapsed().as_secs_f64())
}

async fn raw_call(
    http: &reqwest::Client,
    body: Value,
) -> Result<Value, Box<dyn std::error::Error>> {
    let reply: Value = http.post(addr()).json(&body).send().await?.json().await?;
    Ok(reply["result"].clone())
}

async fn native_sequential(http: &reqwest::Client) -> Result<Value, Box<dyn std::error::Error>> {
    let mut durations = Vec::with_capacity(SEQ_OPS);
    let start = Instant::now();
    for index in 0..SEQ {
        let tick = Instant::now();
        raw_call(http, json!(["SET", format!("bench:{index}"), index])).await?;
        durations.push(microseconds(tick));

        let tick = Instant::now();
        let read = raw_call(http, json!(["GET", format!("bench:{index}")])).await?;
        durations.push(microseconds(tick));
        assert_eq!(read, json!(index.to_string()));

        let tick = Instant::now();
        raw_call(http, json!(["INCR", "counter"])).await?;
        durations.push(microseconds(tick));

        let tick = Instant::now();
        raw_call(http, json!(["HSET", format!("h:{index}"), "f", index])).await?;
        durations.push(microseconds(tick));

        let tick = Instant::now();
        let read = raw_call(http, json!(["HGET", format!("h:{index}"), "f"])).await?;
        durations.push(microseconds(tick));
        assert_eq!(read, json!(index));
    }
    Ok(stats(
        &mut durations,
        SEQ_OPS,
        start.elapsed().as_secs_f64(),
    ))
}

async fn native_concurrent(http: reqwest::Client) -> Result<f64, Box<dyn std::error::Error>> {
    let start = Instant::now();
    let mut tasks = Vec::with_capacity(WORKERS);
    for worker in 0..WORKERS {
        let http = http.clone();
        tasks.push(tokio::spawn(async move {
            for step in 0..PER_WORKER {
                let index = worker * PER_WORKER + step;
                let body = match step % 5 {
                    0 => json!(["SET", format!("bench:{index}"), index]),
                    1 => json!(["GET", format!("bench:{index}")]),
                    2 => json!(["INCR", "counter"]),
                    3 => json!(["HSET", format!("h:{index}"), "f", index]),
                    _ => json!(["HGET", format!("h:{index}"), "f"]),
                };
                raw_call(&http, body).await.unwrap();
            }
        }));
    }
    for task in tasks {
        task.await?;
    }
    Ok(CONC_OPS as f64 / start.elapsed().as_secs_f64())
}

fn http_client() -> Result<HttpClient, walsy_cache::WalsyError> {
    HttpClient::new(HttpClientConfig {
        base_url: addr().into(),
        headers: vec![("authorization".into(), "Bearer bench".into())],
        ..Default::default()
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Walsy::new(
        Arc::new(http_client()?),
        WalsyOptions {
            enable_auto_pipelining: false,
            ..Default::default()
        },
    );
    let batched = Walsy::new(Arc::new(http_client()?), WalsyOptions::default());
    let raw = reqwest::Client::builder()
        .pool_max_idle_per_host(64)
        .build()?;

    let checks = correctness(&client).await;
    prefill(&client).await?;

    let native = attach(
        native_sequential(&raw).await?,
        native_concurrent(raw.clone()).await?,
    );
    let client_stats = attach(
        client_sequential(&client).await?,
        concurrent(client.clone()).await?,
    );
    let batch_seq = batch_sequential(&batched).await?;
    let batch_conc = concurrent(batched).await?;

    let result = json!({
        "language": "Rust",
        "checks": {"passed": checks.passed, "failed": checks.failed},
        "native": native,
        "client": client_stats,
        "client_batch": attach(batch_seq, batch_conc),
    });
    std::fs::create_dir_all("bench/results")?;
    std::fs::write("bench/results/rust.json", result.to_string())?;
    println!("{result}");
    Ok(())
}
