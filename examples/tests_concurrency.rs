#![allow(dead_code)]

// Standalone example builds (autoexamples) only need a no-op main; the test
// suite below is compiled when cache_server includes this file.
#[cfg(not(test))]
fn main() {}

#[cfg(test)]
mod suite {
    use crate::harness::*;
    use crate::*;
    use serde_json::json;
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::task::JoinHandle;

    // One exchange per connection, mirroring the harness helper but usable inside
    // spawned tasks where only the fixture address can be moved.
    async fn exchange(addr: SocketAddr, raw: String) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        let _ = stream.read_to_end(&mut out).await;
        String::from_utf8_lossy(&out).into_owned()
    }

    fn spawn_all(addr: SocketAddr, raws: Vec<String>) -> Vec<JoinHandle<String>> {
        raws.into_iter()
            .map(|raw| tokio::spawn(exchange(addr, raw)))
            .collect()
    }

    // Bounded fan-in: a server-side deadlock fails the test instead of hanging it.
    async fn settle_all(handles: Vec<JoinHandle<String>>) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(10), async {
            let mut out = Vec::with_capacity(handles.len());
            for handle in handles {
                out.push(handle.await.expect("request task panicked"));
            }
            out
        })
        .await
        .expect("fan-out timed out (possible deadlock)")
    }

    fn put_raw(path: &str, value: &str) -> String {
        request("PUT", path, &[], &json!({ "value": value }).to_string())
    }

    fn metric_field(metrics: &Value, name: &str) -> Value {
        metrics
            .get(name)
            .unwrap_or_else(|| panic!("metrics lost field {name}: {metrics}"))
            .clone()
    }

    #[tokio::test]
    async fn parallel_writes_then_reads_stay_isolated() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let writes = (0..8)
            .map(|index| put_raw(&format!("/k/iso{index}"), &format!("v{index}")))
            .collect();
        let responses = settle_all(spawn_all(addr, writes)).await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 201, "write {index} failed: {raw}");
            assert_eq!(json_body(raw), json!({ "ok": true }), "write {index} body");
        }

        let reads = (0..8)
            .map(|index| request("GET", &format!("/k/iso{index}"), &[], ""))
            .collect();
        let responses = settle_all(spawn_all(addr, reads)).await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 200, "read {index} failed: {raw}");
            assert_eq!(
                json_body(raw),
                json!(format!("v{index}")),
                "read {index} got another key's value"
            );
        }
    }

    #[tokio::test]
    async fn concurrent_reads_of_one_key_agree_on_etag_and_body() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let put = fixture
            .put("/k/shared", &json!({ "value": "same" }).to_string())
            .await;
        assert_eq!(status(&put), 201, "seed write failed: {put}");
        let written = header(&put, "ETag").expect("write has no ETag").to_owned();

        let reads = (0..8)
            .map(|_| request("GET", "/k/shared", &[], ""))
            .collect();
        let responses = settle_all(spawn_all(addr, reads)).await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 200, "read {index} failed: {raw}");
            assert_eq!(json_body(raw), json!("same"), "read {index} body drifted");
            assert_eq!(
                header(raw, "ETag"),
                Some(written.as_str()),
                "read {index} ETag differs from the write ETag"
            );
        }
    }

    #[tokio::test]
    async fn racing_writes_on_one_key_end_atomically() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        for round in 0..3 {
            let responses = settle_all(spawn_all(
                addr,
                (0..20)
                    .map(|index| put_raw("/k/race", &format!("r{round}v{index}")))
                    .collect(),
            ))
            .await;
            let mut written = Vec::new();
            for (index, raw) in responses.iter().enumerate() {
                assert!(
                    matches!(status(raw), 200 | 201),
                    "round {round} write {index}: {raw}"
                );
                assert_eq!(
                    json_body(raw),
                    json!({ "ok": true }),
                    "round {round} write {index} body"
                );
                written.push((
                    json!(format!("r{round}v{index}")),
                    header(raw, "ETag").expect("write has no ETag").to_owned(),
                ));
            }

            let first = fixture.get("/k/race").await;
            let second = fixture.get("/k/race").await;
            assert_eq!(status(&first), 200, "round {round} read failed: {first}");
            assert_eq!(
                status(&second),
                200,
                "round {round} reread failed: {second}"
            );
            assert_eq!(
                header(&first, "ETag"),
                header(&second, "ETag"),
                "round {round} ETag changed between reads"
            );
            let final_body = json_body(&first);
            let final_etag = header(&first, "ETag").expect("read has no ETag");
            let source = written
                .iter()
                .find(|(value, etag)| *value == final_body && etag == final_etag);
            assert!(
                source.is_some(),
                "round {round}: body {final_body} with ETag {final_etag} matches no write; writes {written:?}"
            );
        }
    }

    #[tokio::test]
    async fn short_ttl_writes_expire_without_server_error() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let writes = (0..20)
            .map(|index| {
                request(
                    "PUT",
                    &format!("/k/ttl{index}"),
                    &[],
                    &json!({ "value": format!("t{index}"), "ttl_ms": 4 }).to_string(),
                )
            })
            .collect();
        let responses = settle_all(spawn_all(addr, writes)).await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 201, "write {index} failed: {raw}");
            assert_eq!(json_body(raw), json!({ "ok": true }), "write {index} body");
        }

        tokio::time::sleep(Duration::from_millis(20)).await;
        let reads = (0..20)
            .map(|index| request("GET", &format!("/k/ttl{index}"), &[], ""))
            .collect();
        let responses = settle_all(spawn_all(addr, reads)).await;
        for (index, raw) in responses.iter().enumerate() {
            let code = status(raw);
            assert!(
                matches!(code, 200 | 404),
                "read {index} answered {code}, expected 200 or 404: {raw}"
            );
            if code == 200 {
                assert_eq!(
                    json_body(raw),
                    json!(format!("t{index}")),
                    "read {index} returned another value"
                );
            }
        }
    }

    #[tokio::test]
    async fn fifty_parallel_writes_then_fifty_reads() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let writes = (0..50)
            .map(|index| put_raw(&format!("/k/bulk{index}"), &format!("b{index}")))
            .collect();
        let responses = settle_all(spawn_all(addr, writes)).await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 201, "write {index} failed: {raw}");
            assert_eq!(json_body(raw), json!({ "ok": true }), "write {index} body");
        }

        let reads = (0..50)
            .map(|index| request("GET", &format!("/k/bulk{index}"), &[], ""))
            .collect();
        let responses = settle_all(spawn_all(addr, reads)).await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 200, "read {index} failed: {raw}");
            assert_eq!(
                json_body(raw),
                json!(format!("b{index}")),
                "read {index} got another key's value"
            );
        }
    }

    #[tokio::test]
    async fn mixed_reads_and_writes_never_reach_server_error() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let mut raws = Vec::new();
        for index in 0..25 {
            raws.push(put_raw(&format!("/k/swarm{index}"), &format!("s{index}")));
            raws.push(request("GET", &format!("/k/swarm{index}"), &[], ""));
        }
        let responses = settle_all(spawn_all(addr, raws)).await;
        for (index, raw) in responses.iter().enumerate() {
            let code = status(raw);
            assert!(
                (200..500).contains(&code),
                "response {index} answered {code}: {raw}"
            );
            if index % 2 == 0 {
                assert!(matches!(code, 200 | 201), "write at {index} failed: {raw}");
                assert_eq!(
                    json_body(raw),
                    json!({ "ok": true }),
                    "write at {index} body"
                );
            } else if code == 200 {
                let key = index / 2;
                assert_eq!(
                    json_body(raw),
                    json!(format!("s{key}")),
                    "read at {index} returned another value"
                );
            }
        }
    }

    #[tokio::test]
    async fn command_face_and_rest_face_share_one_store() {
        let fixture = Fixture::plain().await;
        let set = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                &json!(["SET", "cmd-key", "from-command"]).to_string(),
            ))
            .await;
        assert_eq!(status(&set), 200, "command write failed: {set}");
        assert_eq!(json_body(&set), json!({ "result": "OK" }));
        let read = fixture.get("/k/cmd-key").await;
        assert_eq!(
            status(&read),
            200,
            "REST read of command key failed: {read}"
        );
        assert_eq!(json_body(&read), json!("from-command"));
        assert!(header(&read, "ETag").is_some(), "REST read lost the ETag");

        let put = fixture
            .put("/k/rest-key", &json!({ "value": "from-rest" }).to_string())
            .await;
        assert_eq!(status(&put), 201, "REST write failed: {put}");
        assert_eq!(json_body(&put), json!({ "ok": true }));
        let batch = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                &json!([["GET", "rest-key"], ["GET", "cmd-key"]]).to_string(),
            ))
            .await;
        assert_eq!(status(&batch), 200, "command batch failed: {batch}");
        assert_eq!(
            json_body(&batch),
            json!({ "result": [{ "result": "from-rest" }, { "result": "from-command" }] })
        );

        // Both faces under load answer without a server error.
        let addr = fixture.addr;
        let trio = settle_all(spawn_all(
            addr,
            vec![
                request(
                    "POST",
                    "/",
                    &[],
                    &json!(["SET", "race-cmd", "a"]).to_string(),
                ),
                put_raw("/k/race-rest", "b"),
                request("GET", "/k/race-cmd", &[], ""),
            ],
        ))
        .await;
        for (index, raw) in trio.iter().enumerate() {
            let code = status(raw);
            assert!(
                (200..500).contains(&code),
                "mixed call {index}: {code} {raw}"
            );
            assert!(
                matches!(code, 200 | 201),
                "mixed write {index} failed: {raw}"
            );
        }
    }

    #[tokio::test]
    async fn concurrent_deletes_leave_one_winner_and_a_miss() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let put = fixture
            .put("/k/gone", &json!({ "value": "bye" }).to_string())
            .await;
        assert_eq!(status(&put), 201, "seed write failed: {put}");

        let responses = settle_all(spawn_all(
            addr,
            (0..8)
                .map(|_| request("DELETE", "/k/gone", &[], ""))
                .collect(),
        ))
        .await;
        let mut winners = 0;
        for (index, raw) in responses.iter().enumerate() {
            match status(raw) {
                204 => winners += 1,
                404 => {}
                code => panic!("delete {index} answered {code}, expected 204 or 404: {raw}"),
            }
        }
        assert_eq!(winners, 1, "expected exactly one delete to remove the key");

        let read = fixture.get("/k/gone").await;
        assert_eq!(
            status(&read),
            404,
            "key survived a successful delete: {read}"
        );
    }

    #[tokio::test]
    async fn rate_limiter_is_lock_safe_for_parallel_requests() {
        let fixture = Fixture::start(Config {
            rate_limit: 100,
            ..Config::tests()
        })
        .await;
        let addr = fixture.addr;
        let responses = settle_all(spawn_all(
            addr,
            (0..20)
                .map(|_| request("GET", "/metrics", &[], ""))
                .collect(),
        ))
        .await;
        for (index, raw) in responses.iter().enumerate() {
            let code = status(raw);
            assert!(
                (200..500).contains(&code),
                "request {index} answered {code}: {raw}"
            );
        }
    }

    #[tokio::test]
    async fn metrics_stay_valid_after_a_parallel_mix() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let mut raws = Vec::new();
        for index in 0..10 {
            raws.push(put_raw(&format!("/k/mix{index}"), &format!("m{index}")));
            raws.push(request("GET", &format!("/k/mix{index}"), &[], ""));
        }
        for index in 0..5 {
            raws.push(request("DELETE", &format!("/k/mix{index}"), &[], ""));
        }
        for _ in 0..8 {
            raws.push(request("GET", "/metrics", &[], ""));
        }
        let responses = settle_all(spawn_all(addr, raws)).await;
        for (index, raw) in responses.iter().enumerate() {
            let code = status(raw);
            assert!(
                (200..500).contains(&code),
                "mix call {index} answered {code}: {raw}"
            );
        }

        let snapshot = fixture.get("/metrics").await;
        assert_eq!(status(&snapshot), 200, "metrics read failed: {snapshot}");
        let metrics = json_body(&snapshot);
        let object = metrics
            .as_object()
            .unwrap_or_else(|| panic!("metrics is not a JSON object: {metrics}"));
        assert_eq!(object.len(), 8, "metrics field count changed: {metrics}");
        for field in [
            "hits",
            "misses",
            "stale",
            "not_modified",
            "evictions",
            "rate_limited",
            "entries",
            "hit_ratio",
        ] {
            metric_field(&metrics, field);
        }
        for field in [
            "hits",
            "misses",
            "stale",
            "not_modified",
            "evictions",
            "rate_limited",
        ] {
            assert!(
                metric_field(&metrics, field).is_u64(),
                "metric {field} is not a non-negative integer: {metrics}"
            );
        }
        let entries = metric_field(&metrics, "entries")
            .as_u64()
            .unwrap_or_else(|| panic!("entries is not an integer: {metrics}"));
        assert!(
            entries <= 10,
            "entries {entries} exceed the 10 keys written"
        );
        let ratio = metric_field(&metrics, "hit_ratio")
            .as_f64()
            .unwrap_or_else(|| panic!("hit_ratio is not a number: {metrics}"));
        assert!(
            (0.0..=1.0).contains(&ratio),
            "hit_ratio {ratio} out of range"
        );
    }

    #[tokio::test]
    async fn parallel_reads_of_missing_keys_are_clean_misses() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let responses = settle_all(spawn_all(
            addr,
            (0..8)
                .map(|index| request("GET", &format!("/k/missing{index}"), &[], ""))
                .collect(),
        ))
        .await;
        for (index, raw) in responses.iter().enumerate() {
            assert_eq!(status(raw), 404, "read {index} failed: {raw}");
            assert_eq!(json_body(raw), json!({ "error": "not found" }));
            assert!(
                header(raw, "ETag").is_none(),
                "miss {index} carried an ETag"
            );
        }
    }

    #[tokio::test]
    async fn two_requests_on_one_connection_stay_isolated() {
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let write = request(
            "PUT",
            "/k/pipe",
            &[],
            &json!({ "value": "piped" }).to_string(),
        )
        .replace("Connection: close", "Connection: keep-alive");
        let read = request("GET", "/k/pipe", &[], "");
        let raw = exchange(addr, format!("{write}{read}")).await;
        let second = raw
            .match_indices("HTTP/1.1")
            .nth(1)
            .map(|(at, _)| at)
            .unwrap_or_else(|| panic!("second response missing: {raw}"));
        let (first_response, second_response) = raw.split_at(second);
        assert_eq!(
            status(first_response),
            201,
            "first response: {first_response}"
        );
        assert_eq!(json_body(first_response), json!({ "ok": true }));
        assert_eq!(
            status(second_response),
            200,
            "second response: {second_response}"
        );
        assert_eq!(json_body(second_response), json!("piped"));
        assert_eq!(
            header(first_response, "ETag"),
            header(second_response, "ETag"),
            "write and read on one connection disagree on the ETag"
        );
    }

    #[tokio::test]
    async fn malformed_commands_never_poison_the_shared_store() {
        // One truncated command used to panic inside the locked store, poisoning the
        // mutex; every later request then answered zero bytes. Fan them out to prove
        // the failure cannot take the whole server down, in parallel or serial.
        let fixture = Fixture::plain().await;
        let addr = fixture.addr;
        let raws = [
            r#"["LPUSH"]"#,
            r#"["HSET"]"#,
            r#"["ZADD"]"#,
            r#"["SADD"]"#,
            r#"["SETEX"]"#,
            r#"["INCRBY"]"#,
            r#"["SET","k","v","EX","soon"]"#,
            r#"["MSET"]"#,
        ]
        .iter()
        .map(|command| request("POST", "/", &[], command))
        .collect();
        for raw in settle_all(spawn_all(addr, raws)).await {
            assert_eq!(status(&raw), 200, "malformed command: {raw}");
        }

        let seeded = put_raw("/k/still-alive", "v");
        let responses = settle_all(spawn_all(addr, vec![seeded])).await;
        assert_eq!(status(&responses[0]), 201, "{}", responses[0]);
        let health = request("GET", "/health", &[], "");
        let writes = put_raw("/k/other", "w");
        let reads = request("GET", "/k/still-alive", &[], "");
        let responses = settle_all(spawn_all(addr, vec![health, writes, reads])).await;
        assert_eq!(status(&responses[0]), 200, "{}", responses[0]);
        assert_eq!(json_body(&responses[0])["status"], json!("ok"));
        assert_eq!(status(&responses[1]), 201, "{}", responses[1]);
        assert_eq!(status(&responses[2]), 200, "{}", responses[2]);
        assert_eq!(json_body(&responses[2]), json!("v"));
    }
}
