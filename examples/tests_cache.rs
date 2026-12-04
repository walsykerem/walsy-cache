#![allow(dead_code)]

// Standalone example builds (autoexamples) only need a no-op main; the test
// suite below is compiled when cache_server includes this file.
#[cfg(not(test))]
fn main() {}

#[cfg(test)]
mod suite {
    use crate::harness::*;
    use crate::*;

    fn value_body(value: Value, ttl_ms: Option<u64>) -> String {
        let mut body = json!({ "value": value });
        if let Some(ms) = ttl_ms {
            body["ttl_ms"] = json!(ms);
        }
        body.to_string()
    }

    fn counter(raw: &str, name: &str) -> u64 {
        json_body(raw)[name].as_u64().unwrap_or_default()
    }

    fn ratio(raw: &str) -> f64 {
        json_body(raw)["hit_ratio"].as_f64().unwrap_or(-1.0)
    }

    // ---------------------------------------------------------------------------
    // PUT validators and TTL metadata
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn put_returns_ok_and_validators() {
        let fixture = Fixture::plain().await;
        let raw = fixture
            .put("/k/alpha", &value_body(json!({"n": 1}), Some(1500)))
            .await;
        assert_eq!(status(&raw), 201, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"ok": true}));
        assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
        assert!(
            header(&raw, "ETag").unwrap().starts_with('"'),
            "ETag must be a quoted tag, raw={raw}"
        );
        assert!(
            header(&raw, "Last-Modified").unwrap().ends_with(" GMT"),
            "Last-Modified must be GMT, raw={raw}"
        );
        assert_eq!(
            header(&raw, "Cache-Control"),
            Some("max-age=2"),
            "1500ms must round up to 2, raw={raw}"
        );
    }

    #[tokio::test]
    async fn put_without_ttl_reports_zero_max_age() {
        let fixture = Fixture::plain().await;
        let raw = fixture
            .put("/k/no-ttl", &value_body(json!("plain"), None))
            .await;
        assert_eq!(status(&raw), 201, "raw={raw}");
        assert_eq!(header(&raw, "Cache-Control"), Some("max-age=0"));
        assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
    }

    #[tokio::test]
    async fn put_max_age_rounds_up_any_partial_second() {
        let fixture = Fixture::plain().await;
        let one = fixture.put("/k/one", &value_body(json!(1), Some(1))).await;
        assert_eq!(header(&one, "Cache-Control"), Some("max-age=1"));
        let two = fixture
            .put("/k/two", &value_body(json!(2), Some(1200)))
            .await;
        assert_eq!(header(&two, "Cache-Control"), Some("max-age=2"));
        let exact = fixture
            .put("/k/exact", &value_body(json!(3), Some(4000)))
            .await;
        assert_eq!(header(&exact, "Cache-Control"), Some("max-age=4"));
    }

    #[tokio::test]
    async fn get_hit_returns_value_and_validators() {
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/obj", &value_body(json!({"hello": "world"}), Some(3000)))
            .await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let last = header(&put, "Last-Modified").unwrap().to_owned();
        let raw = fixture.get("/k/obj").await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"hello": "world"}));
        assert_eq!(header(&raw, "X-Cache"), Some("HIT"));
        assert_eq!(header(&raw, "ETag"), Some(etag.as_str()));
        assert_eq!(header(&raw, "Last-Modified"), Some(last.as_str()));
        assert_eq!(
            header(&raw, "Cache-Control"),
            Some("max-age=3"),
            "remaining lifetime must cover the 3000ms TTL, raw={raw}"
        );
    }

    #[tokio::test]
    async fn etag_stays_stable_across_reads() {
        let fixture = Fixture::plain().await;
        fixture
            .put("/k/stable", &value_body(json!([1, 2]), None))
            .await;
        let first = fixture.get("/k/stable").await;
        let second = fixture.get("/k/stable").await;
        assert_eq!(header(&first, "ETag"), header(&second, "ETag"));
        assert_eq!(header(&first, "ETag"), header(&first, "ETag"));
        assert_eq!(header(&first, "X-Cache"), Some("HIT"));
        assert_eq!(header(&second, "X-Cache"), Some("HIT"));
    }

    #[tokio::test]
    async fn identical_put_bodies_share_the_same_validator() {
        // The validator is content-seeded only; rewriting the same bytes must not
        // mint a new tag, or If-None-Match would answer 200 instead of 304.
        let fixture = Fixture::plain().await;
        let body = value_body(json!({"a": 1}), None);
        let mut tags = Vec::new();
        for _ in 0..3 {
            let raw = fixture.put("/k/same", &body).await;
            tags.push(header(&raw, "ETag").unwrap().to_owned());
        }
        assert_eq!(tags[0], tags[1], "tags={tags:?}");
        assert_eq!(tags[1], tags[2], "tags={tags:?}");
        let cached = fixture
            .send(&request(
                "GET",
                "/k/same",
                &[("If-None-Match", &tags[2])],
                "",
            ))
            .await;
        assert_eq!(status(&cached), 304, "raw={cached}");
    }

    #[test]
    fn repeated_hits_do_not_grow_recency() {
        // Recency is keyed by name, so a busy key cannot inflate the LRU bookkeeping
        // the way an append-per-hit structure would.
        let mut state = State::default();
        state.map.insert(
            "k".to_owned(),
            Entry {
                value: json!(1),
                expires: None,
            },
        );
        for _ in 0..1_000 {
            touch(&mut state, "k");
        }
        assert_eq!(state.recency.len(), 1);
    }

    // ---------------------------------------------------------------------------
    // Conditional requests
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn if_none_match_matching_returns_304() {
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/cond", &value_body(json!("cond"), Some(5000)))
            .await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let raw = fixture
            .send(&request("GET", "/k/cond", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&raw), 304, "raw={raw}");
        assert_eq!(body(&raw), "");
        assert_eq!(header(&raw, "ETag"), Some(etag.as_str()));
        assert_eq!(header(&raw, "X-Cache"), Some("HIT"));
        assert!(header(&raw, "Cache-Control").is_some());
    }

    #[tokio::test]
    async fn if_none_match_accepts_weak_and_listed_tags() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/list", &value_body(json!(true), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let weak = fixture
            .send(&request(
                "GET",
                "/k/list",
                &[("If-None-Match", &format!("W/{etag}"))],
                "",
            ))
            .await;
        assert_eq!(status(&weak), 304, "weak tag must match, raw={weak}");
        let listed = fixture
            .send(&request(
                "GET",
                "/k/list",
                &[("If-None-Match", &format!("\"other\", {etag}"))],
                "",
            ))
            .await;
        assert_eq!(status(&listed), 304, "listed tag must match, raw={listed}");
    }

    #[tokio::test]
    async fn if_none_match_nonmatching_returns_200() {
        let fixture = Fixture::plain().await;
        fixture
            .put("/k/no-match", &value_body(json!("x"), None))
            .await;
        let raw = fixture
            .send(&request(
                "GET",
                "/k/no-match",
                &[("If-None-Match", "\"ffffffffffffffff\"")],
                "",
            ))
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(header(&raw, "X-Cache"), Some("HIT"));
        assert_eq!(json_body(&raw), json!("x"));
    }

    #[tokio::test]
    async fn if_modified_since_matching_returns_304() {
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/dated", &value_body(json!("dated"), None))
            .await;
        let last = header(&put, "Last-Modified").unwrap().to_owned();
        let raw = fixture
            .send(&request(
                "GET",
                "/k/dated",
                &[("If-Modified-Since", &last)],
                "",
            ))
            .await;
        assert_eq!(
            status(&raw),
            304,
            "a revalidation with the served Last-Modified must answer 304, raw={raw}"
        );
        assert_eq!(body(&raw), "");
    }

    // ---------------------------------------------------------------------------
    // Missing keys and TTL boundaries
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn get_missing_key_returns_404_no_store() {
        let fixture = Fixture::plain().await;
        let raw = fixture.get("/k/absent").await;
        assert_eq!(status(&raw), 404, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"error": "not found"}));
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
        assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
    }

    #[tokio::test]
    async fn expired_ttl_returns_404_and_purges() {
        let fixture = Fixture::plain().await;
        fixture
            .put("/k/short", &value_body(json!("gone"), Some(60)))
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let raw = fixture.get("/k/short").await;
        assert_eq!(status(&raw), 404, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"error": "not found"}));
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
        assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
        let metrics = fixture.get("/metrics").await;
        assert_eq!(counter(&metrics, "entries"), 0);
        assert_eq!(counter(&metrics, "misses"), 1);
    }

    #[tokio::test]
    async fn zero_ttl_is_immediately_gone() {
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/zero", &value_body(json!("zero"), Some(0)))
            .await;
        assert_eq!(header(&put, "Cache-Control"), Some("max-age=0"));
        let raw = fixture.get("/k/zero").await;
        assert_eq!(status(&raw), 404, "raw={raw}");
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
    }

    #[tokio::test]
    async fn two_second_ttl_keeps_max_age_at_two() {
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/long", &value_body(json!("long"), Some(2000)))
            .await;
        assert_eq!(header(&put, "Cache-Control"), Some("max-age=2"));
        let raw = fixture.get("/k/long").await;
        assert_eq!(
            header(&raw, "Cache-Control"),
            Some("max-age=2"),
            "fresh 2000ms entry must expose the remaining whole TTL, raw={raw}"
        );
    }

    #[tokio::test]
    async fn put_replaces_existing_value() {
        let fixture = Fixture::plain().await;
        fixture
            .put("/k/replace", &value_body(json!("old"), None))
            .await;
        fixture
            .put("/k/replace", &value_body(json!("new"), None))
            .await;
        let raw = fixture.get("/k/replace").await;
        assert_eq!(json_body(&raw), json!("new"));
        assert_eq!(counter(&fixture.get("/metrics").await, "entries"), 1);
    }

    #[tokio::test]
    async fn delete_removes_entry_and_validators() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/del", &value_body(json!("bye"), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let deleted = fixture.send(&request("DELETE", "/k/del", &[], "")).await;
        assert_eq!(status(&deleted), 204, "raw={deleted}");
        let raw = fixture.get("/k/del").await;
        assert_eq!(status(&raw), 404);
        let conditional = fixture
            .send(&request("GET", "/k/del", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&conditional), 404, "raw={conditional}");
    }

    #[tokio::test]
    async fn head_returns_headers_without_body() {
        let fixture = Fixture::plain().await;
        fixture
            .put("/k/head", &value_body(json!("body"), None))
            .await;
        let raw = fixture.send(&request("HEAD", "/k/head", &[], "")).await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(header(&raw, "X-Cache"), Some("HIT"));
        assert!(header(&raw, "ETag").is_some());
        assert_eq!(body(&raw), "");
        assert_eq!(counter(&fixture.get("/metrics").await, "hits"), 1);
    }

    // ---------------------------------------------------------------------------
    // Stats counters
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn metrics_start_at_zero() {
        let fixture = Fixture::plain().await;
        let raw = fixture.get("/metrics").await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(counter(&raw, "hits"), 0);
        assert_eq!(counter(&raw, "misses"), 0);
        assert_eq!(counter(&raw, "stale"), 0);
        assert_eq!(counter(&raw, "not_modified"), 0);
        assert_eq!(counter(&raw, "evictions"), 0);
        assert_eq!(counter(&raw, "rate_limited"), 0);
        assert_eq!(counter(&raw, "entries"), 0);
        assert_eq!(ratio(&raw), 0.0);
    }

    #[tokio::test]
    async fn stats_do_not_count_put_as_hit_or_miss() {
        let fixture = Fixture::plain().await;
        fixture.put("/k/stats", &value_body(json!("v"), None)).await;
        let raw = fixture.get("/metrics").await;
        assert_eq!(counter(&raw, "hits"), 0);
        assert_eq!(counter(&raw, "misses"), 0);
        assert_eq!(counter(&raw, "entries"), 1);
    }

    #[tokio::test]
    async fn stats_track_one_miss_then_one_hit() {
        let fixture = Fixture::plain().await;
        fixture.put("/k/ratio", &value_body(json!("v"), None)).await;
        let miss = fixture.get("/k/absent-ratio").await;
        assert_eq!(status(&miss), 404);
        let hit = fixture.get("/k/ratio").await;
        assert_eq!(status(&hit), 200);
        let raw = fixture.get("/metrics").await;
        assert_eq!(counter(&raw, "hits"), 1);
        assert_eq!(counter(&raw, "misses"), 1);
        assert_eq!(ratio(&raw), 0.5);
        assert_eq!(counter(&raw, "entries"), 1);
    }

    #[tokio::test]
    async fn stats_count_304_as_hit_and_not_modified() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/nm", &value_body(json!("v"), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let raw = fixture
            .send(&request("GET", "/k/nm", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&raw), 304, "raw={raw}");
        let metrics = fixture.get("/metrics").await;
        assert_eq!(counter(&metrics, "hits"), 1);
        assert_eq!(counter(&metrics, "misses"), 0);
        assert_eq!(counter(&metrics, "not_modified"), 1);
        assert_eq!(ratio(&metrics), 1.0);
    }

    #[tokio::test]
    async fn stats_count_stale_serve_without_hit_or_miss() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_secs(5),
            ..Config::tests()
        })
        .await;
        fixture
            .put("/k/stale-stat", &value_body(json!("old"), Some(60)))
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let raw = fixture
            .send(&request(
                "GET",
                "/k/stale-stat",
                &[("Cache-Control", "max-stale=5")],
                "",
            ))
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(header(&raw, "X-Cache"), Some("STALE"));
        let metrics = fixture.get("/metrics").await;
        assert_eq!(counter(&metrics, "stale"), 1);
        assert_eq!(counter(&metrics, "hits"), 0);
        assert_eq!(counter(&metrics, "misses"), 0);
        assert_eq!(ratio(&metrics), 0.0);
        assert_eq!(counter(&metrics, "entries"), 0);
    }

    #[tokio::test]
    async fn metrics_endpoint_is_no_store() {
        let fixture = Fixture::plain().await;
        let raw = fixture.get("/metrics").await;
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
    }

    // ---------------------------------------------------------------------------
    // Stale window semantics
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn stale_without_max_stale_is_a_miss() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_secs(5),
            ..Config::tests()
        })
        .await;
        fixture
            .put("/k/stale-plain", &value_body(json!("v"), Some(60)))
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let raw = fixture.get("/k/stale-plain").await;
        assert_eq!(status(&raw), 404, "raw={raw}");
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
        assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
        assert_eq!(counter(&fixture.get("/metrics").await, "stale"), 0);
    }

    #[tokio::test]
    async fn stale_is_served_with_max_stale_inside_window() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_secs(5),
            ..Config::tests()
        })
        .await;
        fixture
            .put("/k/stale-ok", &value_body(json!({"v": 1}), Some(60)))
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let raw = fixture
            .send(&request(
                "GET",
                "/k/stale-ok",
                &[("Cache-Control", "max-stale=5")],
                "",
            ))
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"v": 1}));
        assert_eq!(header(&raw, "X-Cache"), Some("STALE"));
        assert_eq!(header(&raw, "Cache-Control"), Some("max-age=0"));
        assert_eq!(header(&raw, "Warning"), Some("110 - \"Response is Stale\""));
    }

    #[tokio::test]
    async fn stale_beyond_window_is_a_miss() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_millis(5),
            ..Config::tests()
        })
        .await;
        fixture
            .put("/k/stale-out", &value_body(json!("v"), Some(30)))
            .await;
        tokio::time::sleep(Duration::from_millis(220)).await;
        let raw = fixture
            .send(&request(
                "GET",
                "/k/stale-out",
                &[("Cache-Control", "max-stale=1000")],
                "",
            ))
            .await;
        assert_eq!(status(&raw), 404, "raw={raw}");
        assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
    }

    #[tokio::test]
    async fn stale_window_zero_never_serves_stale() {
        let fixture = Fixture::plain().await;
        fixture
            .put("/k/stale-off", &value_body(json!("v"), Some(40)))
            .await;
        tokio::time::sleep(Duration::from_millis(160)).await;
        let raw = fixture
            .send(&request(
                "GET",
                "/k/stale-off",
                &[("Cache-Control", "max-stale=5")],
                "",
            ))
            .await;
        assert_eq!(status(&raw), 404, "raw={raw}");
    }

    #[tokio::test]
    async fn stale_max_stale_too_small_is_a_miss() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_secs(5),
            ..Config::tests()
        })
        .await;
        fixture
            .put("/k/stale-small", &value_body(json!("v"), Some(30)))
            .await;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let raw = fixture
            .send(&request(
                "GET",
                "/k/stale-small",
                &[("Cache-Control", "max-stale=0")],
                "",
            ))
            .await;
        assert_eq!(status(&raw), 404, "raw={raw}");
    }

    // ---------------------------------------------------------------------------
    // Error route
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn error_route_echoes_status_and_reason() {
        let fixture = Fixture::plain().await;
        let cases = [
            (400, "Bad Request"),
            (401, "Unauthorized"),
            (403, "Forbidden"),
            (404, "Not Found"),
            (429, "Too Many Requests"),
            (500, "Internal Server Error"),
            (502, "Bad Gateway"),
            (503, "Service Unavailable"),
            (504, "Gateway Timeout"),
        ];
        for (code, reason) in cases {
            let raw = fixture.get(&format!("/error/{code}")).await;
            assert_eq!(status(&raw), code, "raw={raw}");
            assert_eq!(json_body(&raw), json!({ "error": reason }));
            assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
        }
    }

    #[tokio::test]
    async fn error_route_rejects_unknown_codes() {
        let fixture = Fixture::plain().await;
        for bad in ["200", "204", "999", "nope"] {
            let raw = fixture.get(&format!("/error/{bad}")).await;
            assert_eq!(status(&raw), 404, "bad={bad} raw={raw}");
            assert_eq!(json_body(&raw), json!({"error": "not found"}));
        }
    }

    #[tokio::test]
    async fn error_route_is_never_cached() {
        let fixture = Fixture::plain().await;
        for _ in 0..3 {
            let raw = fixture.get("/error/500").await;
            assert_eq!(status(&raw), 500, "raw={raw}");
            assert_eq!(header(&raw, "X-Cache"), Some("MISS"));
        }
        let metrics = fixture.get("/metrics").await;
        assert_eq!(counter(&metrics, "hits"), 0);
        assert_eq!(counter(&metrics, "misses"), 0);
        assert_eq!(counter(&metrics, "entries"), 0);
    }

    // ---------------------------------------------------------------------------
    // Eviction
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn max_entries_evicts_least_recently_used() {
        let fixture = Fixture::start(Config {
            max_entries: 2,
            ..Config::tests()
        })
        .await;
        fixture.put("/k/a", &value_body(json!("a"), None)).await;
        fixture.put("/k/b", &value_body(json!("b"), None)).await;
        let a = fixture.get("/k/a").await;
        assert_eq!(status(&a), 200, "a must be live before eviction, raw={a}");
        fixture.put("/k/c", &value_body(json!("c"), None)).await;
        let b = fixture.get("/k/b").await;
        assert_eq!(
            status(&b),
            404,
            "b is the least recently used entry, raw={b}"
        );
        let a = fixture.get("/k/a").await;
        assert_eq!(status(&a), 200, "a was read and must survive, raw={a}");
        let c = fixture.get("/k/c").await;
        assert_eq!(status(&c), 200, "newest entry must be live, raw={c}");
    }

    #[tokio::test]
    async fn max_entries_reports_eviction_and_entry_count() {
        let fixture = Fixture::start(Config {
            max_entries: 2,
            ..Config::tests()
        })
        .await;
        fixture.put("/k/a", &value_body(json!("a"), None)).await;
        fixture.put("/k/b", &value_body(json!("b"), None)).await;
        fixture.get("/k/a").await;
        fixture.put("/k/c", &value_body(json!("c"), None)).await;
        let metrics = fixture.get("/metrics").await;
        assert!(
            counter(&metrics, "evictions") >= 1,
            "one eviction expected, raw={metrics}"
        );
        assert_eq!(counter(&metrics, "entries"), 2);
    }

    // ---------------------------------------------------------------------------
    // Validation failures
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn put_rejects_invalid_payloads() {
        let fixture = Fixture::plain().await;
        let invalid_json = fixture.put("/k/bad", "not json").await;
        assert_eq!(status(&invalid_json), 400, "raw={invalid_json}");
        assert_eq!(json_body(&invalid_json), json!({"error": "invalid json"}));
        let missing_value = fixture
            .put("/k/bad", &json!({"ttl_ms": 5}).to_string())
            .await;
        assert_eq!(status(&missing_value), 400, "raw={missing_value}");
        assert_eq!(json_body(&missing_value), json!({"error": "missing value"}));
        let negative = fixture
            .put("/k/bad", &json!({"value": 1, "ttl_ms": -1}).to_string())
            .await;
        assert_eq!(status(&negative), 400, "raw={negative}");
        assert_eq!(json_body(&negative), json!({"error": "invalid ttl_ms"}));
        let fractional = fixture
            .put("/k/bad", &json!({"value": 1, "ttl_ms": 1.5}).to_string())
            .await;
        assert_eq!(status(&fractional), 400, "raw={fractional}");
        assert_eq!(json_body(&fractional), json!({"error": "invalid ttl_ms"}));
    }

    #[tokio::test]
    async fn if_none_match_takes_precedence_over_if_modified_since() {
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/precedence", &value_body(json!("v"), None))
            .await;
        let seen = header(&put, "Last-Modified").unwrap().to_owned();
        let raw = fixture
            .send(&request(
                "GET",
                "/k/precedence",
                &[
                    ("If-None-Match", "\"does-not-match\""),
                    ("If-Modified-Since", seen.as_str()),
                ],
                "",
            ))
            .await;
        assert_eq!(
            status(&raw),
            200,
            "a mismatching validator must win over an old date, raw={raw}"
        );
    }

    #[tokio::test]
    async fn hit_reports_age_and_zero_remaining_max_age_when_stale() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_secs(60),
            ..Config::tests()
        })
        .await;
        // A 1 ms lifetime raced the first read under a loaded test run; the lifetime
        // only needs to be long enough for one round trip and short enough to stale.
        fixture
            .put("/k/aging", &value_body(json!("v"), Some(200)))
            .await;
        let hit = fixture.get("/k/aging").await;
        assert_eq!(status(&hit), 200);
        assert!(header(&hit, "Age").is_some(), "raw={hit}");
        tokio::time::sleep(Duration::from_millis(250)).await;
        let stale = fixture
            .send(&request(
                "GET",
                "/k/aging",
                &[("Cache-Control", "max-stale=60")],
                "",
            ))
            .await;
        assert_eq!(status(&stale), 200);
        assert_eq!(header(&stale, "X-Cache"), Some("STALE"));
        assert_eq!(header(&stale, "Cache-Control"), Some("max-age=0"));
        assert!(header(&stale, "Warning").is_some_and(|value| value.starts_with("110")));
    }

    #[tokio::test]
    async fn command_writes_respect_the_entry_cap() {
        let fixture = Fixture::start(Config {
            max_entries: 2,
            ..Config::tests()
        })
        .await;
        for name in ["a", "b", "c"] {
            let raw = request("POST", "/", &[], &json!(["SET", name, "value"]).to_string());
            let response = fixture.send(&raw).await;
            assert_eq!(status(&response), 200, "raw={response}");
        }
        let health = fixture.get("/health").await;
        assert!(
            json_body(&health)["entries"].as_u64().unwrap_or(9) <= 2,
            "the command plane must honour the cap, raw={health}"
        );
    }

    // ---------------------------------------------------------------------------
    // Creation semantics and precondition details
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn creating_a_key_answers_201_with_location() {
        // RFC 9110 9.3.4: a PUT that creates the target answers 201 and points at it.
        let fixture = Fixture::plain().await;
        let created = fixture.put("/k/a%20b", &value_body(json!(1), None)).await;
        assert_eq!(status(&created), 201, "raw={created}");
        assert_eq!(header(&created, "Location"), Some("/k/a%20b"));
        let replaced = fixture.put("/k/a%20b", &value_body(json!(2), None)).await;
        assert_eq!(status(&replaced), 200, "raw={replaced}");
        assert_eq!(header(&replaced, "Location"), None);
    }

    #[tokio::test]
    async fn if_match_uses_the_strong_comparison() {
        // RFC 9110 13.1.1: a weak tag never satisfies If-Match, so the write must fail.
        let fixture = Fixture::plain().await;
        let put = fixture
            .put("/k/strong", &value_body(json!("one"), None))
            .await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let weak = fixture
            .send(&request(
                "PUT",
                "/k/strong",
                &[("If-Match", &format!("W/{etag}"))],
                &value_body(json!("two"), None),
            ))
            .await;
        assert_eq!(status(&weak), 412, "raw={weak}");
        assert_eq!(json_body(&fixture.get("/k/strong").await), json!("one"));
    }

    #[tokio::test]
    async fn if_none_match_honors_a_list_of_tags() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/tags", &value_body(json!(1), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let blocked = fixture
            .send(&request(
                "PUT",
                "/k/tags",
                &[("If-None-Match", &format!("\"other\", {etag}"))],
                &value_body(json!(2), None),
            ))
            .await;
        assert_eq!(status(&blocked), 412, "raw={blocked}");
    }

    #[tokio::test]
    async fn command_writes_do_not_fabricate_age_or_last_modified() {
        // RFC 9110 8.8.2.1: the date is only sent when the origin knows it; the command
        // plane records no write time, so GET after SET must omit both fields.
        let fixture = Fixture::plain().await;
        let set = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                &json!(["SET", "cmd", "value"]).to_string(),
            ))
            .await;
        assert_eq!(status(&set), 200, "raw={set}");
        let get = fixture.get("/k/cmd").await;
        assert_eq!(status(&get), 200, "raw={get}");
        assert_eq!(header(&get, "Last-Modified"), None, "raw={get}");
        assert_eq!(header(&get, "Age"), None, "raw={get}");
        // A validator is still available, so caching remains possible.
        assert!(header(&get, "ETag").is_some());
    }

    #[tokio::test]
    async fn no_ttl_get_reports_the_cached_zero_max_age() {
        let fixture = Fixture::plain().await;
        fixture.put("/k/forever", &value_body(json!(1), None)).await;
        let raw = fixture.get("/k/forever").await;
        assert_eq!(status(&raw), 200);
        assert_eq!(header(&raw, "Cache-Control"), Some("max-age=0"));
    }

    #[tokio::test]
    async fn if_unmodified_since_guards_writes() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/ius", &value_body(json!(1), None)).await;
        assert_eq!(status(&put), 201, "raw={put}");
        let since = header(&put, "Last-Modified").unwrap().to_owned();

        let stale = fixture
            .send(&request(
                "PUT",
                "/k/ius",
                &[("If-Unmodified-Since", "Thu, 01 Jan 1970 00:00:00 GMT")],
                &value_body(json!(2), None),
            ))
            .await;
        assert_eq!(status(&stale), 412, "raw={stale}");
        assert_eq!(json_body(&fixture.get("/k/ius").await), json!(1));

        let fresh = fixture
            .send(&request(
                "PUT",
                "/k/ius",
                &[("If-Unmodified-Since", &since)],
                &value_body(json!(3), None),
            ))
            .await;
        assert_eq!(status(&fresh), 200, "raw={fresh}");
        assert_eq!(json_body(&fixture.get("/k/ius").await), json!(3));

        // RFC 9110 13.1.4: a missing representation has no date to compare, so the
        // precondition is ignored rather than failed.
        let missing = fixture
            .send(&request(
                "PUT",
                "/k/ius-absent",
                &[("If-Unmodified-Since", &since)],
                &value_body(json!(4), None),
            ))
            .await;
        assert_eq!(status(&missing), 201, "raw={missing}");
    }

    #[tokio::test]
    async fn delete_honors_if_match() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/del", &value_body(json!(1), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();

        let stale = fixture
            .send(&request(
                "DELETE",
                "/k/del",
                &[("If-Match", "\"stale\"")],
                "",
            ))
            .await;
        assert_eq!(status(&stale), 412, "raw={stale}");
        assert_eq!(status(&fixture.get("/k/del").await), 200);

        let delete = fixture
            .send(&request("DELETE", "/k/del", &[("If-Match", &etag)], ""))
            .await;
        assert_eq!(status(&delete), 204, "raw={delete}");
        assert_eq!(status(&fixture.get("/k/del").await), 404);
    }

    #[tokio::test]
    async fn command_writes_refresh_validators() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/cmd", &value_body(json!("one"), None)).await;
        assert_eq!(status(&put), 201, "raw={put}");
        let etag = header(&put, "ETag").unwrap().to_owned();
        let cached = fixture
            .send(&request("GET", "/k/cmd", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&cached), 304, "raw={cached}");

        let set = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                &json!(["SET", "cmd", "two"]).to_string(),
            ))
            .await;
        assert_eq!(status(&set), 200, "raw={set}");
        let changed = fixture
            .send(&request("GET", "/k/cmd", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&changed), 200, "stale validator must not win");
        assert_ne!(header(&changed, "ETag"), Some(etag.as_str()));
        assert_eq!(json_body(&changed), json!("two"));

        let del = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                &json!(["DEL", "cmd"]).to_string(),
            ))
            .await;
        assert_eq!(status(&del), 200, "raw={del}");
        let gone = fixture
            .send(&request("GET", "/k/cmd", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&gone), 404, "raw={gone}");
    }

    #[tokio::test]
    async fn read_honors_if_match() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/im", &value_body(json!(1), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let ok = fixture
            .send(&request("GET", "/k/im", &[("If-Match", &etag)], ""))
            .await;
        assert_eq!(status(&ok), 200, "raw={ok}");
        let stale = fixture
            .send(&request("GET", "/k/im", &[("If-Match", "\"nope\"")], ""))
            .await;
        assert_eq!(status(&stale), 412, "raw={stale}");
        let absent = fixture
            .send(&request("GET", "/k/im-absent", &[("If-Match", &etag)], ""))
            .await;
        assert_eq!(status(&absent), 412, "raw={absent}");
    }

    #[tokio::test]
    async fn delete_honors_if_none_match() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/dn", &value_body(json!(1), None)).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let refused = fixture
            .send(&request("DELETE", "/k/dn", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&refused), 412, "raw={refused}");
        let removed = fixture.send(&request("DELETE", "/k/dn", &[], "")).await;
        assert_eq!(status(&removed), 204, "raw={removed}");
    }

    #[tokio::test]
    async fn dot_segments_are_rejected() {
        let fixture = Fixture::plain().await;
        assert_eq!(status(&fixture.get("/k/.").await), 400);
        assert_eq!(status(&fixture.get("/k/..").await), 400);
    }

    #[tokio::test]
    async fn max_stale_compares_subsecond_age() {
        let fixture = Fixture::start(Config {
            stale_window: Duration::from_secs(5),
            ..Config::tests()
        })
        .await;
        let put = fixture.put("/k/ss", &value_body(json!(1), Some(1))).await;
        assert_eq!(status(&put), 201, "raw={put}");
        tokio::time::sleep(Duration::from_millis(20)).await;
        let stale = fixture
            .send(&request(
                "GET",
                "/k/ss",
                &[("Cache-Control", "max-stale=0")],
                "",
            ))
            .await;
        assert_eq!(status(&stale), 404, "raw={stale}");
    }

    #[tokio::test]
    async fn command_batch_cap_is_enforced_at_the_boundary() {
        let fixture = Fixture::plain().await;
        let at_cap = Value::Array((0..MAX_BATCH_COMMANDS).map(|_| json!(["PING"])).collect());
        let raw = fixture
            .send(&request("POST", "/", &[], &at_cap.to_string()))
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(
            json_body(&raw)["result"].as_array().map(Vec::len),
            Some(MAX_BATCH_COMMANDS),
            "batch at the cap must all run"
        );

        let over_cap = Value::Array(
            (0..MAX_BATCH_COMMANDS + 1)
                .map(|_| json!(["PING"]))
                .collect(),
        );
        let raw = fixture
            .send(&request("POST", "/", &[], &over_cap.to_string()))
            .await;
        assert_eq!(status(&raw), 400, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"error": "ERR batch too large"}));
    }

    // ---------------------------------------------------------------------------
    // Defensive argument handling and validator framing
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn truncated_commands_do_not_take_the_store_down() {
        // Every one of these used to index a missing argument, panic the connection
        // task while holding the store lock, and poison every later request.
        let fixture = Fixture::plain().await;
        let bare = [
            "LPUSH", "RPUSH", "LPOP", "RPOP", "HSET", "HMSET", "HDEL", "SADD", "SREM", "ZADD",
            "ZREM", "SETEX", "INCRBY", "DECRBY", "MSET", "MGET", "DEL", "EXISTS", "HMGET", "SET",
            "EXPIRE", "PERSIST", "TTL", "GET", "INCR",
        ];
        for name in bare {
            let raw = fixture
                .send(&request("POST", "/", &[], &json!([name]).to_string()))
                .await;
            assert_eq!(status(&raw), 200, "{name} must answer, raw={raw}");
        }
        let health = fixture.get("/health").await;
        assert_eq!(
            status(&health),
            200,
            "store must still answer, raw={health}"
        );
        let put = fixture
            .put("/k/alive", &value_body(json!("yes"), None))
            .await;
        assert_eq!(status(&put), 201, "raw={put}");
        assert_eq!(json_body(&fixture.get("/k/alive").await), json!("yes"));
    }

    #[tokio::test]
    async fn set_with_a_non_numeric_expiry_is_a_syntax_error() {
        let fixture = Fixture::plain().await;
        for command in [
            json!(["SET", "k", "v", "EX", "soon"]),
            json!(["SET", "k", "v", "PX", "later"]),
            json!(["SETEX", "k", "soon", "v"]),
        ] {
            let raw = fixture
                .send(&request("POST", "/", &[], &command.to_string()))
                .await;
            assert_eq!(status(&raw), 200, "raw={raw}");
            assert_eq!(
                json_body(&raw),
                json!({ "error": "ERR syntax error" }),
                "command={command}"
            );
        }
        // A rejected command must not leave an already-expired entry behind.
        assert_eq!(status(&fixture.get("/k/k").await), 404);
    }

    #[tokio::test]
    async fn equal_content_never_shares_a_validator_across_types() {
        let fixture = Fixture::plain().await;
        let cases = [
            (json!(["a", "b"]), json!(["a,b"])),
            (json!(1), json!("1")),
            (Value::Null, json!("null")),
        ];
        for (index, (left, right)) in cases.into_iter().enumerate() {
            let path = format!("/k/frame{index}");
            let first = fixture.put(&path, &value_body(left, None)).await;
            assert_eq!(status(&first), 201, "raw={first}");
            let etag = header(&first, "ETag").unwrap().to_owned();
            let second = fixture.put(&path, &value_body(right, None)).await;
            assert_eq!(status(&second), 200, "raw={second}");
            assert_ne!(
                header(&second, "ETag"),
                Some(etag.as_str()),
                "different content must not reuse a validator"
            );
            let stale = fixture
                .send(&request("GET", &path, &[("If-None-Match", &etag)], ""))
                .await;
            assert_eq!(status(&stale), 200, "old tag must not win, raw={stale}");
        }
        // A foreign validator is a false If-Match, never a silent success.
        let foreign = fixture
            .send(&request(
                "PUT",
                "/k/frame0",
                &[("If-Match", "\"0000000000000000\"")],
                &value_body(json!("x"), None),
            ))
            .await;
        assert_eq!(status(&foreign), 412, "raw={foreign}");
    }

    #[tokio::test]
    async fn increments_reject_bad_values_and_keep_the_ttl() {
        let fixture = Fixture::plain().await;
        let set = fixture
            .send(&request("POST", "/", &[], r#"["SET","txt","abc"]"#))
            .await;
        assert_eq!(status(&set), 200);
        let bad = fixture
            .send(&request("POST", "/", &[], r#"["INCR","txt"]"#))
            .await;
        assert_eq!(
            json_body(&bad),
            json!({ "error": "ERR value is not an integer" })
        );

        let with_ttl = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                r#"["SET","count","1","EX","100"]"#,
            ))
            .await;
        assert_eq!(status(&with_ttl), 200);
        let bumped = fixture
            .send(&request("POST", "/", &[], r#"["INCR","count"]"#))
            .await;
        assert_eq!(json_body(&bumped), json!({ "result": 2 }));
        let ttl = fixture
            .send(&request("POST", "/", &[], r#"["TTL","count"]"#))
            .await;
        assert!(
            json_body(&ttl)["result"].as_i64().unwrap_or(0) > 0,
            "INCR must keep the expiry, raw={ttl}"
        );

        let huge = json!(["SET", "big", "9223372036854775807"]).to_string();
        let seeded = fixture.send(&request("POST", "/", &[], &huge)).await;
        assert_eq!(status(&seeded), 200);
        let overflow = fixture
            .send(&request("POST", "/", &[], r#"["INCR","big"]"#))
            .await;
        assert_eq!(
            json_body(&overflow),
            json!({ "error": "ERR increment or decrement would overflow" })
        );
        let still = fixture
            .send(&request("POST", "/", &[], r#"["GET","big"]"#))
            .await;
        assert_eq!(
            json_body(&still),
            json!({ "result": "9223372036854775807" }),
            "an overflowing increment must not rewrite the value"
        );
    }

    #[tokio::test]
    async fn emptying_a_container_removes_the_key() {
        let fixture = Fixture::plain().await;
        let cases = [
            (json!(["LPUSH", "k", "a"]), json!(["LPOP", "k"])),
            (json!(["HSET", "k", "f", "v"]), json!(["HDEL", "k", "f"])),
            (json!(["SADD", "k", "m"]), json!(["SREM", "k", "m"])),
            (json!(["ZADD", "k", "1", "m"]), json!(["ZREM", "k", "m"])),
        ];
        for (create, empty) in cases {
            let created = fixture
                .send(&request("POST", "/", &[], &create.to_string()))
                .await;
            assert_eq!(status(&created), 200, "raw={created}");
            let emptied = fixture
                .send(&request("POST", "/", &[], &empty.to_string()))
                .await;
            assert_eq!(status(&emptied), 200, "raw={emptied}");
            let exists = fixture
                .send(&request("POST", "/", &[], r#"["EXISTS","k"]"#))
                .await;
            assert_eq!(json_body(&exists), json!({ "result": 0 }), "{empty}");
            let kind = fixture
                .send(&request("POST", "/", &[], r#"["TYPE","k"]"#))
                .await;
            assert_eq!(json_body(&kind), json!({ "result": "none" }), "{empty}");
            let keys = fixture.get("/keys").await;
            assert!(
                !keys.contains("\"k\""),
                "emptied key must vanish from /keys, raw={keys}"
            );
        }
    }

    #[tokio::test]
    async fn command_reads_count_as_recent_use() {
        let fixture = Fixture::start(Config {
            max_entries: 2,
            ..Config::tests()
        })
        .await;
        for name in ["a", "b"] {
            let raw = fixture
                .put(&format!("/k/{name}"), &value_body(json!(1), None))
                .await;
            assert_eq!(status(&raw), 201, "raw={raw}");
        }
        let read = fixture
            .send(&request("POST", "/", &[], r#"["GET","a"]"#))
            .await;
        assert_eq!(status(&read), 200, "raw={read}");
        let third = fixture.put("/k/c", &value_body(json!(1), None)).await;
        assert_eq!(status(&third), 201, "raw={third}");
        assert_eq!(
            status(&fixture.get("/k/b").await),
            404,
            "b was least recent"
        );
        assert_eq!(json_body(&fixture.get("/k/a").await), json!(1));
    }

    #[tokio::test]
    async fn delete_on_a_missing_key_fails_a_stale_date_precondition() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/gone", &value_body(json!(1), None)).await;
        assert_eq!(status(&put), 201);
        let removed = fixture.send(&request("DELETE", "/k/gone", &[], "")).await;
        assert_eq!(status(&removed), 204, "raw={removed}");
        let stale = fixture
            .send(&request(
                "DELETE",
                "/k/gone",
                &[("If-Unmodified-Since", "Thu, 01 Jan 1970 00:00:00 GMT")],
                "",
            ))
            .await;
        assert_eq!(
            status(&stale),
            412,
            "a restrictive date must fail even when the key is gone, raw={stale}"
        );
        let plain_delete = fixture.send(&request("DELETE", "/k/gone", &[], "")).await;
        assert_eq!(status(&plain_delete), 404, "raw={plain_delete}");
    }

    #[tokio::test]
    async fn no_op_commands_keep_the_recorded_validator() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/keep", &value_body(json!("v"), None)).await;
        assert_eq!(status(&put), 201);
        let since = header(&put, "Last-Modified").unwrap().to_owned();

        // SETNX on an existing key changes nothing, so the date still guards it.
        let no_op = fixture
            .send(&request("POST", "/", &[], r#"["SETNX","keep","other"]"#))
            .await;
        assert_eq!(json_body(&no_op), json!({ "result": 0 }));
        let stale = fixture
            .send(&request(
                "PUT",
                "/k/keep",
                &[("If-Unmodified-Since", "Thu, 01 Jan 1970 00:00:00 GMT")],
                &value_body(json!("new"), None),
            ))
            .await;
        assert_eq!(status(&stale), 412, "raw={stale}");

        // MSET that only writes another key must not drop this one's validator.
        let elsewhere = fixture
            .send(&request("POST", "/", &[], r#"["MSET","other","1"]"#))
            .await;
        assert_eq!(status(&elsewhere), 200, "raw={elsewhere}");
        let still_stale = fixture
            .send(&request(
                "PUT",
                "/k/keep",
                &[("If-Unmodified-Since", "Thu, 01 Jan 1970 00:00:00 GMT")],
                &value_body(json!("new"), None),
            ))
            .await;
        assert_eq!(status(&still_stale), 412, "raw={still_stale}");
        let fresh = fixture
            .send(&request(
                "PUT",
                "/k/keep",
                &[("If-Unmodified-Since", &since)],
                &value_body(json!("new"), None),
            ))
            .await;
        assert_eq!(status(&fresh), 200, "raw={fresh}");
    }

    #[tokio::test]
    async fn the_entry_cap_holds_for_one_huge_command() {
        let fixture = Fixture::start(Config {
            max_entries: 10,
            ..Config::tests()
        })
        .await;
        let mset = json!(std::iter::once(json!("MSET"))
            .chain((0..2000).flat_map(|index| [json!(format!("k{index}")), json!(index)]))
            .collect::<Vec<Value>>());
        let started = std::time::Instant::now();
        let raw = fixture
            .send(&request("POST", "/", &[], &mset.to_string()))
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "eviction must not rescan per victim, took {:?}",
            started.elapsed()
        );
        let health = fixture.get("/health").await;
        assert!(
            json_body(&health)["entries"].as_u64().unwrap_or(99) <= 10,
            "raw={health}"
        );
    }

    #[tokio::test]
    async fn a_flat_command_carries_the_same_argument_budget() {
        let fixture = Fixture::plain().await;
        let oversized = json!(std::iter::once(json!("MSET"))
            .chain(
                (0..MAX_BATCH_COMMANDS).flat_map(|index| [json!(format!("k{index}")), json!("v"),])
            )
            .collect::<Vec<Value>>());
        let raw = fixture
            .send(&request("POST", "/", &[], &oversized.to_string()))
            .await;
        assert_eq!(status(&raw), 400, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"error": "ERR batch too large"}));

        let legal = json!(std::iter::once(json!("MSET"))
            .chain((0..1_000).flat_map(|index| [json!(format!("k{index}")), json!("v")]))
            .collect::<Vec<Value>>());
        let raw = fixture
            .send(&request("POST", "/", &[], &legal.to_string()))
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        assert_eq!(json_body(&raw), json!({"result": "OK"}));
    }
}
