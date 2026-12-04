#![allow(dead_code)]

// Standalone example builds (autoexamples) only need a no-op main; the test
// suite below is compiled when cache_server includes this file.
#[cfg(not(test))]
fn main() {}

#[cfg(test)]
mod suite {
    use crate::harness::*;
    use crate::*;

    // Status codes parsed out of a pipelined wire response, one per request.
    fn statuses(raw: &str) -> Vec<u16> {
        raw.split("HTTP/1.1 ")
            .skip(1)
            .map(|chunk| {
                chunk
                    .split_whitespace()
                    .next()
                    .and_then(|code| code.parse().ok())
                    .unwrap_or(0)
            })
            .collect()
    }

    // The final response of a pipelined exchange; the connection is closed after it,
    // so the remainder is exactly its body.
    fn last_response(raw: &str) -> String {
        format!("HTTP/1.1 {}", raw.rsplit("HTTP/1.1 ").next().unwrap_or(raw))
    }

    // Three GETs on one peer connection; the last one asks the server to close.
    fn pipeline(paths: &[&str]) -> String {
        let mut raw = String::new();
        for (index, path) in paths.iter().enumerate() {
            let connection = if index + 1 == paths.len() {
                "close"
            } else {
                "keep-alive"
            };
            raw.push_str(&format!(
                "GET {path} HTTP/1.1\r\nHost: fixture\r\nConnection: {connection}\r\n\r\n"
            ));
        }
        raw
    }

    // Content-Length must equal the body byte count and Connection must be present.
    fn wire_ok(raw: &str) {
        // RFC 9110 8.6: 204 and 304 carry no Content-Length.
        if !matches!(status(raw), 204 | 304) {
            let length: usize = header(raw, "Content-Length")
                .expect("missing Content-Length")
                .parse()
                .expect("bad Content-Length");
            assert_eq!(length, body(raw).len(), "Content-Length vs body bytes");
        }
        assert!(header(raw, "Connection").is_some(), "missing Connection");
    }

    const PROTECTED_ROUTES: [&str; 7] = [
        "/",
        "/pipeline",
        "/k/x",
        "/metrics",
        "/admin/metrics",
        "/events",
        "/error/500",
    ];

    #[tokio::test]
    async fn token_required_on_every_route_without_header() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            ..Config::tests()
        })
        .await;
        for route in PROTECTED_ROUTES {
            let raw = fixture.get(route).await;
            assert_eq!(status(&raw), 401, "{route} without token");
            assert_eq!(
                json_body(&raw)["error"].as_str(),
                Some("unauthorized"),
                "{route} body"
            );
            assert_eq!(
                header(&raw, "WWW-Authenticate"),
                Some("Bearer"),
                "{route} challenge"
            );
        }
    }

    #[tokio::test]
    async fn token_rejects_wrong_and_lowercase_prefixed_tokens() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            ..Config::tests()
        })
        .await;
        let wrong = fixture
            .send(&request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer nope")],
                "",
            ))
            .await;
        assert_eq!(status(&wrong), 401, "wrong token");
        assert_eq!(json_body(&wrong)["error"].as_str(), Some("unauthorized"));

        let lowercase = fixture
            .send(&request(
                "GET",
                "/metrics",
                &[("Authorization", "bearer s3cret")],
                "",
            ))
            .await;
        assert_eq!(status(&lowercase), 401, "lowercase bearer prefix");
        assert_eq!(
            json_body(&lowercase)["error"].as_str(),
            Some("unauthorized")
        );
    }

    #[tokio::test]
    async fn token_accepts_exact_bearer_on_every_route() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            ..Config::tests()
        })
        .await;
        let cases = [
            ("/", 405),
            ("/pipeline", 405),
            ("/k/x", 404),
            ("/metrics", 200),
            ("/admin/metrics", 200),
            ("/events", 200),
            ("/error/500", 500),
        ];
        for (route, expected) in cases {
            let raw = fixture
                .send(&request(
                    "GET",
                    route,
                    &[("Authorization", "Bearer s3cret")],
                    "",
                ))
                .await;
            assert_eq!(status(&raw), expected, "{route} with valid token");
        }
    }

    #[tokio::test]
    async fn no_token_config_keeps_routes_open() {
        let fixture = Fixture::plain().await;
        let cases = [
            ("/", 405),
            ("/pipeline", 405),
            ("/k/x", 404),
            ("/metrics", 200),
            ("/admin/metrics", 200),
            ("/events", 200),
            ("/error/500", 500),
        ];
        for (route, expected) in cases {
            assert_eq!(status(&fixture.get(route).await), expected, "{route}");
        }
    }

    #[tokio::test]
    async fn admin_metrics_requires_admin_bearer() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            admin_token: Some("adm".to_owned()),
            ..Config::tests()
        })
        .await;
        // A configured admin token guards the metrics payload on both paths; the
        // general token must not reach counters the admin token was meant to hide.
        let normal = fixture
            .send(&request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer s3cret")],
                "",
            ))
            .await;
        assert_eq!(
            status(&normal),
            401,
            "/metrics with normal token while admin token is set"
        );

        let unauthenticated = fixture.get("/metrics").await;
        assert_eq!(
            status(&unauthenticated),
            401,
            "/metrics without a token while admin token is set"
        );

        let admin_on_metrics = fixture
            .send(&request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer adm")],
                "",
            ))
            .await;
        assert_eq!(status(&admin_on_metrics), 200, "/metrics with admin token");

        let normal_on_admin = fixture
            .send(&request(
                "GET",
                "/admin/metrics",
                &[("Authorization", "Bearer s3cret")],
                "",
            ))
            .await;
        assert_eq!(
            status(&normal_on_admin),
            401,
            "/admin/metrics with normal token"
        );
        assert_eq!(
            json_body(&normal_on_admin)["error"].as_str(),
            Some("unauthorized")
        );
        // RFC 9110 15.5.2: a 401 must carry a challenge for the guarded realm.
        assert_eq!(header(&normal_on_admin, "WWW-Authenticate"), Some("Bearer"));

        let admin = fixture
            .send(&request(
                "GET",
                "/admin/metrics",
                &[("Authorization", "Bearer adm")],
                "",
            ))
            .await;
        assert_eq!(status(&admin), 200, "/admin/metrics with admin token");
    }

    #[tokio::test]
    async fn admin_metrics_falls_back_to_normal_token() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            admin_token: None,
            ..Config::tests()
        })
        .await;
        let with_normal = fixture
            .send(&request(
                "GET",
                "/admin/metrics",
                &[("Authorization", "Bearer s3cret")],
                "",
            ))
            .await;
        assert_eq!(
            status(&with_normal),
            200,
            "admin token absent, normal token"
        );

        let with_admin = fixture
            .send(&request(
                "GET",
                "/admin/metrics",
                &[("Authorization", "Bearer adm")],
                "",
            ))
            .await;
        assert_eq!(status(&with_admin), 401, "unknown token");
    }

    #[tokio::test]
    async fn admin_metrics_matches_metrics_shape() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            admin_token: Some("adm".to_owned()),
            ..Config::tests()
        })
        .await;
        let metrics = fixture
            .send(&request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer adm")],
                "",
            ))
            .await;
        assert_eq!(status(&metrics), 200, "/metrics needs the admin token too");

        let admin = fixture
            .send(&request(
                "GET",
                "/admin/metrics",
                &[("Authorization", "Bearer adm")],
                "",
            ))
            .await;
        assert_eq!(json_body(&metrics), json_body(&admin), "same JSON shape");
    }

    #[tokio::test]
    async fn rate_limit_rejects_third_request_on_one_connection() {
        let fixture = Fixture::start(Config {
            rate_limit: 2,
            ..Config::tests()
        })
        .await;
        let raw = fixture
            .send(&pipeline(&["/metrics", "/metrics", "/metrics"]))
            .await;
        assert_eq!(
            statuses(&raw),
            vec![200, 200, 429],
            "two pass, third is rejected"
        );

        let rejected = last_response(&raw);
        assert_eq!(status(&rejected), 429);
        assert_eq!(header(&rejected, "Retry-After"), Some("1"));
        assert_eq!(
            json_body(&rejected)["error"].as_str(),
            Some("too many requests")
        );
        wire_ok(&rejected);
    }

    #[tokio::test]
    async fn rate_limit_third_request_across_connections() {
        // The limit is described per peer. A fresh socket per request should still
        // share the budget; keep this assertion so the keying is visible.
        let fixture = Fixture::start(Config {
            rate_limit: 2,
            ..Config::tests()
        })
        .await;
        assert_eq!(status(&fixture.get("/metrics").await), 200, "first");
        assert_eq!(status(&fixture.get("/metrics").await), 200, "second");
        let third = fixture.get("/metrics").await;
        assert_eq!(status(&third), 429, "third");
        assert_eq!(header(&third, "Retry-After"), Some("1"));
    }

    #[tokio::test]
    async fn rate_limit_budget_resets_after_window() {
        let fixture = Fixture::start(Config {
            rate_limit: 2,
            ..Config::tests()
        })
        .await;
        assert_eq!(status(&fixture.get("/metrics").await), 200);
        assert_eq!(status(&fixture.get("/metrics").await), 200);
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
        assert_eq!(status(&fixture.get("/metrics").await), 200, "after 1s");
        assert_eq!(
            status(&fixture.get("/metrics").await),
            200,
            "after 1s, again"
        );
    }

    #[tokio::test]
    async fn metrics_rate_limited_counts_only_rejections() {
        let fixture = Fixture::start(Config {
            rate_limit: 2,
            ..Config::tests()
        })
        .await;
        let raw = fixture
            .send(&pipeline(&["/metrics", "/metrics", "/metrics"]))
            .await;
        assert_eq!(statuses(&raw), vec![200, 200, 429]);
        // The peer bucket stays full for one second; let its window roll over.
        tokio::time::sleep(std::time::Duration::from_millis(1100)).await;

        let metrics = fixture.get("/metrics").await;
        assert_eq!(status(&metrics), 200, "fresh connection scrapes metrics");
        let value = json_body(&metrics);
        assert_eq!(value["rate_limited"].as_u64(), Some(1), "one rejection");
        assert_eq!(
            value["hits"].as_u64(),
            Some(0),
            "metrics reads are not hits"
        );
        assert_eq!(
            value["misses"].as_u64(),
            Some(0),
            "metrics reads are not misses"
        );
    }

    #[tokio::test]
    async fn metrics_shape_and_no_store() {
        let fixture = Fixture::plain().await;
        let raw = fixture.get("/metrics").await;
        assert_eq!(status(&raw), 200);
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
        let value = json_body(&raw);
        let object = value.as_object().expect("metrics object");
        let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "entries",
                "evictions",
                "hit_ratio",
                "hits",
                "misses",
                "not_modified",
                "rate_limited",
                "stale",
            ],
            "exact field set"
        );
        for counter in [
            "hits",
            "misses",
            "stale",
            "not_modified",
            "evictions",
            "rate_limited",
            "entries",
        ] {
            assert_eq!(value[counter].as_u64(), Some(0), "{counter} starts at zero");
        }
        let ratio = value["hit_ratio"].as_f64().expect("hit_ratio number");
        assert!(
            (ratio - 0.0).abs() < 1e-9,
            "hit_ratio {ratio} with no traffic"
        );
    }

    #[tokio::test]
    async fn metrics_hit_ratio_tracks_traffic() {
        let fixture = Fixture::plain().await;
        assert_eq!(
            status(&fixture.put("/k/a", r#"{"value":"one"}"#).await),
            201
        );
        assert_eq!(status(&fixture.get("/k/a").await), 200, "hit");
        let after_hit = json_body(&fixture.get("/metrics").await);
        let ratio = after_hit["hit_ratio"].as_f64().expect("hit_ratio");
        assert!(
            (ratio - 1.0).abs() < 1e-9,
            "hit_ratio {ratio} after one hit"
        );

        assert_eq!(status(&fixture.get("/k/gone").await), 404, "miss");
        let after_miss = json_body(&fixture.get("/metrics").await);
        let ratio = after_miss["hit_ratio"].as_f64().expect("hit_ratio");
        assert!((ratio - 0.5).abs() < 1e-9, "hit_ratio {ratio} after a miss");
    }

    #[tokio::test]
    async fn metrics_counters_monotone_and_entries_live() {
        let fixture = Fixture::plain().await;
        fixture.put("/k/a", r#"{"value":"a"}"#).await;
        fixture.put("/k/b", r#"{"value":"b"}"#).await;
        fixture.get("/k/a").await;
        fixture.get("/k/a").await;

        let first = json_body(&fixture.get("/metrics").await);
        assert_eq!(first["hits"].as_u64(), Some(2));
        assert_eq!(first["misses"].as_u64(), Some(0));
        assert_eq!(first["entries"].as_u64(), Some(2), "two live keys");
        assert_eq!(first["evictions"].as_u64(), Some(0));

        fixture.get("/k/b").await;
        let second = json_body(&fixture.get("/metrics").await);
        let hits_first = first["hits"].as_u64().unwrap();
        let hits_second = second["hits"].as_u64().unwrap();
        assert_eq!(hits_second, hits_first + 1, "hits only grow");
        assert_eq!(second["misses"].as_u64(), Some(0), "misses stay put");
        assert_eq!(second["entries"].as_u64(), Some(2));

        fixture.put("/k/b", r#"{"value":"b","ttl_ms":0}"#).await;
        let third = json_body(&fixture.get("/metrics").await);
        assert_eq!(
            third["entries"].as_u64(),
            Some(1),
            "expired key not counted"
        );
    }

    #[tokio::test]
    async fn events_default_single_event() {
        let fixture = Fixture::plain().await;
        let raw = tokio::time::timeout(std::time::Duration::from_secs(2), fixture.get("/events"))
            .await
            .expect("events response is bounded");
        assert_eq!(status(&raw), 200);
        assert_eq!(header(&raw, "Content-Type"), Some("text/event-stream"));
        assert_eq!(header(&raw, "Cache-Control"), Some("no-store"));
        assert_eq!(body(&raw), "id: 0\ndata: {\"n\":0}\n\n");
    }

    #[tokio::test]
    async fn events_count_three_blocks() {
        let fixture = Fixture::plain().await;
        let raw = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            fixture.get("/events?count=3"),
        )
        .await
        .expect("bounded");
        assert_eq!(status(&raw), 200);
        assert_eq!(
            body(&raw),
            "id: 0\ndata: {\"n\":0}\n\nid: 1\ndata: {\"n\":1}\n\nid: 2\ndata: {\"n\":2}\n\n"
        );
        assert_eq!(body(&raw).matches("\n\n").count(), 3, "three blocks");
    }

    #[tokio::test]
    async fn events_zero_and_invalid_count() {
        let fixture = Fixture::plain().await;
        let zero = fixture.get("/events?count=0").await;
        assert_eq!(status(&zero), 200);
        assert_eq!(body(&zero), "", "zero events");
        assert_eq!(header(&zero, "Content-Type"), Some("text/event-stream"));

        let invalid = fixture.get("/events?count=abc").await;
        assert_eq!(status(&invalid), 200);
        assert_eq!(
            body(&invalid),
            "id: 0\ndata: {\"n\":0}\n\n",
            "falls back to one"
        );
    }

    #[tokio::test]
    async fn events_clamp_to_thousand() {
        let fixture = Fixture::plain().await;
        let raw = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            fixture.get("/events?count=1001"),
        )
        .await
        .expect("bounded");
        assert_eq!(status(&raw), 200);
        assert_eq!(body(&raw).matches("id: ").count(), 1000, "clamped");
        assert!(body(&raw).starts_with("id: 0\n"), "first block");
        assert!(
            body(&raw).contains("id: 999\ndata: {\"n\":999}\n\n"),
            "last block"
        );
        assert!(!body(&raw).contains("id: 1000"), "no extra block");
    }

    #[tokio::test]
    async fn error_routes_return_status_and_reason() {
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
        for (code, phrase) in cases {
            let raw = fixture.get(&format!("/error/{code}")).await;
            assert_eq!(status(&raw), code, "/error/{code} status");
            assert_eq!(
                json_body(&raw)["error"].as_str(),
                Some(phrase),
                "/error/{code} phrase"
            );
            assert_eq!(header(&raw, "X-Cache"), Some("MISS"), "/error/{code} cache");
        }
    }

    #[tokio::test]
    async fn error_unknown_codes_fall_back_to_404() {
        let fixture = Fixture::plain().await;
        for code in ["418", "abc", ""] {
            let raw = fixture.get(&format!("/error/{code}")).await;
            assert_eq!(status(&raw), 404, "/error/{code}");
            assert_eq!(json_body(&raw)["error"].as_str(), Some("not found"));
        }
    }

    #[tokio::test]
    async fn error_routes_reject_non_get() {
        let fixture = Fixture::plain().await;
        let raw = fixture.send(&request("POST", "/error/500", &[], "")).await;
        assert_eq!(status(&raw), 405);
        assert_eq!(header(&raw, "Allow"), Some("GET, HEAD"));
        assert_eq!(
            json_body(&raw)["error"].as_str(),
            Some("method not allowed")
        );
    }

    #[tokio::test]
    async fn delete_removes_key_and_answers_missing() {
        let fixture = Fixture::plain().await;
        assert_eq!(status(&fixture.put("/k/a", r#"{"value":"v"}"#).await), 201);

        let deleted = fixture.send(&request("DELETE", "/k/a", &[], "")).await;
        assert_eq!(status(&deleted), 204);
        assert_eq!(body(&deleted), "", "204 has empty body");
        assert_eq!(status(&fixture.get("/k/a").await), 404, "gone after delete");

        let missing = fixture.send(&request("DELETE", "/k/ghost", &[], "")).await;
        assert_eq!(status(&missing), 404);
        assert_eq!(json_body(&missing)["error"].as_str(), Some("not found"));
        assert_eq!(header(&missing, "Cache-Control"), Some("no-store"));
    }

    #[tokio::test]
    async fn delete_then_put_recreates_with_new_etag() {
        let fixture = Fixture::plain().await;
        let first = fixture.put("/k/a", r#"{"value":"one"}"#).await;
        let first_etag = header(&first, "ETag").expect("etag").to_owned();
        assert_eq!(
            status(&fixture.send(&request("DELETE", "/k/a", &[], "")).await),
            204
        );

        let second = fixture.put("/k/a", r#"{"value":"two"}"#).await;
        let second_etag = header(&second, "ETag").expect("etag").to_owned();
        assert_ne!(first_etag, second_etag, "fresh ETag after recreate");
        assert_eq!(json_body(&fixture.get("/k/a").await), json!("two"));
    }

    #[tokio::test]
    async fn put_overwrite_changes_etag_and_body() {
        let fixture = Fixture::plain().await;
        let first = fixture.put("/k/a", r#"{"value":"one"}"#).await;
        let first_etag = header(&first, "ETag").expect("etag").to_owned();
        assert_eq!(json_body(&fixture.get("/k/a").await), json!("one"));

        let second = fixture.put("/k/a", r#"{"value":"two"}"#).await;
        let second_etag = header(&second, "ETag").expect("etag").to_owned();
        assert_ne!(first_etag, second_etag, "different value, different ETag");
        assert_eq!(json_body(&fixture.get("/k/a").await), json!("two"));
    }

    #[tokio::test]
    async fn put_zero_ttl_expires_immediately() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/a", r#"{"value":"v","ttl_ms":0}"#).await;
        assert_eq!(status(&put), 201);
        assert_eq!(header(&put, "Cache-Control"), Some("max-age=0"));
        assert_eq!(status(&fixture.get("/k/a").await), 404, "expired at once");
    }

    #[tokio::test]
    async fn content_length_and_connection_headers() {
        let fixture = Fixture::plain().await;

        let metrics = fixture.get("/metrics").await;
        assert_eq!(status(&metrics), 200);
        wire_ok(&metrics);

        let missing = fixture.get("/k/missing").await;
        assert_eq!(status(&missing), 404);
        wire_ok(&missing);

        let put = fixture.put("/k/c", r#"{"value":"v"}"#).await;
        assert_eq!(status(&put), 201);
        wire_ok(&put);
        let etag = header(&put, "ETag").expect("etag").to_owned();

        let conditional = fixture
            .send(&request(
                "GET",
                "/k/c",
                &[("If-None-Match", etag.as_str())],
                "",
            ))
            .await;
        assert_eq!(status(&conditional), 304);
        wire_ok(&conditional);

        let deleted = fixture.send(&request("DELETE", "/k/c", &[], "")).await;
        assert_eq!(status(&deleted), 204);
        wire_ok(&deleted);

        let events = fixture.get("/events?count=2").await;
        assert_eq!(status(&events), 200);
        wire_ok(&events);
    }

    #[tokio::test]
    async fn known_routes_reject_wrong_methods() {
        let fixture = Fixture::plain().await;
        let events = fixture.send(&request("POST", "/events", &[], "")).await;
        assert_eq!(status(&events), 405);
        assert_eq!(header(&events, "Allow"), Some("GET, HEAD"));

        let metrics = fixture.send(&request("POST", "/metrics", &[], "")).await;
        assert_eq!(status(&metrics), 405);
        assert_eq!(header(&metrics, "Allow"), Some("GET, HEAD"));

        let key = fixture.send(&request("PATCH", "/k/x", &[], "")).await;
        assert_eq!(status(&key), 405);
        assert_eq!(header(&key, "Allow"), Some("GET, HEAD, PUT, DELETE"));
    }

    #[tokio::test]
    async fn throttling_precedes_auth() {
        let fixture = Fixture::start(Config {
            token: Some("s3cret".to_owned()),
            rate_limit: 2,
            ..Config::tests()
        })
        .await;
        for index in 0..2 {
            let raw = fixture.get("/metrics").await;
            assert_eq!(status(&raw), 401, "unauthenticated {index}: {raw}");
        }
        let limited = fixture.get("/metrics").await;
        assert_eq!(status(&limited), 429, "raw={limited}");
    }

    #[tokio::test]
    async fn admin_only_config_guards_both_metrics_paths() {
        let fixture = Fixture::start(Config {
            token: None,
            admin_token: Some("adm".to_owned()),
            ..Config::tests()
        })
        .await;
        assert_eq!(
            status(&fixture.get("/metrics").await),
            401,
            "the counters are not public just because only the admin token is set"
        );
        assert_eq!(status(&fixture.get("/admin/metrics").await), 401);
        let guarded = fixture
            .send(&request(
                "GET",
                "/metrics",
                &[("Authorization", "Bearer adm")],
                "",
            ))
            .await;
        assert_eq!(status(&guarded), 200, "admin token still opens /metrics");
        // The rest of the public face stays open when only the admin token is set.
        assert_eq!(status(&fixture.get("/health").await), 200);
    }
}
