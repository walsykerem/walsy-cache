#![allow(dead_code)]

// Standalone example builds (autoexamples) only need a no-op main; the test
// suite below is compiled when cache_server includes this file.
#[cfg(not(test))]
fn main() {}

#[cfg(test)]
mod suite {
    use crate::harness::*;
    use crate::*;

    // Reads exactly one framed response from a keep-alive connection. Bytes that
    // belong to a following response stay in `buffer` for the next call.
    async fn read_response(stream: &mut TcpStream, buffer: &mut Vec<u8>) -> String {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buffer[..end]).into_owned();
                    let length = header(&head, "content-length")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    let total = end + 4 + length;
                    if buffer.len() >= total {
                        let raw = String::from_utf8_lossy(&buffer[..total]).into_owned();
                        buffer.drain(..total);
                        return raw;
                    }
                }
                let mut chunk = [0u8; 4096];
                let count = stream.read(&mut chunk).await.expect("read");
                assert!(count > 0, "connection closed before a complete response");
                buffer.extend_from_slice(&chunk[..count]);
            }
        })
        .await
        .expect("response within the deadline")
    }

    async fn expect_eof(stream: &mut TcpStream, buffer: &mut Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            let mut chunk = [0u8; 1024];
            loop {
                let count = stream.read(&mut chunk).await.expect("read");
                if count == 0 {
                    return;
                }
                buffer.extend_from_slice(&chunk[..count]);
            }
        })
        .await
        .expect("connection should close");
    }

    async fn connect(fixture: &Fixture) -> TcpStream {
        TcpStream::connect(fixture.addr).await.unwrap()
    }

    #[tokio::test]
    async fn head_and_body_in_separate_writes() {
        let fixture = Fixture::plain().await;
        let body = r#"{"value":"split"}"#;
        let head = format!(
            "PUT /k/split HTTP/1.1\r\nHost: fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let mut stream = connect(&fixture).await;
        stream.write_all(head.as_bytes()).await.unwrap();
        stream.flush().await.unwrap();
        stream.write_all(body.as_bytes()).await.unwrap();
        let mut buffer = Vec::new();
        let response = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&response), 201);
        assert_eq!(json_body(&response), json!({ "ok": true }));
    }

    #[tokio::test]
    async fn content_length_bounds_pipelined_requests() {
        let fixture = Fixture::plain().await;
        let payload = r#"{"value":"ab"}"#;
        let first = format!(
            "PUT /k/pipe HTTP/1.1\r\nHost: fixture\r\nContent-Length: {}\r\n\r\n{}",
            payload.len(),
            payload
        );
        let second = "GET /k/pipe HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream
            .write_all(format!("{first}{second}").as_bytes())
            .await
            .unwrap();
        let mut buffer = Vec::new();
        let put = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&put), 201);
        assert!(!body(&put).contains("GET /k/pipe"));
        let get = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&get), 200);
        assert_eq!(json_body(&get), json!("ab"));
    }

    #[tokio::test]
    async fn keep_alive_answers_two_requests() {
        let fixture = Fixture::plain().await;
        let raw = "GET /metrics HTTP/1.1\r\nHost: fixture\r\nConnection: keep-alive\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut buffer = Vec::new();
        let first = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&first), 200);
        assert_eq!(header(&first, "connection"), Some("keep-alive"));
        stream.write_all(raw.as_bytes()).await.unwrap();
        let second = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&second), 200);
        assert_eq!(header(&second, "connection"), Some("keep-alive"));
    }

    #[tokio::test]
    async fn connection_close_stops_after_one_response() {
        let fixture = Fixture::plain().await;
        let raw = "GET /metrics HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut buffer = Vec::new();
        let response = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&response), 200);
        assert_eq!(header(&response, "connection"), Some("close"));
        expect_eof(&mut stream, &mut buffer).await;
    }

    #[tokio::test]
    async fn http10_without_keep_alive_closes() {
        let fixture = Fixture::plain().await;
        let raw = "GET /metrics HTTP/1.0\r\nHost: fixture\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut buffer = Vec::new();
        let response = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&response), 200);
        assert_eq!(header(&response, "connection"), Some("close"));
        expect_eof(&mut stream, &mut buffer).await;
    }

    #[tokio::test]
    async fn http10_with_keep_alive_reuses_connection() {
        let fixture = Fixture::plain().await;
        let raw = "GET /metrics HTTP/1.0\r\nHost: fixture\r\nConnection: keep-alive\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream.write_all(raw.as_bytes()).await.unwrap();
        let mut buffer = Vec::new();
        let first = read_response(&mut stream, &mut buffer).await;
        assert_eq!(header(&first, "connection"), Some("keep-alive"));
        stream.write_all(raw.as_bytes()).await.unwrap();
        let second = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&second), 200);
    }

    #[tokio::test]
    async fn header_names_case_insensitive_and_values_trimmed() {
        let fixture = Fixture::plain().await;
        let body = r#"{"value":7}"#;
        let raw = format!(
            "PUT /k/mixed HTTP/1.1\r\nHost: fixture\r\ncontent-length:   {}   \r\nCoNnEcTiOn:   close   \r\n\r\n{}",
            body.len(),
            body
        );
        let response = fixture.send(&raw).await;
        assert_eq!(status(&response), 201);
        assert_eq!(header(&response, "connection"), Some("close"));
    }

    #[tokio::test]
    async fn empty_body_put_is_invalid_json() {
        let fixture = Fixture::plain().await;
        let response = fixture.put("/k/empty", "").await;
        assert_eq!(status(&response), 400, "raw={response}");
        assert_eq!(
            json_body(&response),
            json!({ "error": "invalid json" }),
            "raw={response}"
        );
    }

    #[tokio::test]
    async fn invalid_json_put_is_rejected() {
        let fixture = Fixture::plain().await;
        let response = fixture.put("/k/bad", "not json").await;
        assert_eq!(status(&response), 400);
        assert_eq!(
            json_body(&response),
            json!({ "error": "invalid json" }),
            "raw={response}"
        );
    }

    #[tokio::test]
    async fn put_without_value_key_is_rejected() {
        let fixture = Fixture::plain().await;
        let response = fixture.put("/k/noval", r#"{"other":1}"#).await;
        assert_eq!(status(&response), 400);
        assert_eq!(json_body(&response), json!({ "error": "missing value" }));
    }

    #[tokio::test]
    async fn put_with_non_numeric_ttl_is_rejected() {
        let fixture = Fixture::plain().await;
        let response = fixture
            .put("/k/ttl", r#"{"value":1,"ttl_ms":"soon"}"#)
            .await;
        assert_eq!(status(&response), 400);
        assert_eq!(json_body(&response), json!({ "error": "invalid ttl_ms" }));
    }

    #[tokio::test]
    async fn trailing_junk_after_json_is_rejected() {
        let fixture = Fixture::plain().await;
        let response = fixture.put("/k/junk", r#"{"value":1}garbage"#).await;
        assert_eq!(status(&response), 400);
        assert_eq!(json_body(&response), json!({ "error": "invalid json" }));
    }

    #[tokio::test]
    async fn empty_key_is_rejected() {
        let fixture = Fixture::plain().await;
        let response = fixture.put("/k/", r#"{"value":1}"#).await;
        assert_eq!(status(&response), 400);
        assert_eq!(json_body(&response), json!({ "error": "invalid key" }));
    }

    #[tokio::test]
    async fn key_of_513_bytes_is_rejected() {
        let fixture = Fixture::plain().await;
        let key = "a".repeat(513);
        let response = fixture.put(&format!("/k/{key}"), r#"{"value":1}"#).await;
        assert_eq!(status(&response), 400);
        assert_eq!(json_body(&response), json!({ "error": "invalid key" }));
    }

    #[tokio::test]
    async fn key_of_512_bytes_is_accepted() {
        let fixture = Fixture::plain().await;
        let key = "a".repeat(512);
        let path = format!("/k/{key}");
        let put = fixture.put(&path, r#"{"value":1}"#).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get(&path).await;
        assert_eq!(status(&get), 200);
        assert_eq!(json_body(&get), json!(1));
    }

    #[tokio::test]
    async fn percent_encoded_space_round_trips() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/a%20b", r#"{"value":"space"}"#).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get("/k/a%20b").await;
        assert_eq!(json_body(&get), json!("space"));
    }

    #[tokio::test]
    async fn percent_encoded_slash_round_trips() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/a%2Fb", r#"{"value":"slash"}"#).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get("/k/a%2Fb").await;
        assert_eq!(json_body(&get), json!("slash"));
    }

    #[tokio::test]
    async fn percent_encoded_percent_round_trips() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/a%25b", r#"{"value":"percent"}"#).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get("/k/a%25b").await;
        assert_eq!(json_body(&get), json!("percent"));
    }

    #[tokio::test]
    async fn broken_percent_escapes_are_rejected() {
        let fixture = Fixture::plain().await;
        for path in ["/k/%ZZ", "/k/%2"] {
            let response = fixture.put(path, r#"{"value":1}"#).await;
            assert_eq!(status(&response), 400, "path {path}");
            assert_eq!(json_body(&response), json!({ "error": "invalid key" }));
        }
    }

    #[tokio::test]
    async fn plus_stays_a_literal_plus() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/a+b", r#"{"value":"plus"}"#).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get("/k/a+b").await;
        assert_eq!(json_body(&get), json!("plus"));
        let literal = fixture
            .send(&request("POST", "/", &[], r#"["GET","a+b"]"#))
            .await;
        assert_eq!(json_body(&literal), json!({ "result": "plus" }));
        let spaced = fixture
            .send(&request("POST", "/", &[], r#"["GET","a b"]"#))
            .await;
        assert_eq!(json_body(&spaced), json!({ "result": null }));
    }

    #[tokio::test]
    async fn head_matches_get_metadata_without_body() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/head", r#"{"value":"meta"}"#).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get("/k/head").await;
        let head = fixture.send(&request("HEAD", "/k/head", &[], "")).await;
        assert_eq!(status(&head), 200);
        for name in ["etag", "last-modified", "cache-control", "x-cache"] {
            assert_eq!(header(&get, name), header(&head, name), "header {name}");
        }
        assert_eq!(
            header(&head, "content-length"),
            Some(body(&get).len().to_string().as_str()),
            "HEAD must describe the body length it omits"
        );
        assert_eq!(body(&head), "");
    }

    #[tokio::test]
    async fn not_modified_and_no_content_omit_content_length() {
        // RFC 9110 8.6: a 304 may only repeat the selected representation's length and
        // this fixture never knows it, so the field must be absent; 204 never has one.
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/nolen", r#"{"value":1}"#).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let unchanged = fixture
            .send(&request("GET", "/k/nolen", &[("If-None-Match", &etag)], ""))
            .await;
        assert_eq!(status(&unchanged), 304, "raw={unchanged}");
        assert_eq!(header(&unchanged, "Content-Length"), None, "304");

        let removed = fixture.send(&request("DELETE", "/k/nolen", &[], "")).await;
        assert_eq!(status(&removed), 204, "raw={removed}");
        assert_eq!(header(&removed, "Content-Length"), None, "204");
    }

    #[tokio::test]
    async fn head_describes_the_body_on_every_route() {
        let fixture = Fixture::plain().await;
        fixture.put("/k/one", r#"{"value":1}"#).await;
        for route in [
            "/k/one",
            "/k/missing",
            "/health",
            "/keys",
            "/metrics",
            "/events?count=2",
        ] {
            let get = fixture.get(route).await;
            let head = fixture.send(&request("HEAD", route, &[], "")).await;
            assert_eq!(status(&head), status(&get), "{route}");
            assert_eq!(body(&head), "", "{route} must omit the body");
            assert_eq!(
                header(&head, "Content-Length"),
                Some(body(&get).len().to_string().as_str()),
                "{route} must describe the omitted body"
            );
        }
    }

    #[tokio::test]
    async fn bare_lf_request_is_accepted() {
        // RFC 9112 2.2 allows a recipient to tolerate a bare LF as the line terminator.
        let fixture = Fixture::plain().await;
        let raw = "GET /health HTTP/1.1\nHost: fixture\nConnection: close\n\n";
        let response = fixture.send(raw).await;
        assert_eq!(status(&response), 200, "raw={response}");
        assert_eq!(json_body(&response)["status"].as_str(), Some("ok"));
    }

    #[tokio::test]
    async fn events_resume_after_last_event_id() {
        let fixture = Fixture::plain().await;
        let all = fixture.get("/events?count=3").await;
        assert_eq!(body(&all).matches("id: ").count(), 3);
        let resumed = fixture
            .send(&request(
                "GET",
                "/events?count=3",
                &[("Last-Event-ID", "1")],
                "",
            ))
            .await;
        assert_eq!(status(&resumed), 200);
        assert_eq!(body(&resumed), "id: 2\ndata: {\"n\":2}\n\n");
    }

    #[tokio::test]
    async fn put_rejects_a_non_json_content_type() {
        // RFC 9110 15.5.16: a representation the target cannot process is a 415.
        let fixture = Fixture::plain().await;
        let response = fixture
            .send(&request(
                "PUT",
                "/k/text",
                &[("Content-Type", "text/plain")],
                r#"{"value":1}"#,
            ))
            .await;
        assert_eq!(status(&response), 415, "raw={response}");
        assert_eq!(
            json_body(&response)["error"].as_str(),
            Some("unsupported media type")
        );
    }

    #[tokio::test]
    async fn unknown_route_is_404_json() {
        let fixture = Fixture::plain().await;
        let response = fixture.get("/unknown").await;
        assert_eq!(status(&response), 404);
        assert_eq!(json_body(&response), json!({ "error": "not found" }));
    }

    #[tokio::test]
    async fn wrong_method_on_key_route_is_405_with_allow() {
        let fixture = Fixture::plain().await;
        let response = fixture.send(&request("POST", "/k/x", &[], "")).await;
        assert_eq!(status(&response), 405);
        assert_eq!(header(&response, "allow"), Some("GET, HEAD, PUT, DELETE"));
        assert_eq!(
            json_body(&response),
            json!({ "error": "method not allowed" })
        );
    }

    #[tokio::test]
    async fn get_on_root_is_405_with_post_allow() {
        let fixture = Fixture::plain().await;
        let response = fixture.get("/").await;
        assert_eq!(status(&response), 405);
        assert_eq!(header(&response, "allow"), Some("POST"));
    }

    #[tokio::test]
    async fn delete_with_body_is_ignored_safely() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/gone", r#"{"value":1}"#).await;
        assert_eq!(status(&put), 201);
        let response = fixture
            .send(&request("DELETE", "/k/gone", &[], r#"{"value":2}"#))
            .await;
        assert_eq!(status(&response), 204);
        assert_eq!(body(&response), "");
        assert_eq!(status(&fixture.get("/k/gone").await), 404);
    }

    #[tokio::test]
    async fn command_set_answers_ok() {
        let fixture = Fixture::plain().await;
        let response = fixture
            .send(&request("POST", "/", &[], r#"["SET","k","v"]"#))
            .await;
        assert_eq!(status(&response), 200);
        assert_eq!(json_body(&response), json!({ "result": "OK" }));
    }

    #[tokio::test]
    async fn command_batch_returns_one_result_per_command() {
        let fixture = Fixture::plain().await;
        let response = fixture
            .send(&request(
                "POST",
                "/",
                &[],
                r#"[["SET","a","1"],["GET","a"]]"#,
            ))
            .await;
        assert_eq!(status(&response), 200);
        assert_eq!(
            json_body(&response),
            json!({ "result": [{ "result": "OK" }, { "result": "1" }] })
        );
    }

    #[tokio::test]
    async fn pipeline_endpoint_matches_root_commands() {
        let fixture = Fixture::plain().await;
        let response = fixture
            .send(&request(
                "POST",
                "/pipeline",
                &[],
                r#"[["SET","b","2"],["GET","b"]]"#,
            ))
            .await;
        assert_eq!(status(&response), 200);
        assert_eq!(
            json_body(&response),
            json!({ "result": [{ "result": "OK" }, { "result": "2" }] })
        );
    }

    #[tokio::test]
    async fn command_malformed_json_is_400() {
        let fixture = Fixture::plain().await;
        let response = fixture.send(&request("POST", "/", &[], "not json")).await;
        assert_eq!(status(&response), 400);
        assert_eq!(json_body(&response), json!({ "error": "invalid json" }));
    }

    #[tokio::test]
    async fn command_set_is_readable_through_rest_with_etag() {
        let fixture = Fixture::plain().await;
        let set = fixture
            .send(&request("POST", "/", &[], r#"["SET","wired","v"]"#))
            .await;
        assert_eq!(status(&set), 200);
        let get = fixture.get("/k/wired").await;
        assert_eq!(status(&get), 200);
        assert_eq!(json_body(&get), json!("v"));
        assert!(header(&get, "etag").is_some());
    }

    #[tokio::test]
    async fn command_keys_with_slashes_and_spaces() {
        let fixture = Fixture::plain().await;
        let set = fixture
            .send(&request("POST", "/", &[], r#"["SET","user/1/x","v"]"#))
            .await;
        assert_eq!(json_body(&set), json!({ "result": "OK" }));
        let get = fixture
            .send(&request("POST", "/", &[], r#"["GET","user/1/x"]"#))
            .await;
        assert_eq!(json_body(&get), json!({ "result": "v" }));
        let rest = fixture.get("/k/user%2F1%2Fx").await;
        assert_eq!(json_body(&rest), json!("v"));

        let space = fixture
            .send(&request("POST", "/", &[], r#"["SET","a b","spaced"]"#))
            .await;
        assert_eq!(json_body(&space), json!({ "result": "OK" }));
        assert_eq!(json_body(&fixture.get("/k/a%20b").await), json!("spaced"));

        let del = fixture
            .send(&request("POST", "/", &[], r#"["DEL","user/1/x"]"#))
            .await;
        assert_eq!(json_body(&del), json!({ "result": 1 }));
        assert_eq!(status(&fixture.get("/k/user%2F1%2Fx").await), 404);
    }

    #[tokio::test]
    async fn large_body_round_trips() {
        let fixture = Fixture::plain().await;
        let value = "x".repeat(200_000);
        let body = json!({ "value": value }).to_string();
        let put = fixture.put("/k/big", &body).await;
        assert_eq!(status(&put), 201);
        let get = fixture.get("/k/big").await;
        assert_eq!(status(&get), 200);
        assert_eq!(json_body(&get), json!(value));
    }

    #[tokio::test]
    async fn oversized_declared_body_is_rejected_quickly() {
        let fixture = Fixture::plain().await;
        let raw = "PUT /k/huge HTTP/1.1\r\nHost: fixture\r\nContent-Length: 8388609\r\nConnection: close\r\n\r\n";
        let response = tokio::time::timeout(Duration::from_secs(10), fixture.send(raw))
            .await
            .expect("oversized body must not hang");
        assert_eq!(status(&response), 413);
        assert_eq!(
            json_body(&response),
            json!({ "error": "payload too large" })
        );
    }

    #[tokio::test]
    async fn chunked_put_body_is_decoded() {
        let fixture = Fixture::plain().await;
        let body = r#"{"value":"chunked"}"#;
        // Split mid-token, use a case-varied coding with extra whitespace, an
        // uppercase chunk size, a chunk extension and a trailer field.
        let split = 6;
        let raw = format!(
            "PUT /k/chunked HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding:  Chunked\r\nConnection: close\r\n\r\n{:X};ext=1\r\n{}\r\n{:x}\r\n{}\r\n0\r\nX-Trailer: ignored\r\n\r\n",
            split,
            &body[..split],
            body.len() - split,
            &body[split..]
        );
        let response = tokio::time::timeout(Duration::from_secs(10), fixture.send(&raw))
            .await
            .expect("chunked PUT must not hang");
        assert_eq!(status(&response), 201, "raw={response}");
        assert_eq!(json_body(&response), json!({ "ok": true }));
    }

    #[tokio::test]
    async fn chunked_put_is_visible_to_get() {
        let fixture = Fixture::plain().await;
        let body = r#"{"value":"abc"}"#;
        let raw = format!(
            "PUT /k/chunked-get HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            body.len(),
            body
        );
        let put = fixture.send(&raw).await;
        assert_eq!(status(&put), 201, "raw={put}");
        let get = fixture.get("/k/chunked-get").await;
        assert_eq!(status(&get), 200, "raw={get}");
        assert_eq!(json_body(&get), json!("abc"));
    }

    #[tokio::test]
    async fn oversized_chunked_body_is_413() {
        let fixture = Fixture::plain().await;
        let raw = format!(
            "PUT /k/huge HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n",
            MAX_BODY + 1
        );
        let response = tokio::time::timeout(Duration::from_secs(10), fixture.send(&raw))
            .await
            .expect("oversized chunked body must not hang");
        assert_eq!(status(&response), 413, "raw={response}");
        assert_eq!(
            json_body(&response),
            json!({ "error": "payload too large" })
        );
        assert_eq!(header(&response, "Connection"), Some("close"));
    }

    #[tokio::test]
    async fn malformed_chunked_body_is_400() {
        let fixture = Fixture::plain().await;
        for raw in [
            // Not hex.
            "PUT /k/bad HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\nzz\r\nab\r\n0\r\n\r\n",
            // Chunk data not followed by CRLF.
            "PUT /k/bad HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n2\r\nabXX\r\n0\r\n\r\n",
        ] {
            let response = tokio::time::timeout(Duration::from_secs(10), fixture.send(raw))
                .await
                .expect("malformed chunked body must not hang");
            assert_eq!(status(&response), 400, "raw={response}");
            assert_eq!(json_body(&response), json!({ "error": "bad request" }));
            assert_eq!(header(&response, "Connection"), Some("close"));
        }
    }

    #[tokio::test]
    async fn chunked_premature_eof_is_400() {
        let fixture = Fixture::plain().await;
        let raw = "PUT /k/x HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nab";
        let mut stream = connect(&fixture).await;
        stream.write_all(raw.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
        let mut out = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut out))
            .await
            .expect("premature EOF must answer, not hang")
            .unwrap();
        let response = String::from_utf8_lossy(&out).into_owned();
        assert_eq!(status(&response), 400, "raw={response}");
        assert_eq!(json_body(&response), json!({ "error": "bad request" }));
        assert_eq!(header(&response, "Cache-Control"), Some("no-store"));
    }

    #[tokio::test]
    async fn chunked_body_decoded_across_separate_reads() {
        let fixture = Fixture::plain().await;
        let head = "PUT /k/incremental HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream
            .write_all(format!("{head}3\r\n{{\"v\r\n").as_bytes())
            .await
            .unwrap();
        stream.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        stream.write_all(b"3\r\nalu\r\n").await.unwrap();
        stream.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        stream
            .write_all(b"7\r\ne\":\"a\"}\r\n0\r\n\r\n")
            .await
            .unwrap();
        let mut buffer = Vec::new();
        let response = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&response), 201, "raw={response}");
        let get = fixture.get("/k/incremental").await;
        assert_eq!(json_body(&get), json!("a"));
    }

    #[tokio::test]
    async fn fixed_length_premature_eof_is_400() {
        let fixture = Fixture::plain().await;
        let raw = "PUT /k/x HTTP/1.1\r\nHost: fixture\r\nContent-Length: 5\r\n\r\nab";
        let mut stream = connect(&fixture).await;
        stream.write_all(raw.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
        let mut out = Vec::new();
        tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut out))
            .await
            .expect("premature EOF must answer, not hang")
            .unwrap();
        let response = String::from_utf8_lossy(&out).into_owned();
        assert_eq!(status(&response), 400, "raw={response}");
        assert_eq!(json_body(&response), json!({ "error": "bad request" }));
        assert_eq!(header(&response, "Cache-Control"), Some("no-store"));
    }

    #[tokio::test]
    async fn transfer_encoding_with_content_length_is_400() {
        let fixture = Fixture::plain().await;
        let raw = "PUT /k/x HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\nContent-Length: 5\r\nConnection: close\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
        let response = fixture.send(raw).await;
        assert_eq!(status(&response), 400, "raw={response}");
        assert_eq!(json_body(&response), json!({ "error": "bad request" }));
        assert_eq!(header(&response, "Connection"), Some("close"));
    }

    #[tokio::test]
    async fn chunked_put_then_get_on_keep_alive() {
        let fixture = Fixture::plain().await;
        let body = r#"{"value":"persist"}"#;
        let put = format!(
            "PUT /k/chunked-ka HTTP/1.1\r\nHost: fixture\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
            body.len(),
            body
        );
        let get = "GET /k/chunked-ka HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n";
        let mut stream = connect(&fixture).await;
        stream
            .write_all(format!("{put}{get}").as_bytes())
            .await
            .unwrap();
        let mut buffer = Vec::new();
        let put = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&put), 201, "raw={put}");
        let get = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&get), 200, "raw={get}");
        assert_eq!(json_body(&get), json!("persist"));
    }

    #[tokio::test]
    async fn repeated_content_length_is_rejected_and_closed() {
        let fixture = Fixture::plain().await;
        let raw = "PUT /k/smuggle HTTP/1.1\r\nHost: fixture\r\nContent-Length: 5\r\nContent-Length: 5\r\nConnection: keep-alive\r\n\r\nhello";
        let response = fixture.send(raw).await;
        assert_eq!(status(&response), 400, "raw={response}");
        assert_eq!(json_body(&response), json!({ "error": "bad request" }));
        assert_eq!(header(&response, "Connection"), Some("close"));
    }

    #[tokio::test]
    async fn invalid_content_length_is_rejected() {
        let fixture = Fixture::plain().await;
        let raw =
            "PUT /k/x HTTP/1.1\r\nHost: fixture\r\nContent-Length: 1x\r\nConnection: close\r\n\r\n";
        let response = fixture.send(raw).await;
        assert_eq!(status(&response), 400, "raw={response}");
        assert_eq!(json_body(&response), json!({ "error": "bad request" }));
    }

    #[tokio::test]
    async fn oversized_head_is_431() {
        let fixture = Fixture::plain().await;
        let filler = "x".repeat(70 * 1024);
        let raw = format!(
            "GET /health HTTP/1.1\r\nHost: fixture\r\nX-Pad: {filler}\r\nConnection: close\r\n\r\n"
        );
        let response = tokio::time::timeout(Duration::from_secs(10), fixture.send(&raw))
            .await
            .expect("oversized head must not hang");
        assert_eq!(status(&response), 431, "raw={response}");
    }

    #[tokio::test]
    async fn every_response_carries_a_date() {
        let fixture = Fixture::plain().await;
        for path in ["/health", "/metrics", "/missing"] {
            let response = fixture.get(path).await;
            assert!(
                header(&response, "Date").is_some_and(|value| value.ends_with(" GMT")),
                "missing Date on {path}, raw={response}"
            );
        }
    }

    #[tokio::test]
    async fn errors_are_not_storable() {
        let fixture = Fixture::plain().await;
        for path in ["/missing", "/error/500", "/k/absent"] {
            let response = fixture.get(path).await;
            assert!(
                header(&response, "Cache-Control").is_some_and(|value| value.contains("no-store")),
                "missing no-store on {path}, raw={response}"
            );
        }
    }

    #[tokio::test]
    async fn keys_listing_is_bounded_and_sorted() {
        let fixture = Fixture::plain().await;
        for name in ["b", "a", "c"] {
            let put = fixture.put(&format!("/k/{name}"), r#"{"value":1}"#).await;
            assert_eq!(status(&put), 201);
        }
        let all = fixture.get("/keys").await;
        assert_eq!(status(&all), 200);
        assert_eq!(
            json_body(&all),
            json!({"keys": ["a", "b", "c"], "count": 3})
        );
        let one = fixture.get("/keys?limit=1").await;
        assert_eq!(json_body(&one), json!({"keys": ["a"], "count": 1}));
        let prefixed = fixture.get("/keys?prefix=b").await;
        assert_eq!(json_body(&prefixed), json!({"keys": ["b"], "count": 1}));
    }

    #[tokio::test]
    async fn health_reports_live_entries() {
        let fixture = Fixture::plain().await;
        let empty = fixture.get("/health").await;
        assert_eq!(status(&empty), 200);
        assert_eq!(json_body(&empty), json!({"status": "ok", "entries": 0}));
        fixture.put("/k/one", r#"{"value":1}"#).await;
        let filled = fixture.get("/health").await;
        assert_eq!(json_body(&filled), json!({"status": "ok", "entries": 1}));
    }

    #[tokio::test]
    async fn if_match_rejects_a_mismatched_write() {
        let fixture = Fixture::plain().await;
        let put = fixture.put("/k/tag", r#"{"value":"one"}"#).await;
        let etag = header(&put, "ETag").unwrap().to_owned();
        let stale = fixture
            .send(&request(
                "PUT",
                "/k/tag",
                &[("If-Match", "\"deadbeef\"")],
                r#"{"value":"two"}"#,
            ))
            .await;
        assert_eq!(status(&stale), 412, "raw={stale}");
        let fresh = fixture
            .send(&request(
                "PUT",
                "/k/tag",
                &[("If-Match", etag.as_str())],
                r#"{"value":"two"}"#,
            ))
            .await;
        assert_eq!(status(&fresh), 200, "raw={fresh}");
        assert_eq!(json_body(&fixture.get("/k/tag").await), json!("two"));
    }

    #[tokio::test]
    async fn if_none_match_star_blocks_replacing_an_existing_key() {
        let fixture = Fixture::plain().await;
        fixture.put("/k/exists", r#"{"value":1}"#).await;
        let blocked = fixture
            .send(&request(
                "PUT",
                "/k/exists",
                &[("If-None-Match", "*")],
                r#"{"value":2}"#,
            ))
            .await;
        assert_eq!(status(&blocked), 412, "raw={blocked}");
        let created = fixture
            .send(&request(
                "PUT",
                "/k/new",
                &[("If-None-Match", "*")],
                r#"{"value":3}"#,
            ))
            .await;
        assert_eq!(status(&created), 201, "raw={created}");
    }

    #[tokio::test]
    async fn obs_fold_header_is_rejected() {
        let fixture = Fixture::plain().await;
        let raw = fixture
            .send("GET /health HTTP/1.1\r\nHost: fixture\r\nX-Test: one\r\n two\r\nConnection: close\r\n\r\n")
            .await;
        assert_eq!(status(&raw), 400, "raw={raw}");
    }

    #[tokio::test]
    async fn http_1_1_requires_exactly_one_host() {
        let fixture = Fixture::plain().await;
        let missing = fixture
            .send("GET /health HTTP/1.1\r\nConnection: close\r\n\r\n")
            .await;
        assert_eq!(status(&missing), 400, "raw={missing}");
        let duplicate = fixture
            .send(
                "GET /health HTTP/1.1\r\nHost: fixture\r\nHost: other\r\nConnection: close\r\n\r\n",
            )
            .await;
        assert_eq!(status(&duplicate), 400, "raw={duplicate}");
    }

    #[tokio::test]
    async fn absolute_form_target_is_accepted() {
        let fixture = Fixture::plain().await;
        let raw = fixture
            .send("GET http://fixture/health?full=1 HTTP/1.1\r\nHost: fixture\r\nConnection: close\r\n\r\n")
            .await;
        assert_eq!(status(&raw), 200, "raw={raw}");
    }

    #[tokio::test]
    async fn connection_token_list_honors_close() {
        let fixture = Fixture::plain().await;
        let mut stream = connect(&fixture).await;
        stream
            .write_all(
                b"GET /health HTTP/1.1\r\nHost: fixture\r\nConnection: keep-alive, close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut buffer = Vec::new();
        let raw = read_response(&mut stream, &mut buffer).await;
        assert_eq!(status(&raw), 200, "raw={raw}");
        expect_eof(&mut stream, &mut buffer).await;
    }
}
