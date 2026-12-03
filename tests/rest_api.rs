// REST-level end-to-end tests: a hand-rolled TCP server captures the exact
// request bytes the public client writes and feeds canned envelope replies.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{json, Value};
use walsy_cache::{
    CreateIndexParams, HttpClient, HttpClientConfig, JsonGetOptions, JsonSetCondition,
    LMPopDirection, QueryOptions, ResponseEncoding, RetryConfig, SetOptions, VectorCreateOptions,
    VectorInput, Walsy, WalsyOptions, XAddOptions, XReadOptions, ZAddOptions, ZRangeOptions,
};

struct Captured {
    body: String,
    path: String,
    accept: String,
    content_type: String,
}

enum Reply {
    Json(u16, String),
    HangUp,
    Sse(Vec<String>),
}

struct Mock {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<Captured>>>,
}

impl Mock {
    fn bodies(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|item| item.body.clone())
            .collect()
    }

    fn paths(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|item| item.path.clone())
            .collect()
    }

    fn accepts(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|item| item.accept.clone())
            .collect()
    }

    fn content_types(&self) -> Vec<String> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .map(|item| item.content_type.clone())
            .collect()
    }
}

/// Accepts exactly one connection per reply, then the thread ends.
fn start(replies: Vec<Reply>) -> Mock {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();

    std::thread::spawn(move || {
        for reply in replies {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let Ok(captured) = read_request(&mut stream) else {
                return;
            };
            sink.lock().unwrap().push(captured);
            match reply {
                Reply::HangUp => {
                    drop(stream);
                }
                Reply::Json(status, payload) => write_reply(&mut stream, status, &payload),
                Reply::Sse(events) => write_sse(&mut stream, &events),
            }
        }
    });

    Mock { addr, seen }
}

fn header(head: &str, name: &str) -> Option<String> {
    for line in head.lines() {
        if let Some((key, value)) = line.split_once(':') {
            if key.eq_ignore_ascii_case(name) {
                return Some(value.trim().to_owned());
            }
        }
    }
    None
}

fn read_request(stream: &mut TcpStream) -> std::io::Result<Captured> {
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        if let Some(end) = buf.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).into_owned();
            let length = header(&head, "content-length")
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() >= end + 4 + length {
                let body = String::from_utf8_lossy(&buf[end + 4..end + 4 + length]).into_owned();
                let path = head
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or("/")
                    .to_owned();
                return Ok(Captured {
                    body,
                    path,
                    accept: header(&head, "accept").unwrap_or_default(),
                    content_type: header(&head, "content-type").unwrap_or_default(),
                });
            }
        }
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..read]);
    }
}

fn write_reply(stream: &mut TcpStream, status: u16, payload: &str) {
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let reason = if status == 200 {
        "OK"
    } else {
        "Internal Server Error"
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Both);
}

fn write_sse(stream: &mut TcpStream, events: &[String]) {
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let head =
        "HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-cache\r\n\r\n";
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    for event in events {
        let _ = stream.write_all(format!("data: {event}\n\n").as_bytes());
    }
    let _ = stream.flush();
    // Hold the stream open so the background reader can finish dispatching.
    std::thread::sleep(Duration::from_millis(400));
    let _ = stream.shutdown(Shutdown::Both);
}

fn client_with(mock: &Mock, retry: RetryConfig, auto_pipeline: bool) -> Walsy {
    let http = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{}", mock.addr),
        headers: vec![("Authorization".into(), "Bearer secret".into())],
        retry,
        response_encoding: ResponseEncoding::Plain,
        read_your_writes: false,
        keep_alive: false,
        timeout: None,
    })
    .unwrap();
    Walsy::new(
        Arc::new(http),
        WalsyOptions {
            enable_auto_pipelining: auto_pipeline,
            ..WalsyOptions::default()
        },
    )
}

fn auth_client(mock: &Mock) -> Walsy {
    client_with(mock, RetryConfig::Disabled, false)
}

fn retry_client(mock: &Mock) -> Walsy {
    client_with(
        mock,
        RetryConfig::Custom {
            retries: 1,
            backoff: Arc::new(|_| 0),
        },
        false,
    )
}

fn ok(value: Value) -> Reply {
    Reply::Json(200, json!({ "result": value }).to_string())
}

fn fail(text: &str) -> Reply {
    Reply::Json(200, json!({ "error": text }).to_string())
}

#[tokio::test]
async fn string_family_preserves_option_order_on_the_wire() {
    let mock = start(vec![
        ok(json!("value")),
        ok(json!("OK")),
        ok(json!("OK")),
        ok(json!(["1", "two"])),
        ok(json!("OK")),
        ok(json!("2.5")),
    ]);
    let client = auth_client(&mock);

    assert_eq!(client.get("k").await.unwrap(), json!("value"));
    assert_eq!(
        client.set("k", "v", SetOptions::ex(10).nx()).await.unwrap(),
        json!("OK")
    );
    assert_eq!(
        client
            .set("k", "v", SetOptions::default().xx().get().keep_ttl())
            .await
            .unwrap(),
        json!("OK")
    );
    // Reply decoding turns the integer-looking member into a number.
    assert_eq!(client.mget(["a", "b"]).await.unwrap(), json!([1, "two"]));
    assert_eq!(
        client
            .mset([("a", json!(1)), ("b", json!({ "x": 1 }))])
            .await
            .unwrap(),
        json!("OK")
    );
    assert_eq!(client.incrbyfloat("n", 1.5).await.unwrap(), json!(2.5));

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["GET", "k"]).to_string(),
            json!(["SET", "k", "v", "NX", "EX", 10]).to_string(),
            json!(["SET", "k", "v", "XX", "GET", "KEEPTTL"]).to_string(),
            json!(["MGET", "a", "b"]).to_string(),
            json!(["MSET", "a", 1, "b", "{\"x\":1}"]).to_string(),
            json!(["INCRBYFLOAT", "n", 1.5]).to_string(),
        ]
    );
    assert_eq!(mock.content_types(), vec!["application/json".to_owned(); 6]);
}

#[tokio::test]
async fn hash_family_converts_pair_replies_to_objects() {
    let mock = start(vec![
        ok(json!(["a", "1.5", "b", "1e3"])),
        ok(json!(["x", null])),
        ok(json!(["a", "1.5", "b", "1e3"])),
    ]);
    let client = auth_client(&mock);

    assert_eq!(
        client.hgetall("h").await.unwrap(),
        json!({ "a": "1.5", "b": 1000 })
    );
    assert_eq!(
        client.hmget("h", ["a", "c"]).await.unwrap(),
        json!({ "a": "x", "c": null })
    );
    assert_eq!(
        client.hrandfield("h", Some(2), true).await.unwrap(),
        json!({ "a": 1.5, "b": 1000 })
    );

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["HGETALL", "h"]).to_string(),
            json!(["HMGET", "h", "a", "c"]).to_string(),
            json!(["HRANDFIELD", "h", 2, "WITHVALUES"]).to_string(),
        ]
    );
}

#[tokio::test]
async fn list_set_and_sorted_set_shapes() {
    let mock = start(vec![
        ok(json!(2)),
        ok(json!(["2", "1"])),
        ok(json!(["l1", ["a"]])),
        ok(json!(["a", "b"])),
        ok(json!(["b", "a"])),
        ok(json!(2)),
        ok(json!(["a", "1", "b", "2"])),
    ]);
    let client = auth_client(&mock);

    assert_eq!(client.lpush("l", [1, 2]).await.unwrap(), json!(2));
    assert_eq!(client.lrange("l", 0, -1).await.unwrap(), json!([2, 1]));
    assert_eq!(
        client
            .lmpop(["l1", "l2"], LMPopDirection::Left, Some(1))
            .await
            .unwrap(),
        json!(["l1", ["a"]])
    );
    assert_eq!(client.smembers("s").await.unwrap(), json!(["a", "b"]));
    assert_eq!(
        client.srandmember("s", Some(2)).await.unwrap(),
        json!(["b", "a"])
    );
    assert_eq!(
        client
            .zadd(
                "z",
                [(1, "a"), (2, "b")],
                ZAddOptions {
                    nx: true,
                    ch: true,
                    ..ZAddOptions::default()
                }
            )
            .await
            .unwrap(),
        json!(2)
    );
    // WITHSCORES stays a flat member/score array; the client adds no map layer.
    assert_eq!(
        client
            .zrange(
                "z",
                0,
                -1,
                ZRangeOptions {
                    with_scores: true,
                    ..ZRangeOptions::default()
                }
            )
            .await
            .unwrap(),
        json!(["a", 1, "b", 2])
    );

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["LPUSH", "l", 1, 2]).to_string(),
            json!(["LRANGE", "l", 0, -1]).to_string(),
            json!(["LMPOP", 2, "l1", "l2", "LEFT", "COUNT", 1]).to_string(),
            json!(["SMEMBERS", "s"]).to_string(),
            json!(["SRANDMEMBER", "s", 2]).to_string(),
            json!(["ZADD", "z", "NX", "CH", 1, "a", 2, "b"]).to_string(),
            json!(["ZRANGE", "z", 0, -1, "WITHSCORES"]).to_string(),
        ]
    );
}

#[tokio::test]
async fn stream_family_shapes() {
    let mock = start(vec![
        ok(json!("1-0")),
        ok(json!([["1-0", ["f", "v"]]])),
        ok(json!([["s", [["2-0", ["f", "w"]]]]])),
    ]);
    let client = auth_client(&mock);

    assert_eq!(
        client
            .xadd("s", "*", [("f", "v")], XAddOptions::default())
            .await
            .unwrap(),
        json!("1-0")
    );
    assert_eq!(
        client.xrange("s", "-", "+", Some(1)).await.unwrap(),
        json!({ "1-0": { "f": "v" } })
    );
    assert_eq!(
        client
            .xread(
                [("s", "$")],
                XReadOptions {
                    count: Some(1),
                    ..XReadOptions::default()
                },
            )
            .await
            .unwrap(),
        json!([["s", [["2-0", ["f", "w"]]]]])
    );

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["XADD", "s", "*", "f", "v"]).to_string(),
            json!(["XRANGE", "s", "-", "+", "COUNT", 1]).to_string(),
            json!(["XREAD", "COUNT", 1, "STREAMS", "s", "$"]).to_string(),
        ]
    );
}

#[tokio::test]
async fn json_path_commands_and_default_path() {
    let mock = start(vec![ok(json!("OK")), ok(json!("[1,2,3]")), ok(json!(3))]);
    let client = auth_client(&mock);

    assert_eq!(
        client
            .json_set("j", "$", json!({ "a": 1 }), Some(JsonSetCondition::Nx),)
            .await
            .unwrap(),
        json!("OK")
    );
    assert_eq!(
        client
            .json_get("j", JsonGetOptions::default(), ["$"])
            .await
            .unwrap(),
        json!([1, 2, 3])
    );
    assert_eq!(client.json_arrlen("j", None).await.unwrap(), json!(3));

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["JSON.SET", "j", "$", "{\"a\":1}", "NX"]).to_string(),
            json!(["JSON.GET", "j", "$"]).to_string(),
            json!(["JSON.ARRLEN", "j", "$"]).to_string(),
        ]
    );
}

#[tokio::test]
async fn search_create_order_and_query_deserialization() {
    let mock = start(vec![
        ok(json!("OK")),
        ok(json!([
            ["doc:1", "0.5", [["$", { "title": "A" }]]],
            ["doc:2", 1, [["title", "B"]]],
        ])),
    ]);
    let client = auth_client(&mock);

    let params = CreateIndexParams {
        prefix: Some(vec!["doc:".to_owned()]),
        exists_ok: true,
        ..CreateIndexParams::new("idx", "json", json!({ "title": "TEXT", "year": "U64" }))
    };
    let index = client.search().create_index(&params).await.unwrap();
    let options = QueryOptions {
        filter: Some(json!({ "year": { "$gt": 2000 } })),
        limit: Some(2),
        select: Some(vec!["title".to_owned()]),
        ..QueryOptions::default()
    };
    let hits = index.query(Some(&options)).await.unwrap();

    assert_eq!(
        hits,
        json!([
            { "key": "doc:1", "score": 0.5, "data": { "title": "A" } },
            { "key": "doc:2", "score": 1, "data": { "title": "B" } },
        ])
    );
    assert_eq!(
        mock.bodies(),
        vec![
            json!([
                "SEARCH.CREATE",
                "idx",
                "EXISTSOK",
                "ON",
                "JSON",
                "PREFIX",
                "1",
                "doc:",
                "SCHEMA",
                "title",
                "TEXT",
                "year",
                "U64",
            ])
            .to_string(),
            json!([
                "SEARCH.QUERY",
                "idx",
                "{\"year\":{\"$gt\":2000}}",
                "LIMIT",
                "2",
                "SELECT",
                "1",
                "title",
            ])
            .to_string(),
        ]
    );
}

#[tokio::test]
async fn vector_create_add_and_undefined_metric() {
    let mock = start(vec![ok(json!("OK")), ok(json!(1)), ok(json!([]))]);
    let client = auth_client(&mock);

    assert_eq!(
        client
            .vector()
            .create_index("vec", VectorCreateOptions::new(3, "cosine").exists_ok())
            .await
            .unwrap(),
        json!("OK")
    );
    assert_eq!(
        client
            .vector()
            .index("vec")
            .add("a", VectorInput::Values(vec![1.0, 2.5, 3.0]))
            .await
            .unwrap(),
        json!(1)
    );
    assert_eq!(
        client.vector().index("vec").info().await.unwrap(),
        json!({ "dimension": null, "metric": "UNDEFINED" })
    );

    assert_eq!(
        mock.bodies(),
        vec![
            json!([
                "VECTOR.CREATE",
                "vec",
                "DIM",
                3,
                "METRIC",
                "COSINE",
                "EXISTSOK",
            ])
            .to_string(),
            json!(["VECTOR.ADD", "vec", "a", "VALUES", 3, 1, 2.5, 3]).to_string(),
            json!(["VECTOR.INFO", "vec"]).to_string(),
        ]
    );
}

#[tokio::test]
async fn function_list_and_call_wire() {
    let mock = start(vec![
        ok(json!([[
            "library_name",
            "lib",
            "engine",
            "LUA",
            "functions",
            [["name", "f1", "description", "desc", "flags", ["no-writes"]]],
            "library_code",
            "local function f1() end",
        ]])),
        ok(json!("OK")),
    ]);
    let client = auth_client(&mock);

    assert_eq!(
        client
            .functions()
            .list(Some(json!("lib")), true)
            .await
            .unwrap(),
        json!([{
            "libraryName": "lib",
            "engine": "LUA",
            "functions": [{ "name": "f1", "description": "desc", "flags": ["no-writes"] }],
            "libraryCode": "local function f1() end",
        }])
    );
    assert_eq!(
        client
            .functions()
            .call("f1", [json!("k1")], vec![json!("a"), json!(1)])
            .await
            .unwrap(),
        json!("OK")
    );

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["FUNCTION", "LIST", "LIBRARYNAME", "lib", "WITHCODE"]).to_string(),
            json!(["FCALL", "f1", 1, "k1", "a", 1]).to_string(),
        ]
    );
}

#[tokio::test]
async fn evalsha_noscript_falls_back_to_eval() {
    let mock = start(vec![
        fail("NOSCRIPT No matching script"),
        fail("NOSCRIPT No matching script"),
        ok(json!(1)),
    ]);
    let client = auth_client(&mock);
    let script = client.create_script("return 1");

    let direct = client
        .evalsha(script.sha1(), vec![json!("k")], vec![json!("v")])
        .await
        .unwrap_err();
    assert_eq!(direct.text(), "NOSCRIPT No matching script");
    assert_eq!(
        script
            .exec(&client, vec![json!("k")], vec![json!("v")])
            .await
            .unwrap(),
        json!(1)
    );

    assert_eq!(
        mock.bodies(),
        vec![
            json!(["EVALSHA", script.sha1(), 1, "k", "v"]).to_string(),
            json!(["EVALSHA", script.sha1(), 1, "k", "v"]).to_string(),
            json!(["EVAL", "return 1", 1, "k", "v"]).to_string(),
        ]
    );
}

#[tokio::test]
async fn auto_pipeline_sends_one_request() {
    let mock = start(vec![Reply::Json(
        200,
        json!({ "result": [{ "result": "1" }, { "result": "2" }] }).to_string(),
    )]);
    let client = client_with(&mock, RetryConfig::Disabled, true);

    let (first, second) = tokio::join!(client.get("a"), client.get("b"));

    assert_eq!(first.unwrap(), json!(1));
    assert_eq!(second.unwrap(), json!(2));
    assert_eq!(
        mock.bodies(),
        vec![json!([["GET", "a"], ["GET", "b"]]).to_string()]
    );
    assert_eq!(mock.paths(), vec!["/pipeline".to_owned()]);
    assert_eq!(mock.content_types(), vec!["application/json".to_owned()]);
}

#[tokio::test]
async fn subscribe_streams_events_over_event_stream() {
    let mock = start(vec![Reply::Sse(vec!["message,news,hello".to_owned()])]);
    let client = auth_client(&mock);
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = seen.clone();

    let subscriber = client.subscribe(["news"]);
    subscriber.on("message:news", move |value| {
        sink.lock().unwrap().push(value);
    });
    let started = subscriber.start().await.unwrap();
    assert_eq!(started, json!(1));

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        seen.lock().unwrap().clone(),
        vec![json!({ "channel": "news", "message": "hello" })]
    );
    assert_eq!(mock.paths(), vec!["/subscribe/news".to_owned()]);
    assert_eq!(mock.accepts(), vec!["text/event-stream".to_owned()]);
    assert_eq!(mock.bodies(), vec!["[]".to_owned()]);
}

#[tokio::test]
async fn server_error_is_not_retried() {
    let mock = start(vec![
        Reply::Json(500, json!({ "error": "boom" }).to_string()),
        ok(json!("unused")),
    ]);
    let client = retry_client(&mock);

    let error = client.get("k").await.unwrap_err();

    assert_eq!(error.text(), r#"boom, command was: ["GET","k"]"#);
    assert_eq!(mock.bodies(), vec![json!(["GET", "k"]).to_string()]);
}

#[tokio::test]
async fn connection_hang_up_is_retried() {
    let mock = start(vec![Reply::HangUp, ok(json!("1"))]);
    let client = retry_client(&mock);

    assert_eq!(client.get("k").await.unwrap(), json!(1));
    assert_eq!(
        mock.bodies(),
        vec![
            json!(["GET", "k"]).to_string(),
            json!(["GET", "k"]).to_string(),
        ]
    );
}
