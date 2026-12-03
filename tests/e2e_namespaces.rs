// End-to-end tests for the namespace APIs: a mock HTTP/1.1 server on 127.0.0.1
// records the exact JSON body each command sends, and replies with a canned
// `{result}` envelope.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use walsy_cache::{
    AggregateOptions, ArGrepOptions, ArInfoOptions, JsonGetOptions, JsonSetCondition, QueryOptions,
    Request, Requester, Response, Walsy, WalsyError, WalsyOptions,
};

type Replier = Arc<dyn Fn(&str, &str) -> String + Send + Sync>;

struct Server {
    base: String,
    requests: Arc<Mutex<Vec<(String, String)>>>,
}

impl Server {
    async fn start(reply: impl Fn(&str, &str) -> String + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let seen = requests.clone();
        let reply: Replier = Arc::new(reply);

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let (seen, reply) = (seen.clone(), reply.clone());
                tokio::spawn(async move { handle_conn(stream, seen, reply).await });
            }
        });

        Self {
            base: format!("http://{addr}"),
            requests,
        }
    }

    /// The recorded request body at `index`, parsed.
    fn body(&self, index: usize) -> Value {
        let raw = self.requests.lock().unwrap()[index].1.clone();
        serde_json::from_str(&raw).unwrap_or_else(|error| panic!("bad body {raw:?}: {error}"))
    }

    fn bodies(&self) -> Vec<Value> {
        let raw: Vec<String> = self
            .requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| body.clone())
            .collect();
        raw.iter()
            .map(|body| serde_json::from_str(body).unwrap_or(Value::Null))
            .collect()
    }
}

fn header(head: &str, name: &str) -> Option<String> {
    head.lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(key, _)| key.eq_ignore_ascii_case(name))
        })
        .map(|(_, value)| value.trim().to_owned())
}

async fn handle_conn(
    mut stream: TcpStream,
    requests: Arc<Mutex<Vec<(String, String)>>>,
    reply: Replier,
) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let (head_end, content_length) = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).into_owned();
            let len = header(&head, "content-length")
                .and_then(|value| value.parse::<usize>().ok())
                .unwrap_or(0);
            if buf.len() >= end + 4 + len {
                break (end, len);
            }
        }
        let Ok(n) = stream.read(&mut chunk).await else {
            return;
        };
        if n == 0 {
            return;
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let body =
        String::from_utf8_lossy(&buf[head_end + 4..head_end + 4 + content_length]).into_owned();
    let path = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or("/")
        .to_owned();

    requests.lock().unwrap().push((path.clone(), body.clone()));

    let payload = reply(&path, &body);
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

/// Posts the command body to the mock server and reads the `{result, error}`
/// envelope back.
struct Wire {
    base: String,
    http: reqwest::Client,
}

#[async_trait]
impl Requester for Wire {
    async fn request(&self, req: Request) -> Result<Response, WalsyError> {
        let mut url = self.base.clone();
        for segment in req.path.as_deref().unwrap_or(&[]) {
            url.push('/');
            url.push_str(segment);
        }
        let text = self
            .http
            .post(&url)
            .header("content-type", "application/json")
            .body(req.body.to_string())
            .send()
            .await
            .map_err(|error| WalsyError::message(error.to_string()))?
            .text()
            .await
            .map_err(|error| WalsyError::message(error.to_string()))?;
        let value: Value = serde_json::from_str(&text).map_err(WalsyError::from)?;
        Ok(Response {
            result: value.get("result").cloned(),
            error: value
                .get("error")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }
}

fn client(server: &Server) -> Walsy {
    Walsy::new(
        Arc::new(Wire {
            base: server.base.clone(),
            http: reqwest::Client::new(),
        }),
        WalsyOptions {
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        },
    )
}

fn envelope(result: Value) -> String {
    json!({ "result": result }).to_string()
}

#[tokio::test]
async fn json_set_and_get_bodies() {
    let server = Server::start(|_, body| {
        if body.contains("JSON.SET") {
            envelope(json!("OK"))
        } else {
            envelope(json!([json!("{\"a\":1}"), "null"]))
        }
    })
    .await;
    let client = client(&server);

    let written = client
        .json()
        .set(
            "doc",
            "$.nested",
            json!({ "b": 1 }),
            Some(JsonSetCondition::Nx),
        )
        .await
        .unwrap();
    assert_eq!(written, json!("OK"));

    let read = client
        .json()
        .get("doc", JsonGetOptions::default(), vec!["$.a", "$.b"])
        .await
        .unwrap();

    assert_eq!(
        server.body(0),
        json!(["JSON.SET", "doc", "$.nested", "{\"b\":1}", "NX"])
    );
    assert_eq!(server.body(1), json!(["JSON.GET", "doc", "$.a", "$.b"]));

    let elements = read.as_array().expect("reply is an array");
    assert_eq!(elements.len(), 2);
    assert_eq!(elements[0], json!({ "a": 1 }));
    assert!(elements[1].is_null(), "expected null, got {}", elements[1]);
}

#[tokio::test]
async fn array_commands_bodies() {
    let server = Server::start(|_, body| {
        if body.contains("ARCOUNT") {
            envelope(json!(2))
        } else if body.contains("ARLEN") {
            envelope(json!("3"))
        } else {
            envelope(json!("v1"))
        }
    })
    .await;
    let client = client(&server);

    let count = client.array().count("arr").await.unwrap();
    let len = client.array().len("arr").await.unwrap();
    let first = client.array().get("arr", vec![0]).await.unwrap();
    let single = client.arget("arr", 1).await.unwrap();

    assert_eq!(count, json!(2));
    assert_eq!(len, json!("3"));
    assert_eq!(first, json!("v1"));
    assert_eq!(single, json!("v1"));

    assert_eq!(server.body(0), json!(["ARCOUNT", "arr"]));
    assert_eq!(server.body(1), json!(["ARLEN", "arr"]));
    assert_eq!(server.body(2), json!(["ARGET", "arr", 0]));
    assert_eq!(server.body(3), json!(["ARGET", "arr", 1]));
}

#[tokio::test]
async fn search_query_body_and_reply() {
    let server = Server::start(|_, body| {
        if body.contains("SEARCH.QUERY") {
            envelope(json!([["doc:1", "1.5", [["title", "hi"]]]]))
        } else {
            envelope(json!(["total", 2, "avg_price", ["avg", "2.5"]]))
        }
    })
    .await;
    let client = client(&server);
    let index = client.search().index("idx");

    let options = QueryOptions {
        filter: Some(json!({ "year": { "$gt": 2020 } })),
        limit: Some(5),
        select: Some(vec!["title".to_owned()]),
        ..QueryOptions::default()
    };
    let documents = index.query(Some(&options)).await.unwrap();

    let aggregate = index
        .aggregate(&AggregateOptions {
            filter: Some(json!({})),
            aggregations: json!([{ "avg": { "field": "price" } }]),
        })
        .await
        .unwrap();

    assert_eq!(
        server.body(0),
        json!([
            "SEARCH.QUERY",
            "idx",
            "{\"year\":{\"$gt\":2020}}",
            "LIMIT",
            "5",
            "SELECT",
            "1",
            "title"
        ])
    );
    assert_eq!(
        server.body(1),
        json!([
            "SEARCH.AGGREGATE",
            "idx",
            "{}",
            "[{\"avg\":{\"field\":\"price\"}}]"
        ])
    );

    let hits = documents.as_array().expect("documents are an array");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0]["key"], json!("doc:1"));
    assert_eq!(hits[0]["score"], json!(1.5));
    assert!(hits[0]["score"].is_number(), "score must be a number");
    assert_eq!(hits[0]["data"], json!({ "title": "hi" }));

    assert!(
        aggregate["total"].is_number(),
        "total must be a number, got {}",
        aggregate["total"]
    );
    assert_eq!(aggregate["total"], json!(2));
    assert!(
        aggregate["avg_price"]["avg"].is_number(),
        "avg must be a number, got {}",
        aggregate["avg_price"]["avg"]
    );
    assert_eq!(aggregate["avg_price"]["avg"], json!(2.5));
}

#[tokio::test]
async fn vector_upsert_and_query_bodies() {
    let server = Server::start(|_, body| {
        if body.contains("VECTOR.QUERY") {
            envelope(json!([["a", "1"], ["b", "0.25"]]))
        } else if body.contains("VECTOR.ADD") {
            envelope(json!(1))
        } else {
            envelope(json!(["1", "0.5"]))
        }
    })
    .await;
    let client = client(&server);
    let vectors = client.vector();
    let index = vectors.index("vectors");

    let added = index.add("a", [1.0f32, 0.5]).await.unwrap();
    let nearest = index
        .query([1.0f32, 0.0], 2, Some("fast".to_owned()))
        .await
        .unwrap();
    let stored = index.get("a").await.unwrap();

    assert_eq!(added, json!(1));
    assert_eq!(
        server.body(0),
        json!(["VECTOR.ADD", "vectors", "a", "VALUES", 2, 1.0, 0.5])
    );
    assert_eq!(
        server.body(1),
        json!([
            "VECTOR.QUERY",
            "vectors",
            "TOPK",
            2,
            "PROFILE",
            "FAST",
            "VALUES",
            2,
            1.0,
            0.0
        ])
    );
    assert_eq!(server.body(2), json!(["VECTOR.GET", "vectors", "a"]));

    assert_eq!(
        nearest,
        json!([
            { "id": "a", "score": 1 },
            { "id": "b", "score": 0.25 }
        ])
    );
    assert!(nearest[0]["score"].is_number());
    assert_eq!(stored, json!([1, 0.5]));
}

#[tokio::test]
async fn namespace_option_defaults() {
    let server = Server::start(|_, _| envelope(json!(null))).await;
    let client = client(&server);

    client
        .json()
        .get("k", JsonGetOptions::default(), vec!["$.a"])
        .await
        .unwrap();
    client.json().set("k", "$", json!("v"), None).await.unwrap();
    client.array().len("k").await.unwrap();
    client
        .argrep("k", 0, -1, ArGrepOptions::default())
        .await
        .unwrap();
    client.arinfo("k", ArInfoOptions::default()).await.unwrap();
    client
        .search()
        .index("idx")
        .query(Some(&QueryOptions::default()))
        .await
        .unwrap();

    assert_eq!(server.body(0), json!(["JSON.GET", "k", "$.a"]));
    assert_eq!(server.body(1), json!(["JSON.SET", "k", "$", "v"]));
    assert_eq!(server.body(2), json!(["ARLEN", "k"]));
    assert_eq!(server.body(3), json!(["ARGREP", "k", 0, -1]));
    assert_eq!(server.body(4), json!(["ARINFO", "k"]));
    assert_eq!(server.body(5), json!(["SEARCH.QUERY", "idx", "{}"]));

    // Default options must not leak placeholder tokens or false flags.
    for body in server.bodies() {
        let text = body.to_string();
        for token in [
            "INDENT",
            "NEWLINE",
            "SPACE",
            "NOCASE",
            "WITHVALUES",
            "LIMIT",
            "FULL",
        ] {
            assert!(!text.contains(token), "{token} leaked into {text}");
        }
        assert!(!text.contains("false"), "false leaked into {text}");
        assert!(!text.contains("\"\""), "empty option leaked into {text}");
    }
}
