// Real end-to-end test: a hand-rolled HTTP/1.1 server on 127.0.0.1 that records
// the exact wire bytes the crate sends, plus a custom `Requester` transport.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use walsy_cache::{
    HttpClient, HttpClientConfig, Request, Requester, Response, ResponseEncoding, RetryConfig,
    Walsy, WalsyError, WalsyOptions,
};

type Reply = (u16, String);
type Responder = Arc<dyn Fn(usize, &str, &str) -> Option<Reply> + Send + Sync>;

struct Server {
    base: String,
    requests: Arc<Mutex<Vec<(String, String)>>>,
}

impl Server {
    async fn start(respond: Responder) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let requests: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let count = Arc::new(AtomicUsize::new(0));
        let seen = requests.clone();

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    continue;
                };
                let (seen, count, respond) = (seen.clone(), count.clone(), respond.clone());
                tokio::spawn(async move { handle_conn(stream, seen, count, respond).await });
            }
        });

        Self {
            base: format!("http://{addr}"),
            requests,
        }
    }

    fn bodies(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| body.clone())
            .collect()
    }

    fn paths(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(path, _)| path.clone())
            .collect()
    }
}

fn header(head: &str, name: &str) -> Option<String> {
    head.lines()
        .find_map(|line| {
            line.split_once(':')
                .filter(|(k, _)| k.eq_ignore_ascii_case(name))
        })
        .map(|(_, v)| v.trim().to_owned())
}

async fn handle_conn(
    mut stream: TcpStream,
    requests: Arc<Mutex<Vec<(String, String)>>>,
    count: Arc<AtomicUsize>,
    respond: Responder,
) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let (head_end, content_length) = loop {
        if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&buf[..end]).into_owned();
            let len = header(&head, "content-length")
                .and_then(|v| v.parse::<usize>().ok())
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

    let index = count.fetch_add(1, Ordering::SeqCst);
    requests.lock().unwrap().push((path.clone(), body.clone()));

    let Some((status, reply)) = respond(index, &path, &body) else {
        // Close without a response so the client sees a transport error.
        drop(stream);
        return;
    };

    let reason = if status == 200 {
        "OK"
    } else {
        "Internal Server Error"
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",
        reply.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

fn ok(result: Value) -> Reply {
    (200, json!({ "result": result }).to_string())
}

/// A real wire client: HTTP POST of the crate's `Request::body` to the test
/// server, then the `{result, error}` envelope back.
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

fn unbatched() -> WalsyOptions {
    WalsyOptions {
        enable_auto_pipelining: false,
        ..WalsyOptions::default()
    }
}

fn batched_client(server: &Server) -> Walsy {
    Walsy::new(
        Arc::new(Wire {
            base: server.base.clone(),
            http: reqwest::Client::new(),
        }),
        WalsyOptions::default(),
    )
}

fn wire_client(server: &Server) -> Walsy {
    Walsy::new(
        Arc::new(Wire {
            base: server.base.clone(),
            http: reqwest::Client::new(),
        }),
        unbatched(),
    )
}

fn http_client(server: &Server, retry: RetryConfig, encoding: ResponseEncoding) -> Walsy {
    let client = HttpClient::new(HttpClientConfig {
        base_url: server.base.clone(),
        headers: Vec::new(),
        retry,
        response_encoding: encoding,
        read_your_writes: false,
        keep_alive: false,
        timeout: None,
    })
    .unwrap();
    Walsy::new(Arc::new(client), unbatched())
}

fn fast_retry(retries: u32) -> RetryConfig {
    RetryConfig::Custom {
        retries,
        backoff: Arc::new(|_| 0),
    }
}

#[tokio::test]
async fn single_command_round_trip_bytes() {
    let server = Server::start(Arc::new(|_, _, _| Some(ok(json!("OK"))))).await;
    let client = wire_client(&server);

    let value = client.set("k", "v", Default::default()).await.unwrap();
    assert_eq!(value, json!("OK"));

    assert_eq!(server.paths(), vec!["/".to_owned()]);
    assert_eq!(server.bodies(), vec![r#"["SET","k","v"]"#.to_owned()]);
}

#[tokio::test]
async fn explicit_pipeline_sends_one_batched_body() {
    let server = Server::start(Arc::new(|_, _, _| {
        Some(ok(
            json!([{ "result": 1 }, { "result": 2 }, { "result": 3 }]),
        ))
    }))
    .await;
    let client = wire_client(&server);

    let mut pipeline = client.pipeline();
    pipeline.incr("a").incr("b").incr("c");
    let results = pipeline.exec().await.unwrap();
    assert_eq!(results, vec![json!(1), json!(2), json!(3)]);

    assert_eq!(server.paths(), vec!["/pipeline".to_owned()]);
    assert_eq!(
        server.bodies(),
        vec![r#"[["INCR","a"],["INCR","b"],["INCR","c"]]"#.to_owned()]
    );
}

#[tokio::test]
async fn auto_pipeline_batches_concurrent_commands() {
    let server = Server::start(Arc::new(|_, _, _| {
        Some(ok(
            json!([{ "result": "va" }, { "result": "vb" }, { "result": "vc" }]),
        ))
    }))
    .await;
    let client = batched_client(&server);

    let (a, b, c) = tokio::join!(client.get("a"), client.get("b"), client.get("c"));
    assert_eq!(a.unwrap(), json!("va"));
    assert_eq!(b.unwrap(), json!("vb"));
    assert_eq!(c.unwrap(), json!("vc"));

    let bodies = server.bodies();
    assert!(
        bodies.len() < 3,
        "expected fewer requests than commands, got {}",
        bodies.len()
    );
    let batched: Value = serde_json::from_str(&bodies[0]).unwrap();
    assert_eq!(
        batched,
        json!([["GET", "a"], ["GET", "b"], ["GET", "c"]]),
        "commands must stay in submission order"
    );
}

#[tokio::test]
async fn retries_after_transport_error() {
    let closes = Arc::new(AtomicUsize::new(0));
    let server = {
        let closes = closes.clone();
        Server::start(Arc::new(move |index, _, _| {
            if index == 0 && closes.fetch_add(1, Ordering::SeqCst) == 0 {
                None // read the request, close without responding
            } else {
                Some(ok(json!("OK")))
            }
        }))
        .await
    };
    let client = http_client(&server, fast_retry(2), ResponseEncoding::Plain);

    let value = client.set("k", "v", Default::default()).await.unwrap();
    assert_eq!(value, json!("OK"));
    assert_eq!(server.bodies().len(), 2, "expected exactly one retry");
}

#[tokio::test]
async fn error_envelope_maps_to_walsy_error() {
    let server = Server::start(Arc::new(|_, _, _| {
        Some((200, json!({ "error": "ERR boom" }).to_string()))
    }))
    .await;
    let client = wire_client(&server);

    let error = client.get("k").await.unwrap_err();
    assert_eq!(error.text(), "ERR boom");
    assert!(matches!(error, WalsyError::Message(_)));
}

#[tokio::test]
async fn http_500_error_text_includes_command() {
    let server = Server::start(Arc::new(|_, _, _| {
        Some((500, json!({ "error": "ERR boom" }).to_string()))
    }))
    .await;
    let client = http_client(&server, fast_retry(2), ResponseEncoding::Plain);

    let error = client.set("k", "v", Default::default()).await.unwrap_err();
    // Observed behavior: the server error is suffixed with the command body.
    assert_eq!(error.text(), r#"ERR boom, command was: ["SET","k","v"]"#);
}

#[tokio::test]
async fn server_error_status_is_not_retried() {
    // Only transport failures are retried; a non-2xx response is raised directly.
    let server = Server::start(Arc::new(|index, _, _| {
        if index == 0 {
            Some((500, json!({ "error": "ERR try again" }).to_string()))
        } else {
            Some(ok(json!("OK")))
        }
    }))
    .await;
    let client = http_client(&server, fast_retry(2), ResponseEncoding::Plain);

    let error = client.set("k", "v", Default::default()).await.unwrap_err();
    assert_eq!(
        error.text(),
        r#"ERR try again, command was: ["SET","k","v"]"#
    );
    assert_eq!(server.bodies().len(), 1);
}

#[tokio::test]
async fn base64_response_is_decoded() {
    let encoded = "aGVsbG8="; // "hello"
    let server = {
        let encoded = encoded.to_owned();
        Server::start(Arc::new(move |_, _, _| {
            Some((200, json!({ "result": encoded.clone() }).to_string()))
        }))
        .await
    };
    let client = http_client(&server, RetryConfig::Disabled, ResponseEncoding::Base64);

    let value = client.get("k").await.unwrap();
    assert_eq!(value, json!("hello"));
}

#[tokio::test]
async fn auto_pipeline_flushes_write_and_read_lanes_in_one_tick() {
    let server = Server::start(Arc::new(|_, _, body| {
        if body.contains("SET") {
            Some(ok(json!([{ "result": "OK" }])))
        } else {
            Some(ok(json!([{ "result": "v" }])))
        }
    }))
    .await;
    let client = batched_client(&server);

    let (written, read) = tokio::join!(client.set("k", "v", Default::default()), client.get("k"));
    assert_eq!(written.unwrap(), json!("OK"));
    assert_eq!(read.unwrap(), json!("v"));

    let bodies = server.bodies();
    assert_eq!(
        bodies.len(),
        2,
        "expected one write request and one read request, got {bodies:?}"
    );
    assert!(
        bodies.iter().any(|body| body.contains("SET")),
        "expected a write body, got {bodies:?}"
    );
    assert!(
        bodies.iter().any(|body| body.contains("GET")),
        "expected a read body, got {bodies:?}"
    );
}

#[tokio::test]
async fn pipeline_error_returns_one_result_per_command() {
    let server = Server::start(Arc::new(|_, _, _| Some(ok(json!({ "error": "ERR boom" }))))).await;
    let client = wire_client(&server);
    let mut pipeline = client.pipeline();
    pipeline.incr("a").incr("b");

    let results = pipeline.exec_keep_errors().await;
    assert_eq!(results.len(), 2, "one result per command, got {results:?}");
    assert!(results.iter().all(|result| result.is_err()));
}
