// End-to-end script tests: a hand-rolled HTTP/1.1 mock server on 127.0.0.1
// records the exact JSON bodies the crate sends over a real socket.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use walsy_cache::{Request, Requester, Response, Walsy, WalsyError, WalsyOptions};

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

    fn raw_bodies(&self) -> Vec<String> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .map(|(_, body)| body.clone())
            .collect()
    }

    fn bodies(&self) -> Vec<Value> {
        self.raw_bodies()
            .iter()
            .map(|body| serde_json::from_str(body).unwrap())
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

/// A real wire client: HTTP POST of the crate's `Request::body` to the mock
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

fn wire_client(server: &Server) -> Walsy {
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

#[tokio::test]
async fn create_script_eval_sends_eval_with_keys_and_args() {
    let server = Server::start(Arc::new(|_, _, _| Some(ok(json!("ok"))))).await;
    let client = wire_client(&server);
    let handle = client.create_script("return 1");

    let value = handle
        .eval(&client, vec![json!("k1")], vec![json!("a1"), json!("a2")])
        .await
        .unwrap();

    assert_eq!(value, json!("ok"));
    assert_eq!(
        server.raw_bodies(),
        vec![r#"["EVAL","return 1",1,"k1","a1","a2"]"#.to_owned()]
    );
    assert_eq!(
        server.bodies(),
        vec![json!(["EVAL", "return 1", 1, "k1", "a1", "a2"])]
    );
}

#[tokio::test]
async fn evalsha_uses_the_digest_computed_locally() {
    let server = Server::start(Arc::new(|_, _, _| Some(ok(json!("ok"))))).await;
    let client = wire_client(&server);
    let handle = client.create_script("return 1");
    let sha = handle.sha1().to_owned();
    assert_eq!(sha, "e0e1f9fabfc9d4800c877a703b823ac0578ff8db");

    handle.evalsha(&client, vec![], vec![]).await.unwrap();
    handle.evalsha(&client, vec![], vec![]).await.unwrap();

    // No SCRIPT LOAD round trip: the digest is computed in process, like the reference handle.
    assert_eq!(
        server.bodies(),
        vec![json!(["EVALSHA", sha, 0]), json!(["EVALSHA", sha, 0]),]
    );
}

#[tokio::test]
async fn exec_falls_back_to_eval_on_noscript() {
    let server = Server::start(Arc::new(|_, _, body| {
        if body.contains("EVALSHA") {
            Some((
                200,
                json!({ "error": "NOSCRIPT No matching script" }).to_string(),
            ))
        } else {
            Some(ok(json!("ok")))
        }
    }))
    .await;
    let client = wire_client(&server);
    let handle = client.create_script("return 1");
    let sha = handle.sha1().to_owned();

    let value = handle
        .exec(&client, vec![json!("k")], vec![])
        .await
        .unwrap();

    assert_eq!(value, json!("ok"));
    let bodies = server.bodies();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], json!(["EVALSHA", sha, 1, "k"]));
    assert_eq!(bodies[1], json!(["EVAL", "return 1", 1, "k"]));
}

#[tokio::test]
async fn read_only_script_uses_eval_ro_tokens() {
    let server = Server::start(Arc::new(|_, _, _| Some(ok(json!("hi"))))).await;
    let client = wire_client(&server);
    let handle = client.create_script("return ARGV[1]");
    let sha = handle.sha1().to_owned();

    let value = handle
        .eval_ro(&client, vec![], vec![json!("hi")])
        .await
        .unwrap();
    assert_eq!(value, json!("hi"));

    let value = client
        .evalsha_ro(sha.clone(), vec![], vec![json!("hi")])
        .await
        .unwrap();
    assert_eq!(value, json!("hi"));

    assert_eq!(
        server.raw_bodies(),
        vec![
            r#"["EVAL_RO","return ARGV[1]",0,"hi"]"#.to_owned(),
            format!(r#"["EVALSHA_RO","{sha}",0,"hi"]"#),
        ]
    );
    assert_eq!(
        server.bodies(),
        vec![
            json!(["EVAL_RO", "return ARGV[1]", 0, "hi"]),
            json!(["EVALSHA_RO", sha, 0, "hi"]),
        ]
    );
}

#[tokio::test]
async fn script_exists_and_flush() {
    let server = Server::start(Arc::new(|_, _, body| {
        if body.contains("EXISTS") {
            Some(ok(json!([1, 0])))
        } else {
            Some(ok(json!("OK")))
        }
    }))
    .await;
    let client = wire_client(&server);

    let exists = client.script_exists(vec!["d1", "d2"]).await.unwrap();
    assert_eq!(exists, json!([1, 0]));
    assert_eq!(client.script_flush(None).await.unwrap(), json!("OK"));
    assert_eq!(
        client.script_flush(Some("SYNC".to_owned())).await.unwrap(),
        json!("OK")
    );

    assert_eq!(
        server.raw_bodies(),
        vec![
            r#"["SCRIPT","EXISTS","d1","d2"]"#.to_owned(),
            r#"["SCRIPT","FLUSH"]"#.to_owned(),
            r#"["SCRIPT","FLUSH","SYNC"]"#.to_owned(),
        ]
    );
    assert_eq!(
        server.bodies(),
        vec![
            json!(["SCRIPT", "EXISTS", "d1", "d2"]),
            json!(["SCRIPT", "FLUSH"]),
            json!(["SCRIPT", "FLUSH", "SYNC"]),
        ]
    );
}

#[tokio::test]
async fn read_only_handle_exec_falls_back_to_eval_ro() {
    let server = Server::start(Arc::new(|_, _, body| {
        if body.contains("EVALSHA_RO") {
            Some((
                200,
                json!({ "error": "NOSCRIPT No matching script" }).to_string(),
            ))
        } else {
            Some(ok(json!("ok")))
        }
    }))
    .await;
    let client = wire_client(&server);
    let handle = client.create_script_ro("return 1");
    let sha = handle.sha1().to_owned();

    let value = handle
        .exec(&client, vec![], vec![json!("a")])
        .await
        .unwrap();
    assert_eq!(value, json!("ok"));

    assert_eq!(
        server.bodies(),
        vec![
            json!(["EVALSHA_RO", sha, 0, "a"]),
            json!(["EVAL_RO", "return 1", 0, "a"]),
        ]
    );
}
