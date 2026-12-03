// End-to-end test of the real reqwest client against a hand-rolled mock
// server on a spawned thread. It records the exact bytes that reach the socket.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use walsy_cache::{
    HttpClient, HttpClientConfig, ResponseEncoding, RetryConfig, Walsy, WalsyError, WalsyOptions,
};

enum Reply {
    Json(u16, String),
    HangUp,
    Silence,
}

struct Mock {
    addr: SocketAddr,
    bodies: Arc<Mutex<Vec<String>>>,
    auths: Arc<Mutex<Vec<String>>>,
}

impl Mock {
    fn bodies(&self) -> Vec<String> {
        self.bodies.lock().unwrap().clone()
    }

    fn auths(&self) -> Vec<String> {
        self.auths.lock().unwrap().clone()
    }
}

/// Accepts exactly one connection per reply, then the thread ends.
fn start(replies: Vec<Reply>) -> Mock {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let auths = Arc::new(Mutex::new(Vec::new()));
    let seen_bodies = bodies.clone();
    let seen_auths = auths.clone();

    std::thread::spawn(move || {
        for reply in replies {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let Ok((body, auth)) = read_request(&mut stream) else {
                return;
            };
            seen_bodies.lock().unwrap().push(body);
            seen_auths.lock().unwrap().push(auth);
            match reply {
                Reply::HangUp => {
                    drop(stream);
                }
                Reply::Silence => {
                    // Hold the connection open without ever replying.
                    std::thread::sleep(Duration::from_secs(2));
                    drop(stream);
                }
                Reply::Json(status, payload) => write_reply(&mut stream, status, &payload),
            }
        }
    });

    Mock {
        addr,
        bodies,
        auths,
    }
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

fn read_request(stream: &mut TcpStream) -> std::io::Result<(String, String)> {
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
                let auth = header(&head, "authorization").unwrap_or_default();
                return Ok((body, auth));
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
    let reason = match status {
        200 => "OK",
        _ => "Internal Server Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Both);
}

fn client(mock: &Mock, retry: RetryConfig, timeout: Option<Duration>) -> Walsy {
    let http = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{}", mock.addr),
        headers: vec![("Authorization".into(), "Bearer secret".into())],
        retry,
        response_encoding: ResponseEncoding::Plain,
        read_your_writes: false,
        keep_alive: false,
        timeout,
    })
    .unwrap();
    Walsy::new(
        Arc::new(http),
        WalsyOptions {
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        },
    )
}

#[tokio::test]
async fn command_returns_string_reply() {
    let mock = start(vec![Reply::Json(
        200,
        json!({ "result": "value" }).to_string(),
    )]);
    let client = client(&mock, RetryConfig::Disabled, None);

    let value = client.get("k").await.unwrap();
    assert_eq!(value, json!("value"));
    assert_eq!(mock.bodies(), vec![r#"["GET","k"]"#.to_owned()]);
    assert_eq!(mock.auths(), vec!["Bearer secret".to_owned()]);
}

#[tokio::test]
async fn command_returns_numeric_reply() {
    let mock = start(vec![Reply::Json(
        200,
        json!({ "result": "42" }).to_string(),
    )]);
    let client = client(&mock, RetryConfig::Disabled, None);

    let value = client.incr("n").await.unwrap();
    assert_eq!(value, json!(42));
    assert_eq!(mock.bodies(), vec![r#"["INCR","n"]"#.to_owned()]);
    assert_eq!(mock.auths(), vec!["Bearer secret".to_owned()]);
}

#[tokio::test]
async fn error_reply_surfaces_as_walsy_error() {
    let mock = start(vec![Reply::Json(
        200,
        json!({ "error": "boom" }).to_string(),
    )]);
    let client = client(&mock, RetryConfig::Disabled, None);

    let error = client.get("k").await.unwrap_err();
    assert!(matches!(error, WalsyError::Message(_)));
    assert_eq!(error.text(), "boom");
    assert_eq!(mock.bodies(), vec![r#"["GET","k"]"#.to_owned()]);
}

// Pins the real boundary: `handle_response` returns on any HTTP response, so a
// 5xx fails at once and is never retried, even with retries configured.
#[tokio::test]
async fn http_error_is_not_retried() {
    let mock = start(vec![
        Reply::Json(500, json!({ "error": "boom" }).to_string()),
        Reply::Json(200, json!({ "result": "unused" }).to_string()),
    ]);
    let retry = RetryConfig::Custom {
        retries: 1,
        backoff: Arc::new(|_| 0),
    };
    let client = client(&mock, retry, None);

    let error = client.get("k").await.unwrap_err();
    assert_eq!(error.text(), r#"boom, command was: ["GET","k"]"#);
    assert_eq!(mock.bodies(), vec![r#"["GET","k"]"#.to_owned()]);
}

#[tokio::test]
async fn network_failure_is_retried_then_succeeds() {
    let mock = start(vec![
        Reply::HangUp,
        Reply::Json(200, json!({ "result": "1" }).to_string()),
    ]);
    let retry = RetryConfig::Custom {
        retries: 1,
        backoff: Arc::new(|_| 0),
    };
    let client = client(&mock, retry, None);

    let value = client.get("k").await.unwrap();
    assert_eq!(value, json!(1));
    assert_eq!(
        mock.bodies(),
        vec![r#"["GET","k"]"#.to_owned(), r#"["GET","k"]"#.to_owned()]
    );
    assert_eq!(
        mock.auths(),
        vec!["Bearer secret".to_owned(), "Bearer secret".to_owned()]
    );
}

#[tokio::test]
async fn request_timeout_returns_walsy_error() {
    let mock = start(vec![Reply::Silence]);
    let client = client(
        &mock,
        RetryConfig::Disabled,
        Some(Duration::from_millis(100)),
    );

    let error = client.get("k").await.unwrap_err();
    assert!(matches!(error, WalsyError::Message(_)), "got {error:?}");
}
