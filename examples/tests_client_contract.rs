#![allow(dead_code, unused_imports)]

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use walsy_cache::{HttpClient, HttpClientConfig, Request, Requester};

async fn bind() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    (listener, addr)
}

#[tokio::test]
async fn real_socket_case_insensitive_headers_and_304() {
    let (listener, addr) = bind().await;
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 1024];
        let _ = socket.read(&mut buffer).await;
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nEtAg: \"v1\"\r\nlAsT-mOdIfIeD: now\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            )
            .await
            .unwrap();
    });

    let client = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{addr}"),
        retry: walsy_cache::RetryConfig::Disabled,
        ..Default::default()
    })
    .unwrap();
    let response = client.get("/k", None).await.unwrap();
    assert_eq!(response.header("etag"), Some("\"v1\""));
    assert_eq!(response.header("last-modified"), Some("now"));
    assert_eq!(response.body, "ok");

    let (request_tx, mut request_rx) = tokio::sync::mpsc::unbounded_channel();
    let (listener, addr) = bind().await;
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 1024];
        let read = socket.read(&mut buffer).await.unwrap_or(0);
        let _ = request_tx.send(String::from_utf8_lossy(&buffer[..read]).into_owned());
        socket
            .write_all(b"HTTP/1.1 304 Not Modified\r\nEtAg: \"v1\"\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    });
    let client = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{addr}"),
        retry: walsy_cache::RetryConfig::Disabled,
        ..Default::default()
    })
    .unwrap();
    let etag = "\"v1\"";
    let response = client
        .get("/k", Some(vec![("if-none-match".into(), etag.into())]))
        .await
        .unwrap();
    assert_eq!(response.status, 304);
    assert_eq!(response.body, "");
    assert!(response.header("Content-Length").is_none());
    // The validator from the first response is sent back verbatim.
    let sent = request_rx.recv().await.unwrap();
    assert!(sent
        .to_lowercase()
        .contains(&format!("if-none-match: {etag}")));
}

#[tokio::test]
async fn real_socket_sse_pending_cr() {
    use walsy_cache::MessageHandler;

    let (listener, addr) = bind().await;
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 1024];
        let _ = socket.read(&mut buffer).await;
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        socket.write_all(b"data: one\r").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        socket.write_all(b"\ndata: two\r\n\r\n").await.unwrap();
    });

    let client = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{addr}"),
        retry: walsy_cache::RetryConfig::Disabled,
        ..Default::default()
    })
    .unwrap();

    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let on_message: MessageHandler = Arc::new(move |message| {
        let _ = sender.send(message);
    });
    let request = Request {
        body: json!(["SUBSCRIBE"]),
        path: None,
        // A case-insensitive media-type list with parameters still streams.
        headers: Some(vec![(
            "Accept".into(),
            "application/json, Text/Event-Stream ; charset=utf-8".into(),
        )]),
        on_message: Some(on_message),
        streaming: true,
        cancelled: None,
    };

    let response = client.request(request).await.unwrap();
    assert_eq!(response.result, Some(json!(1)));

    let first = tokio::time::timeout(Duration::from_secs(2), receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, "one\ntwo");
}

#[tokio::test]
async fn real_socket_truncated_error_body() {
    let padding = "x".repeat(500_000);
    let body = format!(r#"{{"error":"boom","padding":"{padding}"}}"#);
    let response_text = format!(
        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );

    let (listener, addr) = bind().await;
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut buffer = [0u8; 1024];
        let _ = socket.read(&mut buffer).await;
        socket.write_all(response_text.as_bytes()).await.unwrap();
    });

    let client = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{addr}"),
        retry: walsy_cache::RetryConfig::Disabled,
        ..Default::default()
    })
    .unwrap();

    let error = client.get("/k", None).await.unwrap_err();
    assert!(error.text().contains("500"));
    assert!(error.text().contains("boom"));
    assert!(error.text().chars().count() < 400);
}

#[tokio::test]
async fn real_socket_str_bytes_json_surface() {
    let (listener, addr) = bind().await;
    tokio::spawn(async move {
        for _ in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = [0u8; 4096];
            let _ = socket.read(&mut buffer).await;
            socket
                .write_all(
                    b"HTTP/1.1 201 Created\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        }
    });

    let client = HttpClient::new(HttpClientConfig {
        base_url: format!("http://{addr}"),
        retry: walsy_cache::RetryConfig::Disabled,
        ..Default::default()
    })
    .unwrap();

    let text_response = client.put("/k/text", "value", None).await.unwrap();
    assert_eq!(text_response.status, 201);

    let bytes: &[u8] = b"value";
    let bytes_response = client.put("/k/bytes", bytes, None).await.unwrap();
    assert_eq!(bytes_response.status, 201);

    let json_response = client
        .put("/k/json", json!({"value": 1}), None)
        .await
        .unwrap();
    assert_eq!(json_response.status, 201);
}

// The tests are the point of this example; a main keeps `cargo run --example` usable.
fn main() {}
