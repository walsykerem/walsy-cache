// Real end-to-end test for the SSE subscription path: a hand-rolled HTTP/1.1
// server that answers a subscribe request with an event stream.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use walsy_cache::{HttpClient, HttpClientConfig, Subscriber, Walsy, WalsyOptions};

async fn sse_server(events: Vec<&'static str>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let mut buf = Vec::new();
        let mut chunk = [0u8; 4096];
        while stream.read(&mut chunk).await.unwrap_or(0) > 0 {
            buf.extend_from_slice(&chunk);
            if buf.windows(4).position(|w| w == b"\r\n\r\n").is_some() {
                break;
            }
        }
        let head =
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n\r\n";
        if stream.write_all(head.as_bytes()).await.is_err() {
            return;
        }
        for event in events {
            let _ = stream
                .write_all(format!("data: {event}\n\n").as_bytes())
                .await;
            let _ = stream.flush().await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    });
    format!("http://{addr}")
}

fn client(base: &str, automatic_deserialization: bool) -> Walsy {
    let http = HttpClient::new(HttpClientConfig {
        base_url: base.to_owned(),
        headers: Vec::new(),
        retry: walsy_cache::RetryConfig::Disabled,
        response_encoding: walsy_cache::ResponseEncoding::Plain,
        read_your_writes: false,
        keep_alive: false,
        timeout: None,
    })
    .unwrap();
    let options = WalsyOptions {
        automatic_deserialization,
        ..Default::default()
    };
    Walsy::new(Arc::new(http), options)
}

#[derive(Clone, Debug)]
struct Captured {
    line: String,
    accept: Option<String>,
    body: String,
}

async fn read_request(stream: &mut tokio::net::TcpStream) -> Captured {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        let read = stream.read(&mut chunk).await.unwrap_or(0);
        if read == 0 {
            break None;
        }
        buf.extend_from_slice(&chunk[..read]);
        if let Some(index) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break Some(index);
        }
    };
    let Some(head_end) = head_end else {
        return Captured {
            line: String::new(),
            accept: None,
            body: String::new(),
        };
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let mut line = String::new();
    let mut length = 0;
    let mut accept = None;
    for (index, header) in head.split("\r\n").enumerate() {
        if index == 0 {
            line = header.to_owned();
        }
        if let Some((key, value)) = header.split_once(':') {
            let key = key.trim().to_ascii_lowercase();
            if key == "content-length" {
                length = value.trim().parse().unwrap_or(0);
            }
            if key == "accept" {
                accept = Some(value.trim().to_owned());
            }
        }
    }
    let mut body = buf[head_end + 4..].to_vec();
    while body.len() < length {
        let read = stream.read(&mut chunk).await.unwrap_or(0);
        if read == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..read]);
    }
    Captured {
        line,
        accept,
        body: String::from_utf8_lossy(&body).to_string(),
    }
}

/// Like [`sse_server`], but records the request and lets each event be delayed,
/// so a test can act while the stream is still open.
async fn recording_sse_server(
    script: Vec<(u64, &'static str)>,
) -> (String, Arc<Mutex<Vec<Captured>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured: Arc<Mutex<Vec<Captured>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = captured.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let sink = sink.clone();
            let script = script.clone();
            tokio::spawn(async move {
                let request = read_request(&mut stream).await;
                // Each event is only delivered on the stream that asked for its channel.
                let target = request
                    .line
                    .split_whitespace()
                    .nth(1)
                    .and_then(|path| path.rsplit('/').next())
                    .unwrap_or_default()
                    .to_owned();
                sink.lock().unwrap().push(request);
                let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\n\r\n";
                if stream.write_all(head.as_bytes()).await.is_err() {
                    return;
                }
                for (delay_ms, event) in script {
                    if delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    let event_target = event.split(',').nth(1).unwrap_or_default();
                    if !event_target.is_empty() && event_target != target {
                        continue;
                    }
                    if stream
                        .write_all(format!("data: {event}\n\n").as_bytes())
                        .await
                        .is_err()
                    {
                        return;
                    }
                    let _ = stream.flush().await;
                }
                tokio::time::sleep(Duration::from_millis(400)).await;
            });
        }
    });
    (format!("http://{addr}"), captured)
}

async fn failing_server(
    status: &'static str,
    body: &'static str,
) -> (String, Arc<Mutex<Vec<Captured>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let captured: Arc<Mutex<Vec<Captured>>> = Arc::new(Mutex::new(Vec::new()));
    let sink = captured.clone();
    tokio::spawn(async move {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let request = read_request(&mut stream).await;
        sink.lock().unwrap().push(request);
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes()).await;
        let _ = stream.flush().await;
    });
    (format!("http://{addr}"), captured)
}

type Seen = Arc<Mutex<HashMap<String, Vec<Value>>>>;

fn new_seen() -> Seen {
    Arc::new(Mutex::new(HashMap::new()))
}

fn record(subscription: &Subscriber<'_>, seen: &Seen, event: &str) {
    let sink = seen.clone();
    let key = event.to_owned();
    subscription.on(event.to_owned(), move |value| {
        sink.lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .push(value);
    });
}

fn seen_values(seen: &Seen, event: &str) -> Vec<Value> {
    seen.lock().unwrap().get(event).cloned().unwrap_or_default()
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    for _ in 0..100 {
        if ready() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn subscription_events_are_dispatched() {
    let base = sse_server(vec![
        "subscribe,ch,1",
        "message,ch,hello",
        "message,ch,{\"a\":1}",
    ])
    .await;
    let client = client(&base, true);

    let seen: Arc<std::sync::Mutex<Vec<(String, Value)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let subscription = client.subscribe(["ch"]);
    subscription.on("subscribe", move |value| {
        sink.lock().unwrap().push(("subscribe".to_owned(), value));
    });
    let sink = seen.clone();
    subscription.on("message:ch", move |value| {
        sink.lock().unwrap().push(("message:ch".to_owned(), value));
    });
    subscription.start().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let events = seen.lock().unwrap().clone();
    assert!(
        events.iter().any(|(name, _)| name == "subscribe"),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|(_, value)| value == &serde_json::json!({"channel": "ch", "message": "hello"})),
        "{events:?}"
    );
    assert!(
        events
            .iter()
            .any(|(_, value)| value == &serde_json::json!({"channel": "ch", "message": {"a": 1}})),
        "{events:?}"
    );
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["ch".to_owned()]
    );
}

#[tokio::test]
async fn raw_messages_when_deserialization_is_off() {
    let base = sse_server(vec!["message,ch,{\"a\":1}"]).await;
    let client = client(&base, false);

    let seen: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let subscription = client.subscribe(["ch"]);
    subscription.on("message:ch", move |value| {
        sink.lock().unwrap().push(value);
    });

    subscription.start().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let events = seen.lock().unwrap().clone();
    assert_eq!(
        events,
        vec![serde_json::json!({"channel": "ch", "message": "{\"a\":1}"})]
    );
}

#[tokio::test]
async fn unsubscribing_stops_delivery() {
    let base = sse_server(vec!["message,ch,one", "message,ch,two"]).await;
    let client = client(&base, true);

    let seen: Arc<std::sync::Mutex<Vec<Value>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let subscription = client.subscribe(["ch"]);
    subscription.on("message:ch", move |value| {
        sink.lock().unwrap().push(value);
    });

    subscription.start().await.unwrap();
    subscription.unsubscribe();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    assert!(seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn pattern_messages_are_dispatched() {
    let base = sse_server(vec!["pmessage,pat,ch,hi", "pmessage,pat,ch,{\"n\":2}"]).await;
    let client = client(&base, true);

    let seen: Arc<std::sync::Mutex<Vec<(String, Value)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = seen.clone();
    let subscription = client.psubscribe(["pat"]);
    subscription.on("pmessage", move |value| {
        sink.lock().unwrap().push(("pmessage".to_owned(), value));
    });
    let sink = seen.clone();
    subscription.on("pmessage:pat", move |value| {
        sink.lock()
            .unwrap()
            .push(("pmessage:pat".to_owned(), value));
    });

    subscription.start().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let events = seen.lock().unwrap().clone();
    assert_eq!(events.len(), 4, "{events:?}");
    assert_eq!(
        events[0],
        (
            "pmessage".to_owned(),
            serde_json::json!({"pattern": "pat", "channel": "ch", "message": "hi"})
        )
    );
    assert_eq!(
        events[1],
        (
            "pmessage:pat".to_owned(),
            serde_json::json!({"pattern": "pat", "channel": "ch", "message": "hi"})
        )
    );
    assert_eq!(
        events[2],
        (
            "pmessage".to_owned(),
            serde_json::json!({"pattern": "pat", "channel": "ch", "message": {"n": 2}})
        )
    );
    assert_eq!(
        events[3],
        (
            "pmessage:pat".to_owned(),
            serde_json::json!({"pattern": "pat", "channel": "ch", "message": {"n": 2}})
        )
    );
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["pat".to_owned()]
    );
}

#[tokio::test]
async fn all_event_names_reach_their_listeners() {
    let (base, _) = recording_sse_server(vec![
        (0, "subscribe,ch,1"),
        (0, "psubscribe,ch,2"),
        (0, "message,ch,hello"),
        (0, "unsubscribe,ch,1"),
        (0, "punsubscribe,ch,0"),
    ])
    .await;
    let (pattern_base, _) = recording_sse_server(vec![(0, "pmessage,pat,ch,hi")]).await;
    let (error_base, _) = failing_server("500 Internal Server Error", r#"{"error":"nope"}"#).await;

    let seen = new_seen();
    let names = [
        "subscribe",
        "psubscribe",
        "message",
        "message:ch",
        "unsubscribe",
        "punsubscribe",
        "pmessage",
        "pmessage:pat",
        "error",
    ];

    let channels_client = client(&base, true);
    let patterns_client = client(&pattern_base, true);
    let failing_client = client(&error_base, true);
    let channels = channels_client.subscribe(["ch"]);
    let patterns = patterns_client.psubscribe(["pat"]);
    let failing = failing_client.subscribe(["ch"]);
    for name in names {
        record(&channels, &seen, name);
        record(&patterns, &seen, name);
        record(&failing, &seen, name);
    }

    channels.start().await.unwrap();
    patterns.start().await.unwrap();
    assert!(failing.start().await.is_err());
    wait_until(|| {
        seen.lock()
            .unwrap()
            .values()
            .all(|values| !values.is_empty())
    })
    .await;

    let message = serde_json::json!({"channel": "ch", "message": "hello"});
    let expected = [
        ("subscribe", serde_json::json!(1)),
        ("psubscribe", serde_json::json!(2)),
        ("message", message.clone()),
        ("message:ch", message),
        ("unsubscribe", serde_json::json!(1)),
        ("punsubscribe", serde_json::json!(0)),
        (
            "pmessage",
            serde_json::json!({"pattern": "pat", "channel": "ch", "message": "hi"}),
        ),
        (
            "pmessage:pat",
            serde_json::json!({"pattern": "pat", "channel": "ch", "message": "hi"}),
        ),
    ];
    for (name, payload) in expected {
        assert_eq!(seen_values(&seen, name), vec![payload], "{name}");
    }

    let errors = seen_values(&seen, "error");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0]["name"], serde_json::json!("WalsyError"));
    let text = errors[0]["message"].as_str().unwrap();
    assert!(text.starts_with("nope, command was: "), "{text}");
}

#[tokio::test]
async fn unsubscribing_one_channel_keeps_the_others_live() {
    let (base, captured) = recording_sse_server(vec![
        (0, "message,ch1,first"),
        (400, "message,ch1,after"),
        (100, "message,ch2,second"),
    ])
    .await;
    let client = client(&base, true);

    let seen = new_seen();
    let subscription = client.subscribe(["ch1", "ch2"]);
    record(&subscription, &seen, "message:ch1");
    record(&subscription, &seen, "message:ch2");

    subscription.start().await.unwrap();
    wait_until(|| !seen_values(&seen, "message:ch1").is_empty()).await;
    subscription.unsubscribe_channels(["ch1"]);
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["ch2".to_owned()]
    );
    wait_until(|| !seen_values(&seen, "message:ch2").is_empty()).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(
        seen_values(&seen, "message:ch1"),
        vec![serde_json::json!({"channel": "ch1", "message": "first"})]
    );
    assert_eq!(
        seen_values(&seen, "message:ch2"),
        vec![serde_json::json!({"channel": "ch2", "message": "second"})]
    );

    let requests = captured.lock().unwrap().clone();
    // The source opens one event stream per channel.
    let lines: Vec<&str> = requests.iter().map(|r| r.line.as_str()).collect();
    assert_eq!(
        lines,
        vec![
            "POST /subscribe/ch1 HTTP/1.1",
            "POST /subscribe/ch2 HTTP/1.1"
        ],
        "{requests:?}"
    );
    assert_eq!(requests[0].body, "[]");
    assert_eq!(requests[0].accept.as_deref(), Some("text/event-stream"));
}

#[tokio::test]
async fn remove_all_listeners_stops_delivery() {
    let (base, _) =
        recording_sse_server(vec![(0, "message,ch,one"), (300, "message,ch,two")]).await;
    let client = client(&base, true);

    let seen = new_seen();
    let subscription = client.subscribe(["ch"]);
    record(&subscription, &seen, "message");

    subscription.start().await.unwrap();
    wait_until(|| !seen_values(&seen, "message").is_empty()).await;
    subscription.remove_all_listeners();
    tokio::time::sleep(Duration::from_millis(500)).await;

    assert_eq!(
        seen_values(&seen, "message"),
        vec![serde_json::json!({"channel": "ch", "message": "one"})]
    );
}

#[tokio::test]
async fn subscribed_channels_follow_subscribe_and_unsubscribe_order() {
    let (base, captured) = recording_sse_server(vec![]).await;
    let client = client(&base, true);

    let subscription = client.subscribe(["ch1", "ch2", "ch3"]);
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["ch1".to_owned(), "ch2".to_owned(), "ch3".to_owned()]
    );
    subscription.start().await.unwrap();

    let requests = captured.lock().unwrap().clone();
    let lines: Vec<&str> = requests.iter().map(|r| r.line.as_str()).collect();
    assert_eq!(
        lines,
        vec![
            "POST /subscribe/ch1 HTTP/1.1",
            "POST /subscribe/ch2 HTTP/1.1",
            "POST /subscribe/ch3 HTTP/1.1"
        ],
        "{requests:?}"
    );
    assert_eq!(requests[0].body, "[]");

    subscription.unsubscribe_channels(["ch2"]);
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["ch1".to_owned(), "ch3".to_owned()]
    );

    subscription.unsubscribe_channels(["not-here"]);
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["ch1".to_owned(), "ch3".to_owned()]
    );

    subscription.unsubscribe();
    assert!(subscription.get_subscribed_channels().is_empty());
}

#[tokio::test]
async fn invalid_json_payload_is_delivered_as_raw_string() {
    let (base, _) = recording_sse_server(vec![
        (0, "message,ch,hello world"),
        (0, "message,ch,{\"broken\":"),
    ])
    .await;
    let client = client(&base, true);

    let seen = new_seen();
    let subscription = client.subscribe(["ch"]);
    record(&subscription, &seen, "message");
    record(&subscription, &seen, "error");

    subscription.start().await.unwrap();
    wait_until(|| seen_values(&seen, "message").len() == 2).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    assert_eq!(
        seen_values(&seen, "message"),
        vec![
            serde_json::json!({"channel": "ch", "message": "hello world"}),
            serde_json::json!({"channel": "ch", "message": "{\"broken\":"}),
        ]
    );
    assert!(seen_values(&seen, "error").is_empty());
}

#[tokio::test]
async fn pattern_subscription_request_and_payload() {
    let (base, captured) = recording_sse_server(vec![(0, "pmessage,pat*,news,hello")]).await;
    let client = client(&base, true);

    let seen = new_seen();
    let subscription = client.psubscribe(["pat*", "other"]);
    record(&subscription, &seen, "pmessage");
    record(&subscription, &seen, "pmessage:pat*");

    subscription.start().await.unwrap();
    wait_until(|| !seen_values(&seen, "pmessage").is_empty()).await;

    let expected = serde_json::json!({"pattern": "pat*", "channel": "news", "message": "hello"});
    assert_eq!(seen_values(&seen, "pmessage"), vec![expected.clone()]);
    assert_eq!(seen_values(&seen, "pmessage:pat*"), vec![expected]);
    assert_eq!(
        subscription.get_subscribed_channels(),
        vec!["pat*".to_owned(), "other".to_owned()]
    );

    let requests = captured.lock().unwrap().clone();
    let lines: Vec<&str> = requests.iter().map(|r| r.line.as_str()).collect();
    assert_eq!(
        lines,
        vec![
            "POST /psubscribe/pat* HTTP/1.1",
            "POST /psubscribe/other HTTP/1.1"
        ],
        "{requests:?}"
    );
    assert_eq!(requests[0].body, "[]");
}
