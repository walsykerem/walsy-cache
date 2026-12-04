#![allow(dead_code)]
// Shared harness for the fixture server's integration suites. Every suite file
// is declared as its own module in `cache_server.rs`, so they all reach `serve`,
// `Config` and the store types through `super::*`.
use super::*;

pub struct Fixture {
    pub addr: SocketAddr,
}

impl Fixture {
    pub async fn start(config: Config) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let store: Store = Arc::new(Mutex::new(State::default()));
        let config = Arc::new(config);
        let limiter: Limiter = Arc::new(Mutex::new(HashMap::new()));
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(
                    stream,
                    store.clone(),
                    config.clone(),
                    limiter.clone(),
                ));
            }
        });
        Self { addr }
    }

    pub async fn plain() -> Self {
        Self::start(Config::tests()).await
    }

    pub async fn send(&self, raw: &str) -> String {
        let mut stream = TcpStream::connect(self.addr).await.unwrap();
        // A server that rejects an oversized head closes early; a broken pipe here
        // still leaves the response to read.
        let _ = stream.write_all(raw.as_bytes()).await;
        let mut out = Vec::new();
        let _ = stream.read_to_end(&mut out).await;
        String::from_utf8_lossy(&out).into_owned()
    }

    pub async fn get(&self, path: &str) -> String {
        self.send(&request("GET", path, &[], "")).await
    }

    pub async fn put(&self, path: &str, body: &str) -> String {
        self.send(&request("PUT", path, &[], body)).await
    }
}

impl Config {
    pub fn tests() -> Self {
        Self {
            token: None,
            admin_token: None,
            rate_limit: 0,
            stale_window: Duration::ZERO,
            max_entries: 0,
        }
    }
}

pub fn request(method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> String {
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: fixture\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if !body.is_empty() {
        head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    head.push_str("Connection: close\r\n\r\n");
    head.push_str(body);
    head
}

pub fn status(raw: &str) -> u16 {
    raw.split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .unwrap_or(0)
}

pub fn header<'a>(raw: &'a str, name: &str) -> Option<&'a str> {
    let head = raw.split("\r\n\r\n").next().unwrap_or(raw);
    head.split("\r\n")
        .filter_map(|line| line.split_once(':'))
        .find(|(field, _)| field.trim().eq_ignore_ascii_case(name))
        .map(|(_, value)| value.trim())
}

pub fn body(raw: &str) -> &str {
    raw.split("\r\n\r\n").nth(1).unwrap_or("")
}

pub fn json_body(raw: &str) -> Value {
    serde_json::from_str(body(raw)).unwrap_or(Value::Null)
}
