//! Wire contract shared by every client of the protocol.
//!
//! A command is a `POST` of a JSON array such as `["SET","k","v"]`; a batch is
//! an array of arrays, answered with one `{"result": ...}` (or `{"error": ...}`)
//! entry per command. The REST face adds `GET` and `PUT` on `/k/{key}` with a
//! raw body, `ETag`/`Last-Modified` validators, a `304` whose body is empty,
//! and `text/event-stream` for subscriptions.
//!
//! All request and response header names are case-insensitive, and `Accept`
//! may carry media-type parameters or a comma-separated list. The same two
//! requests below are enough to drive the server from any stdlib HTTP client:
//!
//! ```text
//! GET /k/key
//! If-None-Match: "v1"          -> 200 value bytes | 304 (empty body)
//!
//! POST /pipeline
//! ["GET","key"]                -> 200 {"result": 1}
//! ```
//!
//! Language-neutral client mapping (stdlib only, one request each):
//!
//! - Python (`urllib.request`): `urlopen(Request(url, headers={"If-None-Match": etag}))`
//! - JavaScript (`fetch`): `fetch(url, {headers: {"If-None-Match": etag}})`
//! - TypeScript (`fetch`, typed): `fetch(url, {headers} as RequestInit)`
//! - Java (`java.net.http.HttpClient`): `HttpRequest.newBuilder(uri).header("If-None-Match", etag).GET().build()`
//! - C# (`System.Net.Http`): `new HttpClient().GetAsync(url)` with `DefaultRequestHeaders`
//! - PHP (`stream_context_create`): `file_get_contents($url, false, $context)`
//! - Go (`net/http`): `http.NewRequest("GET", url, nil)` then `client.Do(req)`
//! - Ruby (`net/http`): `Net::HTTP::Get.new(uri).tap { |r| r["If-None-Match"] = etag }`
//! - Swift (`URLSession`): `URLRequest(url: url)` with `setValue(etag, forHTTPHeaderField:)`
//! - Kotlin (`java.net.HttpURLConnection`): `connection.setRequestProperty("If-None-Match", etag)`
//! - C++ (`libcurl`): `curl_easy_setopt(handle, CURLOPT_HTTPHEADER, headers)`
//! - Rust (`reqwest`): `client.get(url).header("If-None-Match", etag).send()`
//! - Dart (`dart:io`): `HttpClient().getUrl(uri)` then `request.headers.set(...)`
//! - R (`curl`): `curl::curl_fetch_memory(url, handle = new_handle(httpheader = ...))`
//! - Scala (`java.net.http.HttpClient`): `HttpRequest.newBuilder(uri).header(...).GET()`
//!
//! The JSON body is the same everywhere: a top-level array of commands, with
//! compound arguments already serialized to JSON text.
//!
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use futures_util::future::BoxFuture;
use futures_util::StreamExt;
use serde_json::{Map, Value};

use crate::command::MessageHandler;
use crate::error::{json_parse_error, status_error, url_error, WalsyError};

const MAX_BUFFER_SIZE: usize = 1024 * 1024;

// Header names carry the crate's own brand; the endpoint reads the same slots.
const ENCODING_HEADER: &str = "Walsy-Encoding";
const SYNC_TOKEN_HEADER: &str = "Walsy-Sync-Token";
const TELEMETRY_SDK_HEADER: &str = "Walsy-Telemetry-Sdk";
const TELEMETRY_RUNTIME_HEADER: &str = "Walsy-Telemetry-Runtime";
const TELEMETRY_PLATFORM_HEADER: &str = "Walsy-Telemetry-Platform";
const TELEMETRY_RETRY_HEADER: &str = "Walsy-Telemetry-Retry";

pub type Headers = Vec<(String, String)>;

/// A request sent through a [`Requester`].
#[derive(Clone)]
pub struct Request {
    pub body: Value,
    pub path: Option<Vec<String>>,
    pub headers: Option<Headers>,
    pub on_message: Option<MessageHandler>,
    pub streaming: bool,
    pub cancelled: Option<Arc<AtomicBool>>,
}

pub struct Response {
    pub result: Option<Value>,
    pub error: Option<String>,
}

/// A raw HTTP response returned by [`HttpClient::get`] and [`HttpClient::put`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: Headers,
    pub body: String,
}

impl HttpResponse {
    /// Looks up a header case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// A value that can be sent as an HTTP request body without forcing the caller
/// to allocate a string first.
pub trait IntoHttpBody {
    fn into_bytes(self) -> Vec<u8>;
}

impl IntoHttpBody for &str {
    fn into_bytes(self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl IntoHttpBody for String {
    fn into_bytes(self) -> Vec<u8> {
        String::into_bytes(self)
    }
}

impl IntoHttpBody for &String {
    fn into_bytes(self) -> Vec<u8> {
        self.as_bytes().to_vec()
    }
}

impl IntoHttpBody for &[u8] {
    fn into_bytes(self) -> Vec<u8> {
        self.to_vec()
    }
}

impl IntoHttpBody for Vec<u8> {
    fn into_bytes(self) -> Vec<u8> {
        self
    }
}

impl IntoHttpBody for serde_json::Value {
    fn into_bytes(self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

impl IntoHttpBody for &serde_json::Value {
    fn into_bytes(self) -> Vec<u8> {
        self.to_string().into_bytes()
    }
}

/// Anything that can send requests. Implement it to plug in a custom transport.
#[async_trait]
pub trait Requester: Send + Sync {
    async fn request(&self, req: Request) -> Result<Response, WalsyError>;

    fn sync_token(&self) -> Option<String> {
        None
    }

    fn set_sync_token(&self, _token: Option<String>) {}

    fn set_read_your_writes(&self, _enabled: bool) {}

    fn merge_telemetry(&self, _telemetry: Telemetry) {}
}

/// A middleware layer. It gets the request and the next layer of the chain.
pub type MiddlewareFn = Arc<
    dyn Fn(Request, Arc<dyn Requester>) -> BoxFuture<'static, Result<Response, WalsyError>>
        + Send
        + Sync,
>;

/// Handle used to register middleware on a client.
#[derive(Clone, Default)]
pub struct MiddlewareHook {
    middlewares: Arc<Mutex<Vec<MiddlewareFn>>>,
}

impl MiddlewareHook {
    pub fn push(&self, middleware: MiddlewareFn) {
        self.middlewares.lock().unwrap().push(middleware);
    }

    fn layers(&self) -> Vec<MiddlewareFn> {
        self.middlewares.lock().unwrap().clone()
    }
}

/// A requester that runs the registered middleware before the transport.
pub struct MiddlewareClient {
    inner: Arc<dyn Requester>,
    hook: MiddlewareHook,
}

impl MiddlewareClient {
    pub fn new(inner: Arc<dyn Requester>, hook: MiddlewareHook) -> Self {
        Self { inner, hook }
    }
}

#[async_trait]
impl Requester for MiddlewareClient {
    async fn request(&self, req: Request) -> Result<Response, WalsyError> {
        let mut layers = self.hook.layers();
        // The layer registered last wraps the earlier ones.
        layers.reverse();
        run_chain(layers, req, self.inner.clone()).await
    }

    fn sync_token(&self) -> Option<String> {
        self.inner.sync_token()
    }

    fn set_sync_token(&self, token: Option<String>) {
        self.inner.set_sync_token(token)
    }

    fn set_read_your_writes(&self, enabled: bool) {
        self.inner.set_read_your_writes(enabled)
    }

    fn merge_telemetry(&self, telemetry: Telemetry) {
        self.inner.merge_telemetry(telemetry)
    }
}

async fn run_chain(
    layers: Vec<MiddlewareFn>,
    req: Request,
    next: Arc<dyn Requester>,
) -> Result<Response, WalsyError> {
    match layers.split_first() {
        None => next.request(req).await,
        Some((first, rest)) => {
            let layer = Arc::new(ChainRequester {
                layers: rest.to_vec(),
                next,
            });
            first(req, layer).await
        }
    }
}

struct ChainRequester {
    layers: Vec<MiddlewareFn>,
    next: Arc<dyn Requester>,
}

#[async_trait]
impl Requester for ChainRequester {
    async fn request(&self, req: Request) -> Result<Response, WalsyError> {
        run_chain(self.layers.clone(), req, self.next.clone()).await
    }

    fn sync_token(&self) -> Option<String> {
        self.next.sync_token()
    }

    fn set_sync_token(&self, token: Option<String>) {
        self.next.set_sync_token(token)
    }

    fn set_read_your_writes(&self, enabled: bool) {
        self.next.set_read_your_writes(enabled)
    }

    fn merge_telemetry(&self, telemetry: Telemetry) {
        self.next.merge_telemetry(telemetry)
    }
}

#[derive(Debug, Clone, Default)]
pub struct Telemetry {
    pub sdk: Option<String>,
    pub platform: Option<String>,
    pub runtime: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResponseEncoding {
    #[default]
    Plain,
    Base64,
}

#[derive(Default)]
pub enum RetryConfig {
    #[default]
    Default,
    Disabled,
    Custom {
        retries: u32,
        backoff: Arc<dyn Fn(u32) -> u64 + Send + Sync>,
    },
}

/// Transport configuration. The `cache` setting of the browser/Node fetch API
/// has no meaning for this transport, so it is not modelled here.
#[derive(Clone)]
pub struct HttpClientConfig {
    pub base_url: String,
    pub headers: Headers,
    pub retry: RetryConfig,
    pub response_encoding: ResponseEncoding,
    pub read_your_writes: bool,
    pub keep_alive: bool,
    pub timeout: Option<Duration>,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            base_url: String::new(),
            headers: Headers::new(),
            retry: RetryConfig::Default,
            response_encoding: ResponseEncoding::Plain,
            read_your_writes: true,
            keep_alive: true,
            timeout: None,
        }
    }
}

impl Clone for RetryConfig {
    fn clone(&self) -> Self {
        match self {
            Self::Default => Self::Default,
            Self::Disabled => Self::Disabled,
            Self::Custom { retries, backoff } => Self::Custom {
                retries: *retries,
                backoff: backoff.clone(),
            },
        }
    }
}

pub struct HttpClient {
    base_url: String,
    headers: Arc<Mutex<Headers>>,
    client: reqwest::Client,
    retry_attempts: u32,
    retry_backoff: Arc<dyn Fn(u32) -> u64 + Send + Sync>,
    response_encoding: ResponseEncoding,
    read_your_writes: AtomicBool,
    has_credentials: bool,
    credentials_warned: Once,
    sync_token: Arc<Mutex<String>>,
}

impl HttpClient {
    pub fn new(config: HttpClientConfig) -> Result<Self, WalsyError> {
        let base_url = config
            .base_url
            .strip_suffix('/')
            .unwrap_or(&config.base_url)
            .to_owned();
        if !base_url.is_empty() && !is_valid_url(&base_url) {
            return Err(url_error(&base_url));
        }

        let mut headers: Headers = vec![("Content-Type".into(), "application/json".into())];
        for (key, value) in config.headers {
            if !is_safe_header_value(&value) {
                continue;
            }
            if let Some(existing) = headers
                .iter_mut()
                .find(|(name, _)| name.eq_ignore_ascii_case(&key))
            {
                existing.1 = value;
            } else {
                headers.push((key, value));
            }
        }

        let has_credentials = !base_url.is_empty() && authorization_token(&headers).is_some();

        // This encoding is assigned unconditionally, overriding a caller value.
        if config.response_encoding == ResponseEncoding::Base64 {
            headers.retain(|(name, _)| !name.eq_ignore_ascii_case(ENCODING_HEADER));
            headers.push((ENCODING_HEADER.into(), "base64".into()));
        }

        let (retry_attempts, retry_backoff): (u32, Arc<dyn Fn(u32) -> u64 + Send + Sync>) =
            match config.retry {
                RetryConfig::Disabled => (0, Arc::new(|_| 0)),
                RetryConfig::Default => (
                    5,
                    Arc::new(|count| (((count as f64).exp() * 50.0) as u64).min(5_000)),
                ),
                RetryConfig::Custom { retries, backoff } => (retries, backoff),
            };

        let mut builder = reqwest::Client::builder()
            .pool_idle_timeout(if config.keep_alive {
                Some(Duration::from_secs(90))
            } else {
                // `None` would keep connections forever; 0 disables reuse.
                None
            })
            .pool_max_idle_per_host(if config.keep_alive { 8 } else { 0 });
        if let Some(timeout) = config.timeout {
            builder = builder.timeout(timeout);
        }
        let client = builder
            .build()
            .map_err(|error| WalsyError::message(error.to_string()))?;

        Ok(Self {
            base_url,
            headers: Arc::new(Mutex::new(headers)),
            client,
            retry_attempts,
            retry_backoff,
            response_encoding: config.response_encoding,
            read_your_writes: AtomicBool::new(config.read_your_writes),
            has_credentials,
            credentials_warned: Once::new(),
            sync_token: Arc::new(Mutex::new(String::new())),
        })
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn headers(&self) -> Headers {
        self.headers.lock().unwrap().clone()
    }

    pub fn set_header(&self, key: impl Into<String>, value: impl Into<String>) {
        let key = key.into();
        let value = value.into();
        if !is_safe_header_value(&value) {
            return;
        }
        let mut headers = self.headers.lock().unwrap();
        if let Some(existing) = headers
            .iter_mut()
            .find(|(name, _)| name.eq_ignore_ascii_case(&key))
        {
            existing.1 = value;
        } else {
            headers.push((key, value));
        }
    }

    pub async fn get(
        &self,
        path: &str,
        headers: Option<Headers>,
    ) -> Result<HttpResponse, WalsyError> {
        self.send_http(reqwest::Method::GET, path, None, headers)
            .await
    }

    pub async fn put<B: IntoHttpBody>(
        &self,
        path: &str,
        body: B,
        headers: Option<Headers>,
    ) -> Result<HttpResponse, WalsyError> {
        self.send_http(reqwest::Method::PUT, path, Some(body.into_bytes()), headers)
            .await
    }

    async fn send_http(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Vec<u8>>,
        headers: Option<Headers>,
    ) -> Result<HttpResponse, WalsyError> {
        let url = raw_url(&self.base_url, path)?;
        let mut request_headers = self.headers.lock().unwrap().clone();
        merge_headers(&mut request_headers, headers.as_deref().unwrap_or(&[]));
        let mut request = self.client.request(method, &url);
        if let Some(body) = body {
            request = request.body(body);
        }
        for (key, value) in request_headers {
            request = request.header(key, value);
        }
        let response = request
            .send()
            .await
            .map_err(|error| WalsyError::message(error.to_string()))?;
        self.handle_http_response(response, path).await
    }

    async fn handle_http_response(
        &self,
        response: reqwest::Response,
        path: &str,
    ) -> Result<HttpResponse, WalsyError> {
        let status = response.status().as_u16();
        let headers = response
            .headers()
            .iter()
            .map(|(key, value)| {
                (
                    key.as_str().to_owned(),
                    value.to_str().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        if status == 304 {
            return Ok(HttpResponse {
                status,
                headers,
                body: String::new(),
            });
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|error| WalsyError::message(error.to_string()))?;
        let body = String::from_utf8_lossy(&bytes).into_owned();
        if !(200..300).contains(&status) {
            return Err(status_error(status, &body, path));
        }
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

fn authorization_token(headers: &Headers) -> Option<String> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .and_then(|(_, value)| value.split(' ').nth(1))
        .map(ToOwned::to_owned)
}

fn is_valid_url(url: &str) -> bool {
    let Some(rest) = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
    else {
        return false;
    };
    let Some(first) = rest.chars().next() else {
        return false;
    };
    if first.is_whitespace() || "#$./?".contains(first) {
        return false;
    }
    !url.chars().any(char::is_whitespace)
}

fn encode_path_segment(segment: &str) -> Result<String, WalsyError> {
    if segment == "." || segment == ".." {
        return Err(WalsyError::message(format!(
            "\"{segment}\" can not be used in the request path."
        )));
    }
    let mut encoded = String::with_capacity(segment.len());
    for byte in segment.bytes() {
        let keep = byte.is_ascii_alphanumeric()
            || matches!(
                byte,
                b'-' | b'_' | b'.' | b'!' | b'~' | b'*' | b'\'' | b'(' | b')'
            );
        if keep {
            encoded.push(byte as char);
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    Ok(encoded)
}

fn raw_url(base_url: &str, path: &str) -> Result<String, WalsyError> {
    if path.starts_with("http://") || path.starts_with("https://") {
        return Ok(path.to_owned());
    }
    if base_url.is_empty() {
        return Ok(path.to_owned());
    }
    if path.starts_with('/') {
        Ok(format!("{base_url}{path}"))
    } else {
        Ok(format!("{base_url}/{path}"))
    }
}

/// A header value is safe when it contains no ASCII control character except tab,
/// so CR/LF cannot be used to inject another header.
fn is_safe_header_value(value: &str) -> bool {
    !value
        .bytes()
        .any(|byte| (byte < 0x20 && byte != b'\t') || byte == 0x7F)
}

fn merge_headers(base: &mut Headers, extra: &[(String, String)]) {
    for (key, value) in extra {
        if !is_safe_header_value(value) {
            continue;
        }
        if let Some(existing) = base
            .iter_mut()
            .find(|(name, _)| name.eq_ignore_ascii_case(key))
        {
            existing.1 = value.clone();
        } else {
            base.push((key.clone(), value.clone()));
        }
    }
}

fn warn_once<F: FnOnce()>(once: &Once, warn: F) {
    once.call_once(warn);
}

fn base64_decode(value: &str) -> String {
    // A payload that is not valid base64 is returned as the raw string.
    match base64::engine::general_purpose::STANDARD.decode(value) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(_) => value.to_owned(),
    }
}

fn decode_values(value: Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| match item {
                    Value::String(text) => Value::String(base64_decode(&text)),
                    Value::Array(inner) => {
                        Value::Array(inner.into_iter().map(decode_nested).collect())
                    }
                    other => other,
                })
                .collect(),
        ),
        Value::String(text) if text == "OK" => Value::String(text),
        Value::String(text) => Value::String(base64_decode(&text)),
        other => other,
    }
}

/// Decodes an element of a nested array recursively, so an object becomes null.
fn decode_nested(value: Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.into_iter().map(decode_nested).collect()),
        Value::Object(_) => Value::Null,
        Value::String(text) if text == "OK" => Value::String(text),
        Value::String(text) => Value::String(base64_decode(&text)),
        other => other,
    }
}

fn decode_response_result(result: Value) -> Value {
    match result {
        Value::Object(_) => Value::Null,
        other => decode_values(other),
    }
}

fn merge_telemetry_header(headers: &mut Headers, key: &str, value: &str) {
    let value = value.trim();
    if value.is_empty() || !is_safe_header_value(value) {
        return;
    }
    if let Some(existing) = headers
        .iter_mut()
        .find(|(name, _)| name.eq_ignore_ascii_case(key))
    {
        let mut seen: HashSet<String> =
            existing.1.split(',').map(|v| v.trim().to_owned()).collect();
        if seen.insert(value.to_owned()) {
            existing.1 = format!("{},{}", existing.1, value);
        }
        return;
    }
    headers.push((key.to_owned(), value.to_owned()));
}

fn apply_sync_token(headers: &mut Headers, token: &str) {
    if token.is_empty() {
        return;
    }
    if let Some((_, value)) = headers
        .iter_mut()
        .find(|(name, _)| name.eq_ignore_ascii_case(SYNC_TOKEN_HEADER))
    {
        *value = token.to_owned();
    } else {
        headers.push((SYNC_TOKEN_HEADER.into(), token.to_owned()));
    }
}

async fn read_event_stream(
    response: reqwest::Response,
    on_message: MessageHandler,
    cancelled: Option<Arc<AtomicBool>>,
) {
    let mut stream = response.bytes_stream();
    let mut parser = EventStreamParser::default();
    let mut pending: Vec<u8> = Vec::new();
    while let Some(chunk) = stream.next().await {
        if cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            break;
        }
        let Ok(bytes) = chunk else {
            break;
        };
        for message in feed_utf8_chunk(&mut parser, &mut pending, &bytes) {
            on_message(message);
        }
        if pending.len() > MAX_BUFFER_SIZE {
            eprintln!("Stream reading error: Pending buffer exceeded (1MB)");
            break;
        }
        if parser.buffered() > MAX_BUFFER_SIZE {
            eprintln!("Stream reading error: Buffer size exceeded (1MB)");
            break;
        }
    }
    if !pending.is_empty() {
        let tail = String::from_utf8_lossy(&pending);
        for message in parser.feed(&tail) {
            on_message(message);
        }
        pending.clear();
    }
    if let Some(message) = parser.finish() {
        on_message(message);
    }
}

/// Decodes a transport chunk while keeping a trailing incomplete UTF-8 sequence
/// for the next chunk, so a split character never becomes replacement characters.
fn feed_utf8_chunk(
    parser: &mut EventStreamParser,
    pending: &mut Vec<u8>,
    bytes: &[u8],
) -> Vec<String> {
    pending.extend_from_slice(bytes);
    let ready = utf8_ready_prefix(pending);
    if ready == 0 {
        return Vec::new();
    }
    // Most chunks are valid UTF-8, so borrow them instead of allocating a copy.
    let messages = match std::str::from_utf8(&pending[..ready]) {
        Ok(text) => parser.feed(text),
        Err(_) => parser.feed(&String::from_utf8_lossy(&pending[..ready])),
    };
    pending.drain(..ready);
    messages
}

/// Length of the prefix that stops at a complete UTF-8 sequence boundary.
fn utf8_ready_prefix(bytes: &[u8]) -> usize {
    let len = bytes.len();
    for back in 1..=3.min(len) {
        let byte = bytes[len - back];
        if byte < 0x80 {
            return len;
        }
        if byte & 0xC0 != 0x80 {
            let need = match byte {
                0xC2..=0xDF => 2,
                0xE0..=0xEF => 3,
                0xF0..=0xF4 => 4,
                // An invalid lead byte is decoded lossily right away.
                _ => return len,
            };
            return if back < need { len - back } else { len };
        }
    }
    len
}

/// Incremental parser for the event-stream framing shared by the protocol.
///
/// Fields the client does not use (`event`, `id`, `retry`) are skipped, comments
/// are ignored, and an unfinished block still delivers its data at end of stream.
#[derive(Default)]
struct EventStreamParser {
    buffer: String,
    data: String,
}

impl EventStreamParser {
    fn buffered(&self) -> usize {
        self.buffer.len()
    }

    fn feed(&mut self, chunk: &str) -> Vec<String> {
        self.buffer.push_str(chunk);
        let mut messages = Vec::new();
        let mut start = 0;
        let mut index = 0;
        while index < self.buffer.len() {
            // SSE allows CR, LF and CRLF; a trailing CR waits for the next chunk
            // because it may be the first half of a split CRLF pair.
            let (end, next) = match self.buffer.as_bytes()[index] {
                b'\n' => (index, index + 1),
                b'\r' => {
                    if index + 1 == self.buffer.len() {
                        break;
                    }
                    let next = if self.buffer.as_bytes()[index + 1] == b'\n' {
                        index + 2
                    } else {
                        index + 1
                    };
                    (index, next)
                }
                _ => {
                    index += 1;
                    continue;
                }
            };
            let line = &self.buffer[start..end];
            if line.is_empty() {
                if let Some(message) = take_data(&mut self.data) {
                    messages.push(message);
                }
            } else {
                push_field(&mut self.data, line);
            }
            index = next;
            start = next;
        }
        if start > 0 {
            self.buffer.drain(..start);
        }
        messages
    }

    fn finish(&mut self) -> Option<String> {
        // End of stream turns a pending CR into a plain terminator; whatever data
        // is left is delivered even without the closing blank line.
        let trailing = self.buffer.strip_suffix('\r').unwrap_or(&self.buffer);
        if !trailing.is_empty() {
            push_field(&mut self.data, trailing);
        }
        self.buffer.clear();
        take_data(&mut self.data)
    }
}

fn push_field(data: &mut String, line: &str) {
    if line.starts_with(':') {
        return;
    }
    let (field, value) = match line.split_once(':') {
        Some((field, value)) => (field, value.strip_prefix(' ').unwrap_or(value)),
        None => (line, ""),
    };
    if field == "data" {
        if !data.is_empty() {
            data.push('\n');
        }
        data.push_str(value);
    }
}

fn take_data(data: &mut String) -> Option<String> {
    if data.is_empty() {
        None
    } else {
        Some(std::mem::take(data))
    }
}

/// True when the Accept value names the event-stream media type, ignoring
/// case, surrounding whitespace and media-type parameters. A comma-separated
/// list matches if any member does.
fn accepts_event_stream(value: &str) -> bool {
    value.split(',').any(|item| {
        item.split(';')
            .next()
            .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("text/event-stream"))
    })
}

#[async_trait]
impl Requester for HttpClient {
    async fn request(&self, req: Request) -> Result<Response, WalsyError> {
        // One header clone per request: merge and token application write into it in place.
        let mut request_headers = self.headers.lock().unwrap().clone();

        if self.read_your_writes.load(Ordering::Relaxed) {
            let token = self.sync_token.lock().unwrap().clone();
            apply_sync_token(&mut request_headers, &token);
        }
        merge_headers(&mut request_headers, req.headers.as_deref().unwrap_or(&[]));

        let is_event_stream = request_headers
            .iter()
            .any(|(key, value)| key.eq_ignore_ascii_case("accept") && accepts_event_stream(value));

        let mut url = self.base_url.clone();
        for segment in req.path.as_deref().unwrap_or(&[]) {
            url.push('/');
            url.push_str(&encode_path_segment(segment)?);
        }

        if !self.has_credentials {
            warn_once(&self.credentials_warned, || {
                eprintln!(
                    "[Walsy] Client was initialized without url or token. Failed to execute command."
                );
            });
        }

        let body_text = req.body.to_string();
        let mut last_error = None;

        for attempt in 0..=self.retry_attempts {
            if attempt > 0
                && request_headers
                    .iter()
                    .any(|(key, _)| key.eq_ignore_ascii_case(TELEMETRY_SDK_HEADER))
            {
                request_headers
                    .retain(|(key, _)| !key.eq_ignore_ascii_case(TELEMETRY_RETRY_HEADER));
                request_headers.push((TELEMETRY_RETRY_HEADER.into(), attempt.to_string()));
            }

            let mut builder = self.client.post(&url).body(body_text.clone());
            for (key, value) in &request_headers {
                builder = builder.header(key, value);
            }

            match builder.send().await {
                Ok(response) => {
                    return self
                        .handle_response(response, &req, &body_text, is_event_stream)
                        .await;
                }
                Err(error) => {
                    if req
                        .cancelled
                        .as_ref()
                        .is_some_and(|flag| flag.load(Ordering::Relaxed))
                    {
                        // An aborted request becomes a null result.
                        return Ok(Response {
                            result: Some(Value::Null),
                            error: None,
                        });
                    }
                    last_error = Some(error);
                    if attempt < self.retry_attempts {
                        let delay = (self.retry_backoff)(attempt);
                        if delay > 0 {
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                        }
                    }
                }
            }
        }

        Err(WalsyError::message(
            last_error
                .map(|error| error.to_string())
                .unwrap_or_else(|| "Exhausted all retries".to_owned()),
        ))
    }

    fn sync_token(&self) -> Option<String> {
        Some(self.sync_token.lock().unwrap().clone())
    }

    fn set_sync_token(&self, token: Option<String>) {
        *self.sync_token.lock().unwrap() = token.unwrap_or_default();
    }

    fn set_read_your_writes(&self, enabled: bool) {
        self.read_your_writes.store(enabled, Ordering::Relaxed);
    }

    fn merge_telemetry(&self, telemetry: Telemetry) {
        let mut headers = self.headers.lock().unwrap();
        if let Some(value) = telemetry.runtime.as_deref() {
            merge_telemetry_header(&mut headers, TELEMETRY_RUNTIME_HEADER, value);
        }
        if let Some(value) = telemetry.platform.as_deref() {
            merge_telemetry_header(&mut headers, TELEMETRY_PLATFORM_HEADER, value);
        }
        if let Some(value) = telemetry.sdk.as_deref() {
            merge_telemetry_header(&mut headers, TELEMETRY_SDK_HEADER, value);
        }
    }
}

impl HttpClient {
    async fn handle_response(
        &self,
        response: reqwest::Response,
        req: &Request,
        body_text: &str,
        is_event_stream: bool,
    ) -> Result<Response, WalsyError> {
        let status = response.status();
        let not_modified = status == reqwest::StatusCode::NOT_MODIFIED;

        if !not_modified && !status.is_success() {
            let raw = response
                .text()
                .await
                .map_err(|error| WalsyError::message(error.to_string()))?;
            // Fall back to the raw body when the error payload is not JSON, so the
            // status and the server's answer are never discarded.
            let parsed: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
            let server_error = parsed
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or(raw.as_str());
            return Err(status_error(status.as_u16(), server_error, body_text));
        }

        // A 304 still carries the sync token, so read-your-writes stays coherent.
        if self.read_your_writes.load(Ordering::Relaxed) {
            if let Some(token) = response
                .headers()
                .get(SYNC_TOKEN_HEADER)
                .and_then(|value| value.to_str().ok())
            {
                *self.sync_token.lock().unwrap() = token.to_owned();
            }
        }

        if not_modified {
            return Ok(Response {
                result: Some(Value::Null),
                error: None,
            });
        }

        // The SSE path is taken only when a message handler is attached and the server
        // actually answers with an event stream; otherwise the body is normal JSON.
        let response_is_event_stream = response
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .is_some_and(accepts_event_stream);
        if is_event_stream && response_is_event_stream {
            if let Some(on_message) = req.on_message.clone() {
                let cancelled = req.cancelled.clone();
                tokio::spawn(read_event_stream(response, on_message, cancelled));
                return Ok(Response {
                    result: Some(Value::Number(1.into())),
                    error: None,
                });
            }
        }

        let raw = response
            .text()
            .await
            .map_err(|error| WalsyError::message(error.to_string()))?;
        let body: Value = serde_json::from_str(&raw).map_err(|_| json_parse_error(&raw))?;

        if self.response_encoding == ResponseEncoding::Base64 {
            if let Value::Array(items) = body {
                let mapped = items
                    .into_iter()
                    .map(|item| {
                        let (result, error) = match item {
                            Value::Object(mut source) => (
                                source
                                    .remove("result")
                                    .map(decode_response_result)
                                    .unwrap_or(Value::Null),
                                source.remove("error"),
                            ),
                            _ => (Value::Null, None),
                        };
                        let mut object = Map::new();
                        object.insert("result".into(), result);
                        if let Some(error) = error {
                            object.insert("error".into(), error);
                        }
                        Value::Object(object)
                    })
                    .collect::<Vec<_>>();
                return Ok(Response {
                    result: Some(Value::Array(mapped)),
                    error: None,
                });
            }

            let (result, error) = take_result_and_error(body, true);
            return Ok(Response { result, error });
        }

        if let Value::Array(items) = body {
            return Ok(Response {
                result: Some(Value::Array(items)),
                error: None,
            });
        }

        let (result, error) = take_result_and_error(body, false);
        Ok(Response { result, error })
    }
}

/// Moves the `result` subtree out of the body instead of deep cloning it.
fn take_result_and_error(body: Value, decode: bool) -> (Option<Value>, Option<String>) {
    match body {
        Value::Object(mut map) => {
            let result = map.remove("result").map(|value| {
                if decode {
                    decode_response_result(value)
                } else {
                    value
                }
            });
            let error = map.remove("error").and_then(|value| match value {
                Value::String(text) => Some(text),
                _ => None,
            });
            (result, error)
        }
        _ => (None, None),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rejects_bad_urls() {
        assert!(!is_valid_url("ftp://example.com"));
        assert!(!is_valid_url("https:///path"));
        assert!(is_valid_url("https://example.com"));
    }

    #[test]
    fn invalid_base64_falls_back_to_raw_text() {
        assert_eq!(base64_decode("not-base64!"), "not-base64!");
        assert_eq!(base64_decode("aGk="), "hi");
    }

    #[test]
    fn nested_array_objects_become_null() {
        assert_eq!(
            decode_response_result(json!([["aGk=", {"a": 1}], {"b": 2}])),
            json!([["hi", null], {"b": 2}])
        );
    }

    #[test]
    fn request_headers_override_default_content_type() {
        let mut merged: Headers = vec![("Content-Type".into(), "application/json".into())];
        merge_headers(&mut merged, &[("content-type".into(), "text/plain".into())]);
        assert_eq!(merged, vec![("Content-Type".into(), "text/plain".into())]);
    }

    #[test]
    fn control_characters_in_header_values_are_dropped() {
        assert!(is_safe_header_value("plain value"));
        assert!(is_safe_header_value("tab\tallowed"));
        assert!(!is_safe_header_value("bad\r\nInjected: 1"));
        assert!(!is_safe_header_value("nul\u{0}"));
        assert!(!is_safe_header_value("del\u{7f}"));

        let mut headers: Headers = Vec::new();
        merge_telemetry_header(&mut headers, "Walsy-Telemetry-Sdk", "a\r\nX-Evil: 1");
        assert!(headers.is_empty());

        let mut base: Headers = vec![("Content-Type".into(), "application/json".into())];
        merge_headers(&mut base, &[("X-Bad".into(), "a\r\nX-Evil: 1".into())]);
        assert_eq!(base.len(), 1);
    }

    #[test]
    fn missing_credentials_warning_is_emitted_once() {
        let once = Once::new();
        let count = std::sync::atomic::AtomicU32::new(0);
        for _ in 0..3 {
            warn_once(&once, || {
                count.fetch_add(1, Ordering::Relaxed);
            });
        }
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }

    async fn mock_server(response: String) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buffer = [0_u8; 4096];
            let _ = socket.read(&mut buffer).await;
            let _ = socket.write_all(response.as_bytes()).await;
        });
        format!("http://{address}")
    }

    fn test_client(base_url: &str) -> HttpClient {
        HttpClient::new(HttpClientConfig {
            base_url: base_url.to_owned(),
            headers: vec![("Authorization".into(), "Bearer test-token".into())],
            retry: RetryConfig::Disabled,
            ..HttpClientConfig::default()
        })
        .unwrap()
    }

    #[test]
    fn default_retry_backoff_is_capped() {
        let client = HttpClient::new(HttpClientConfig::default()).unwrap();
        assert_eq!(client.retry_attempts, 5);
        assert!((client.retry_backoff)(1) <= 5_000);
        assert!((client.retry_backoff)(100) <= 5_000);
    }

    fn ping_request() -> Request {
        Request {
            body: json!(["PING"]),
            path: None,
            headers: None,
            on_message: None,
            streaming: false,
            cancelled: None,
        }
    }

    #[tokio::test]
    async fn not_modified_is_a_null_result_and_refreshes_the_sync_token() {
        let base_url = mock_server(
            "HTTP/1.1 304 Not Modified\r\nWalsy-Sync-Token: next-token\r\nConnection: close\r\n\r\n"
                .to_owned(),
        )
        .await;
        let client = test_client(&base_url);

        let response = client.request(ping_request()).await.unwrap();
        assert_eq!(response.result, Some(Value::Null));
        assert!(response.error.is_none());
        assert_eq!(client.sync_token().as_deref(), Some("next-token"));
    }

    #[tokio::test]
    async fn not_modified_without_sync_token_keeps_the_previous_token() {
        let base_url =
            mock_server("HTTP/1.1 304 Not Modified\r\nConnection: close\r\n\r\n".to_owned()).await;
        let client = test_client(&base_url);
        client.set_sync_token(Some("previous-token".into()));

        let response = client.request(ping_request()).await.unwrap();
        assert_eq!(response.result, Some(Value::Null));
        assert_eq!(client.sync_token().as_deref(), Some("previous-token"));
    }

    #[tokio::test]
    async fn server_error_exposes_the_status_code_and_body() {
        let body = r#"{"error":"boom"}"#;
        let base_url = mock_server(format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await;
        let client = test_client(&base_url);

        let error = match client.request(ping_request()).await {
            Ok(_) => panic!("expected an error response"),
            Err(error) => error,
        };
        assert_eq!(error.name(), "WalsyError");
        match error {
            WalsyError::Status { code, ref message } => {
                assert_eq!(code, 500);
                assert!(message.contains("500"));
                assert!(message.contains("boom"));
            }
            other => panic!("expected a status error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn large_error_body_is_truncated_but_keeps_status_and_message() {
        let padding = "x".repeat(500_000);
        let body = format!(r#"{{"error":"boom","padding":"{padding}"}}"#);
        let base_url = mock_server(format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await;
        let client = test_client(&base_url);

        let error = match client.request(ping_request()).await {
            Ok(_) => panic!("expected an error response"),
            Err(error) => error,
        };
        let WalsyError::Status { code, message } = error else {
            panic!("expected a status error");
        };
        assert_eq!(code, 500);
        assert!(message.contains("500"), "status kept: {message}");
        assert!(message.contains("boom"), "server error kept: {message}");
        assert!(
            message.chars().count() < 400,
            "message must not echo the whole body: {} chars",
            message.chars().count()
        );
    }

    #[tokio::test]
    async fn large_non_json_error_body_is_truncated() {
        let body = "e".repeat(500_000);
        let base_url = mock_server(format!(
            "HTTP/1.1 502 Bad Gateway\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await;
        let client = test_client(&base_url);

        let error = match client.request(ping_request()).await {
            Ok(_) => panic!("expected an error response"),
            Err(error) => error,
        };
        let message = error.text();
        assert!(message.contains("502"), "status kept");
        assert!(
            message.chars().count() < 400,
            "message must not echo the whole body: {} chars",
            message.chars().count()
        );
    }

    #[tokio::test]
    async fn accept_header_variants_take_the_event_stream_path() {
        for accept in [
            "text/event-stream; charset=utf-8",
            "application/json, text/event-stream",
        ] {
            let body = "data: hello\n\n";
            let base_url = mock_server(format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ))
            .await;
            let client = test_client(&base_url);
            let seen = Arc::new(Mutex::new(Vec::new()));
            let sink = seen.clone();
            let mut request = ping_request();
            request.headers = Some(vec![("Accept".into(), accept.into())]);
            request.on_message = Some(Arc::new(move |message| {
                sink.lock().unwrap().push(message);
            }));

            let response = client.request(request).await.unwrap();
            assert_eq!(response.result, Some(Value::Number(1.into())));
            for _ in 0..100 {
                if seen.lock().unwrap().as_slice() == ["hello"] {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert_eq!(
                seen.lock().unwrap().as_slice(),
                ["hello"],
                "accept {accept:?} must stream"
            );
        }
    }

    #[tokio::test]
    async fn event_stream_accept_with_json_response_is_parsed_as_json() {
        let body = r#"{"result":"ok"}"#;
        let base_url = mock_server(format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await;
        let client = test_client(&base_url);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = seen.clone();
        let mut request = ping_request();
        request.headers = Some(vec![("Accept".into(), "text/event-stream".into())]);
        request.on_message = Some(Arc::new(move |message| {
            sink.lock().unwrap().push(message);
        }));

        let response = client.request(request).await.unwrap();
        assert_eq!(response.result, Some(Value::String("ok".into())));
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn non_event_stream_accept_does_not_stream() {
        let body = "data: hello\n\n";
        let base_url = mock_server(format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ))
        .await;
        let client = test_client(&base_url);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = seen.clone();
        let mut request = ping_request();
        request.headers = Some(vec![("Accept".into(), "application/json".into())]);
        request.on_message = Some(Arc::new(move |message| {
            sink.lock().unwrap().push(message);
        }));

        assert!(client.request(request).await.is_err());
        assert!(seen.lock().unwrap().is_empty());
    }

    #[test]
    fn encodes_path_segments() {
        assert_eq!(encode_path_segment("a/b?c").unwrap(), "a%2Fb%3Fc");
        assert!(encode_path_segment("..").is_err());
    }

    #[test]
    fn event_stream_joins_multiline_data() {
        let mut parser = EventStreamParser::default();
        assert!(parser.feed("data: one\ndata: two\n").is_empty());
        assert_eq!(parser.feed("\n"), vec!["one\ntwo".to_owned()]);
    }

    #[test]
    fn event_stream_ignores_comments_and_unused_fields() {
        let mut parser = EventStreamParser::default();
        let messages = parser.feed(": ping\nevent: message\nid: 7\nretry: 100\ndata:payload\n\n");
        assert_eq!(messages, vec!["payload".to_owned()]);
    }

    #[test]
    fn event_stream_delivers_an_unterminated_block() {
        let mut parser = EventStreamParser::default();
        assert!(parser.feed("data: tail").is_empty());
        assert_eq!(parser.finish(), Some("tail".to_owned()));
        assert_eq!(parser.finish(), None);
    }

    #[test]
    fn event_stream_compacts_consumed_bytes() {
        let mut parser = EventStreamParser::default();
        assert_eq!(parser.feed("data: a\n\ndata: b"), vec!["a".to_owned()]);
        assert_eq!(parser.buffered(), "data: b".len());
        assert_eq!(parser.feed("\n\n"), vec!["b".to_owned()]);
        assert_eq!(parser.buffered(), 0);
    }

    #[test]
    fn event_stream_accepts_crlf_framing() {
        let mut parser = EventStreamParser::default();
        assert!(parser.feed("data: one\r").is_empty());
        assert_eq!(
            parser.feed("\ndata: two\r\n\r\n"),
            vec!["one\ntwo".to_owned()]
        );
    }

    #[test]
    fn event_stream_accepts_cr_only_framing() {
        let mut parser = EventStreamParser::default();
        assert_eq!(
            parser.feed("data: one\r\rdata: two\r\r"),
            vec!["one".to_owned()]
        );
        assert_eq!(parser.finish(), Some("two".to_owned()));
    }

    #[test]
    fn event_stream_crlf_split_across_chunks() {
        let mut parser = EventStreamParser::default();
        assert!(parser.feed("data: one\r").is_empty());
        assert!(parser.feed("\n\r").is_empty());
        assert_eq!(parser.feed("\n"), vec!["one".to_owned()]);
        assert_eq!(parser.buffered(), 0);
    }

    #[test]
    fn event_stream_accept_value_is_parsed_leniently() {
        assert!(accepts_event_stream("text/event-stream"));
        assert!(accepts_event_stream(" TEXT/Event-Stream ; charset=utf-8"));
        assert!(accepts_event_stream("application/json, text/event-stream"));
        assert!(accepts_event_stream("text/event-stream,application/json"));
        assert!(!accepts_event_stream("application/json"));
        assert!(!accepts_event_stream("text/event-streaming"));
        assert!(!accepts_event_stream(""));
    }

    #[test]
    fn utf8_ready_prefix_holds_an_incomplete_tail() {
        assert_eq!(utf8_ready_prefix(b""), 0);
        assert_eq!(utf8_ready_prefix(b"abc"), 3);
        assert_eq!(utf8_ready_prefix(b"caf\xC3"), 3);
        assert_eq!(utf8_ready_prefix(b"caf\xC3\xA9"), 5);
        assert_eq!(utf8_ready_prefix(b"\xE2\x82"), 0);
        assert_eq!(utf8_ready_prefix(b"\xE2\x82\xAC"), 3);
        assert_eq!(utf8_ready_prefix(b"\xF0\x9F\x98"), 0);
        assert_eq!(utf8_ready_prefix(b"\xF0\x9F\x98\x80"), 4);
    }

    #[test]
    fn chunked_multibyte_text_is_not_cut_into_replacement_characters() {
        let mut parser = EventStreamParser::default();
        let mut pending = Vec::new();
        let mut messages = Vec::new();
        let chunks: [&[u8]; 4] = [b"data: ", b"\xE2", b"\x82", b"\xAC\n\n"];
        for chunk in chunks {
            messages.extend(feed_utf8_chunk(&mut parser, &mut pending, chunk));
        }
        assert!(pending.is_empty());
        assert_eq!(messages, vec!["€".to_owned()]);
        assert_eq!(parser.finish(), None);
    }

    #[test]
    fn sync_token_header_is_skipped_when_empty() {
        let mut headers: Headers = vec![("Content-Type".into(), "application/json".into())];
        apply_sync_token(&mut headers, "");
        assert_eq!(headers.len(), 1);
        apply_sync_token(&mut headers, "token-1");
        apply_sync_token(&mut headers, "token-2");
        assert_eq!(
            headers,
            vec![
                ("Content-Type".into(), "application/json".into()),
                ("Walsy-Sync-Token".into(), "token-2".into()),
            ]
        );
    }

    #[test]
    fn telemetry_values_are_not_duplicated() {
        let mut headers: Headers = vec![("Walsy-Telemetry-Runtime".into(), "rust, rust".into())];
        merge_telemetry_header(&mut headers, "Walsy-Telemetry-Runtime", "  rust  ");
        assert_eq!(
            headers,
            vec![("Walsy-Telemetry-Runtime".into(), "rust, rust".into())]
        );
        merge_telemetry_header(&mut headers, "Walsy-Telemetry-Runtime", "tokio");
        assert_eq!(
            headers,
            vec![("Walsy-Telemetry-Runtime".into(), "rust, rust,tokio".into())]
        );
    }
}
