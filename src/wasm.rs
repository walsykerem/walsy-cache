//! WebAssembly-friendly helpers for the walsy HTTP wire protocol.
//!
//! The native [`crate::HttpClient`] and [`crate::Walsy`] types are not
//! available on `wasm32-unknown-unknown` because they depend on `reqwest` and
//! `tokio`.  The on-the-wire contract is unchanged, so a browser or Node
//! client can talk to the same endpoint with `fetch`:
//!
//! ```text
//! // Single command:
//! //   POST <base_url>
//! //   body: ["SET", "key", "value"]
//! //   response: { "result": "OK" }
//! //
//! // Batched commands:
//! //   body: [["GET", "a"], ["GET", "b"]]
//! //   response: [{ "result": ... }, { "result": ... }]
//! ```
//!
//! Values are serialized exactly like the native client: strings, numbers and
//! booleans are sent as-is, everything else is sent as its JSON text.

use serde_json::Value;

/// Builds the JSON request body for a single command, mirroring
/// [`crate::command::Cmd::body`] on the native target.
pub fn command_body(args: Vec<Value>) -> Value {
    Value::Array(args)
}

/// A small, dependency-free request builder usable from WASM hosts.
#[derive(Debug, Clone, Default)]
pub struct WasmRequest {
    pub method: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl WasmRequest {
    pub fn new() -> Self {
        Self {
            method: "POST".to_owned(),
            ..Self::default()
        }
    }

    /// Sets the target URL. Accepts `&str`, `String`, ...
    pub fn url(mut self, url: impl AsRef<str>) -> Self {
        self.url = url.as_ref().to_owned();
        self
    }

    /// Adds a header. The key is taken as text, the value as bytes (UTF-8
    /// text is the common case and is accepted via `&str`).
    pub fn header(mut self, key: impl AsRef<str>, value: impl AsRef<[u8]>) -> Self {
        let value = String::from_utf8_lossy(value.as_ref()).into_owned();
        self.headers.push((key.as_ref().to_owned(), value));
        self
    }

    /// Sets the request body from bytes.
    pub fn body(mut self, body: impl AsRef<[u8]>) -> Self {
        self.body = body.as_ref().to_vec();
        self
    }

    /// Sets the request body from text.
    pub fn body_text(mut self, body: impl AsRef<str>) -> Self {
        self.body = body.as_ref().as_bytes().to_vec();
        self
    }
}
