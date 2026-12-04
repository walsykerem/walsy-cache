use std::fmt;

/// Error returned by the client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalsyError {
    /// An error reported by the server or by the client itself.
    Message(String),
    /// The configured base URL is not valid.
    Url(String),
    /// The response body was not valid JSON.
    Json(String),
    /// The server answered with a non-success status (304 excepted).
    Status { code: u16, message: String },
}

impl WalsyError {
    pub fn message<S: Into<String>>(message: S) -> Self {
        Self::Message(message.into())
    }

    /// The error text without any type prefix.
    pub fn text(&self) -> &str {
        match self {
            Self::Message(m) | Self::Url(m) | Self::Json(m) => m,
            Self::Status { message, .. } => message,
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Message(_) | Self::Status { .. } => "WalsyError",
            Self::Url(_) => "UrlError",
            Self::Json(_) => "WalsyJSONParseError",
        }
    }
}

impl fmt::Display for WalsyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text())
    }
}

impl std::error::Error for WalsyError {}

impl From<serde_json::Error> for WalsyError {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error.to_string())
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn url_error(url: &str) -> WalsyError {
    WalsyError::Url(format!(
        "Walsy client was passed an invalid URL. You should pass a URL starting with https. Received: \"{url}\". "
    ))
}

/// Longest server body echoed back in an error; keeps a multi-megabyte
/// response from becoming part of the caller-visible message.
#[cfg(not(target_arch = "wasm32"))]
const BODY_LIMIT: usize = 200;

#[cfg(not(target_arch = "wasm32"))]
fn truncate_body(body: &str) -> String {
    if body.chars().count() > BODY_LIMIT {
        format!("{}...", body.chars().take(BODY_LIMIT).collect::<String>())
    } else {
        body.to_owned()
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn status_error(code: u16, body: &str, command: &str) -> WalsyError {
    WalsyError::Status {
        code,
        message: format!(
            "status {code}: {}, command was: {command}",
            truncate_body(body)
        ),
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn json_parse_error(body: &str) -> WalsyError {
    WalsyError::Json(format!(
        "Unable to parse response body: {}",
        truncate_body(body)
    ))
}
