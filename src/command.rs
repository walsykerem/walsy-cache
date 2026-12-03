use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Instant;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::error::WalsyError;
use crate::http::{Request, Requester};
use crate::util::parse_response;

/// Callback invoked for each `data:` line of a streaming response.
pub type MessageHandler = Arc<dyn Fn(String) + Send + Sync>;

/// Options shared by every command built by a client.
#[derive(Debug, Clone, Copy)]
pub struct ExecOptions {
    pub automatic_deserialization: bool,
    pub latency_logging: bool,
}

impl Default for ExecOptions {
    fn default() -> Self {
        Self {
            automatic_deserialization: true,
            latency_logging: false,
        }
    }
}

#[derive(Clone)]
pub struct StreamOptions {
    pub on_message: MessageHandler,
    pub cancelled: Arc<AtomicBool>,
}

#[derive(Clone)]
pub struct Deserializer(pub Arc<dyn Fn(Value) -> Value + Send + Sync>);

/// A single command ready to be executed.
#[derive(Clone)]
pub struct Cmd {
    pub args: Vec<Value>,
    pub path: Option<Vec<String>>,
    pub headers: Option<Vec<(String, String)>>,
    pub stream: Option<StreamOptions>,
    pub deser: Option<Deserializer>,
    pub options: ExecOptions,
}

impl Cmd {
    pub fn new(args: Vec<Value>, options: ExecOptions) -> Self {
        Self {
            args,
            path: None,
            headers: None,
            stream: None,
            deser: None,
            options,
        }
    }

    pub fn with_path(mut self, path: Vec<String>) -> Self {
        self.path = Some(path);
        self
    }

    pub fn with_headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.headers = Some(headers);
        self
    }

    pub fn with_deserializer(mut self, deserializer: fn(Value) -> Value) -> Self {
        self.deser = Some(Deserializer(Arc::new(deserializer)));
        self
    }

    pub fn with_deserializer_fn(
        mut self,
        deserializer: impl Fn(Value) -> Value + Send + Sync + 'static,
    ) -> Self {
        self.deser = Some(Deserializer(Arc::new(deserializer)));
        self
    }

    pub fn with_stream(mut self, stream: StreamOptions) -> Self {
        self.stream = Some(stream);
        self
    }

    pub fn raw_name(&self) -> String {
        self.args
            .first()
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned()
    }

    pub fn name(&self) -> String {
        self.raw_name().to_lowercase()
    }

    /// Lowercase key used to classify a command for the auto pipeline:
    /// `"json.arrlen"` for dotted names and `"function.list"` for
    /// two-word server commands.
    pub fn read_key(&self) -> String {
        let name = self.name();
        if name.contains('.') {
            return name;
        }
        if matches!(
            name.as_str(),
            "script" | "function" | "client" | "command" | "ft"
        ) {
            if let Some(sub) = self.args.get(1).and_then(Value::as_str) {
                return format!("{name}.{}", sub.to_lowercase());
            }
        }
        name
    }

    pub fn body(&self) -> Value {
        Value::Array(self.args.iter().cloned().map(serialize).collect())
    }

    /// Applies the command deserializer and returns the raw value.
    pub fn deserialize(&self, result: Value) -> Value {
        if !self.options.automatic_deserialization {
            return result;
        }
        match &self.deser {
            Some(deserializer) => (deserializer.0)(result),
            None => parse_response(result),
        }
    }

    pub async fn exec_raw(self, client: &Arc<dyn Requester>) -> Result<Value, WalsyError> {
        let started = Instant::now();
        let name = self.name();
        let response = client
            .request(Request {
                body: self.body(),
                path: self.path.clone(),
                headers: self.headers.clone(),
                on_message: self.stream.as_ref().map(|s| s.on_message.clone()),
                streaming: self.stream.is_some(),
                cancelled: self.stream.as_ref().map(|s| s.cancelled.clone()),
            })
            .await?;

        if let Some(error) = response.error {
            return Err(WalsyError::message(error));
        }
        let result = response
            .result
            .ok_or_else(|| WalsyError::message("Request did not return a result"))?;

        if self.options.latency_logging {
            let elapsed = started.elapsed().as_secs_f64() * 1000.0;
            println!(
                "Latency for \u{1B}[38;2;19;185;39m{}\u{1B}[0m: \u{1B}[38;2;0;255;255m{elapsed:.2} ms\u{1B}[0m",
                name.to_uppercase()
            );
        }

        Ok(self.deserialize(result))
    }

    pub async fn exec<T: DeserializeOwned>(
        self,
        client: &Arc<dyn Requester>,
    ) -> Result<T, WalsyError> {
        let value = self.exec_raw(client).await?;
        serde_json::from_value(value).map_err(WalsyError::from)
    }
}

/// Serializes one argument the way the wire format expects it: strings,
/// numbers and booleans are sent as-is, everything else as JSON text (`null`
/// included, matching the reference client).
pub fn serialize(value: Value) -> Value {
    let value = crate::util::normalize_numbers(value);
    match &value {
        Value::String(_) | Value::Number(_) | Value::Bool(_) => value,
        _ => Value::String(value.to_string()),
    }
}

pub async fn exec<T: DeserializeOwned>(
    client: &Arc<dyn Requester>,
    command: Cmd,
) -> Result<T, WalsyError> {
    command.exec(client).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cmd(args: Vec<Value>) -> Cmd {
        Cmd::new(args, ExecOptions::default())
    }

    #[test]
    fn body_serializes_compound_and_null_arguments() {
        let command = cmd(vec![
            json!("JSON.SET"),
            json!("k"),
            json!("$"),
            json!({ "a": 1 }),
            Value::Null,
        ]);
        assert_eq!(
            command.body(),
            json!(["JSON.SET", "k", "$", "{\"a\":1}", "null"])
        );
    }

    #[test]
    fn automatic_deserialization_off_skips_every_deserializer() {
        let options = ExecOptions {
            automatic_deserialization: false,
            ..ExecOptions::default()
        };
        let command = Cmd::new(vec![json!("HGETALL"), json!("k")], options)
            .with_deserializer_fn(|value| json!({ "custom": value }));
        assert_eq!(command.deserialize(json!(["f", "1"])), json!(["f", "1"]));
    }
}
