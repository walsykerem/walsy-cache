use std::collections::{HashMap, HashSet};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use crate::command::{Cmd, MessageHandler, StreamOptions};
use crate::error::WalsyError;
use crate::util::parse_json;
use crate::walsy::Walsy;

type Listener = Arc<dyn Fn(Value) + Send + Sync>;
type Listeners = Arc<Mutex<HashMap<String, Vec<Listener>>>>;

/// An in-progress subscription. Register handlers with [`Subscriber::on`],
/// then call [`Subscriber::start`]. Requires `tokio` for the background reader.
pub struct Subscriber<'a> {
    client: &'a Walsy,
    names: Arc<Mutex<Vec<String>>>,
    pattern: bool,
    listeners: Listeners,
    muted: Arc<Mutex<HashSet<String>>>,
    cancelled: Arc<AtomicBool>,
}

impl Walsy {
    pub fn subscribe(
        &self,
        channels: impl IntoIterator<Item = impl Into<String>>,
    ) -> Subscriber<'_> {
        Subscriber {
            client: self,
            names: Arc::new(Mutex::new(channels.into_iter().map(Into::into).collect())),
            pattern: false,
            listeners: Arc::new(Mutex::new(HashMap::new())),
            muted: Arc::new(Mutex::new(HashSet::new())),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn psubscribe(
        &self,
        patterns: impl IntoIterator<Item = impl Into<String>>,
    ) -> Subscriber<'_> {
        Subscriber {
            client: self,
            names: Arc::new(Mutex::new(patterns.into_iter().map(Into::into).collect())),
            pattern: true,
            listeners: Arc::new(Mutex::new(HashMap::new())),
            muted: Arc::new(Mutex::new(HashSet::new())),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl<'a> Subscriber<'a> {
    /// Registers a handler for `event`. Event names: `message`, `message:<channel>`,
    /// `pmessage`, `pmessage:<pattern>`, `subscribe`, `psubscribe`, `unsubscribe`,
    /// `punsubscribe`, `error`.
    pub fn on(
        &self,
        event: impl Into<String>,
        listener: impl Fn(Value) + Send + Sync + 'static,
    ) -> &Self {
        let mut listeners = self.listeners.lock().unwrap();
        listeners
            .entry(event.into())
            .or_default()
            .push(Arc::new(listener));
        self
    }

    pub fn remove_all_listeners(&self) {
        self.listeners.lock().unwrap().clear();
    }

    pub fn get_subscribed_channels(&self) -> Vec<String> {
        self.names.lock().unwrap().clone()
    }

    /// Stops delivering messages. All channels share one stream, so this cancels
    /// the whole subscription.
    pub fn unsubscribe(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.names.lock().unwrap().clear();
        self.remove_all_listeners();
    }

    /// Stops delivering messages for the given channels or patterns. The other
    /// subscriptions stay active and the listeners stay registered.
    pub fn unsubscribe_channels(&self, channels: impl IntoIterator<Item = impl Into<String>>) {
        let mut names = self.names.lock().unwrap();
        let mut muted = self.muted.lock().unwrap();
        for channel in channels {
            let channel = channel.into();
            if let Some(index) = names.iter().position(|name| name == &channel) {
                names.remove(index);
                muted.insert(channel);
            }
        }
    }

    /// Sends the subscription request. Messages are delivered on a background task.
    pub async fn start(&self) -> Result<Value, WalsyError> {
        let names = self.names.lock().unwrap().clone();
        let prefix = if self.pattern {
            "psubscribe"
        } else {
            "subscribe"
        };
        let headers = vec![
            ("Accept".to_owned(), "text/event-stream".to_owned()),
            ("Cache-Control".to_owned(), "no-cache".to_owned()),
            ("Connection".to_owned(), "keep-alive".to_owned()),
        ];
        let listeners = self.listeners.clone();
        let muted = self.muted.clone();
        let is_pattern = self.pattern;
        let automatic_deserialization = self.client.options.automatic_deserialization;
        let handler: MessageHandler = Arc::new(move |data| {
            handle_message(
                &listeners,
                &muted,
                &data,
                is_pattern,
                automatic_deserialization,
            );
        });
        // The source opens one stream per channel and keeps the name in the path.
        let mut outcome = None;
        for name in names {
            let cmd = Cmd::new(vec![], self.client.options.exec_options())
                .with_path(vec![prefix.to_owned(), name])
                .with_headers(headers.clone())
                .with_stream(StreamOptions {
                    on_message: handler.clone(),
                    cancelled: self.cancelled.clone(),
                });
            let result = self.client.run_value(cmd).await;
            if let Err(error) = &result {
                dispatch(
                    &self.listeners,
                    "error",
                    json!({ "name": error.name(), "message": error.to_string() }),
                );
            }
            if outcome.is_none() {
                outcome = Some(result);
            }
        }
        outcome.unwrap_or(Ok(Value::Null))
    }
}

fn dispatch(listeners: &Listeners, event: &str, data: Value) {
    let handlers = listeners
        .lock()
        .unwrap()
        .get(event)
        .cloned()
        .unwrap_or_default();
    for handler in handlers {
        handler(data.clone());
    }
}

fn parsed_message(text: &str, automatic_deserialization: bool) -> Value {
    if automatic_deserialization {
        parse_json(text).unwrap_or_else(|_| Value::String(text.to_owned()))
    } else {
        Value::String(text.to_owned())
    }
}

/// Splits `type,pattern?,channel,message` and dispatches the event the way the
/// source client does.
fn handle_message(
    listeners: &Listeners,
    muted: &Arc<Mutex<HashSet<String>>>,
    raw: &str,
    is_pattern: bool,
    automatic_deserialization: bool,
) {
    let text = raw
        .strip_prefix("data:")
        .map(str::trim_start)
        .unwrap_or(raw);
    let Some(first) = text.find(',') else { return };
    let Some(second) = text[first + 1..].find(',').map(|index| first + 1 + index) else {
        return;
    };
    let kind = &text[..first];

    if is_pattern && kind == "pmessage" {
        let Some(third) = text[second + 1..].find(',').map(|index| second + 1 + index) else {
            return;
        };
        let pattern = &text[first + 1..second];
        let channel = &text[second + 1..third];
        if muted.lock().unwrap().contains(pattern) {
            return;
        }
        let message = parsed_message(&text[third + 1..], automatic_deserialization);
        let data = json!({ "pattern": pattern, "channel": channel, "message": message });
        dispatch(listeners, "pmessage", data.clone());
        dispatch(listeners, &format!("pmessage:{pattern}"), data);
        return;
    }

    let channel = &text[first + 1..second];
    let rest = &text[second + 1..];
    if matches!(
        kind,
        "subscribe" | "psubscribe" | "unsubscribe" | "punsubscribe"
    ) {
        let count = rest
            .trim()
            .parse::<i64>()
            .map(|count| json!(count))
            .unwrap_or(Value::Null);
        dispatch(listeners, kind, count);
        return;
    }

    if muted.lock().unwrap().contains(channel) {
        return;
    }
    let message = parsed_message(rest, automatic_deserialization);
    let data = json!({ "channel": channel, "message": message });
    dispatch(listeners, kind, data.clone());
    dispatch(listeners, &format!("{kind}:{channel}"), data);
}
