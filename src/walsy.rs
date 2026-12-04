use std::sync::Arc;

use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::command::{Cmd, ExecOptions};
use crate::error::WalsyError;
use crate::http::{
    HttpClient, HttpClientConfig, MiddlewareClient, MiddlewareFn, MiddlewareHook, Requester,
    Telemetry,
};
use crate::pipeline::{AutoPipeline, Pipeline};

/// Options for a [`Walsy`] handle.
#[derive(Debug, Clone, Copy)]
pub struct WalsyOptions {
    pub automatic_deserialization: bool,
    pub latency_logging: bool,
    pub enable_telemetry: bool,
    pub enable_auto_pipelining: bool,
    pub read_your_writes: Option<bool>,
}

impl Default for WalsyOptions {
    fn default() -> Self {
        Self {
            automatic_deserialization: true,
            latency_logging: false,
            enable_telemetry: true,
            enable_auto_pipelining: true,
            read_your_writes: None,
        }
    }
}

impl WalsyOptions {
    pub fn exec_options(&self) -> ExecOptions {
        ExecOptions {
            automatic_deserialization: self.automatic_deserialization,
            latency_logging: self.latency_logging,
        }
    }
}

#[derive(Clone)]
pub struct Walsy {
    pub(crate) client: Arc<dyn Requester>,
    pub(crate) middleware: MiddlewareHook,
    pub(crate) options: WalsyOptions,
    pub(crate) auto: Option<Arc<AutoPipeline>>,
    pub(crate) telemetry_enabled: bool,
}

impl Walsy {
    pub fn new(client: Arc<dyn Requester>, options: WalsyOptions) -> Self {
        if let Some(read_your_writes) = options.read_your_writes {
            client.set_read_your_writes(read_your_writes);
        }
        let middleware = MiddlewareHook::default();
        let client: Arc<dyn Requester> =
            Arc::new(MiddlewareClient::new(client, middleware.clone()));
        // Concurrent commands are batched unless auto pipelining is disabled.
        let auto = options
            .enable_auto_pipelining
            .then(|| Arc::new(AutoPipeline::new(client.clone(), options)));
        Self {
            client,
            middleware,
            options,
            auto,
            telemetry_enabled: options.enable_telemetry,
        }
    }

    /// Builds a client from `WALSY_REST_URL` and `WALSY_REST_TOKEN`.
    pub fn from_env(mut config: HttpClientConfig) -> Result<Self, WalsyError> {
        let url = std::env::var("WALSY_REST_URL").unwrap_or_default();
        let token = std::env::var("WALSY_REST_TOKEN").unwrap_or_default();
        if url.is_empty() {
            eprintln!("[Walsy] Unable to find environment variable: `WALSY_REST_URL`");
        }
        if token.is_empty() {
            eprintln!("[Walsy] Unable to find environment variable: `WALSY_REST_TOKEN`");
        }
        config.base_url = url;
        config
            .headers
            .push(("authorization".into(), format!("Bearer {token}")));
        let client = HttpClient::new(config)?;
        Ok(Self::new(Arc::new(client), WalsyOptions::default()))
    }

    /// Wraps a middleware around every request.
    pub fn use_middleware(&self, middleware: MiddlewareFn) {
        self.middleware.push(middleware);
    }

    pub fn client(&self) -> &Arc<dyn Requester> {
        &self.client
    }

    pub fn read_your_writes_sync_token(&self) -> Option<String> {
        self.client.sync_token()
    }

    pub fn set_read_your_writes_sync_token(&self, token: Option<String>) {
        self.client.set_sync_token(token);
    }

    /// Keeps automatic batching enabled; a no-op unless the option was turned off.
    pub fn auto_pipeline(&mut self) -> &mut Self {
        if self.auto.is_none() && self.options.enable_auto_pipelining {
            self.auto = Some(Arc::new(AutoPipeline::new(
                self.client.clone(),
                self.options,
            )));
        }
        self
    }

    pub fn pipeline(&self) -> Pipeline {
        Pipeline::new(self.client.clone(), self.options, false)
    }

    pub fn multi(&self) -> Pipeline {
        Pipeline::new(self.client.clone(), self.options, true)
    }

    pub fn add_telemetry(&self, telemetry: Telemetry) {
        if self.telemetry_enabled {
            self.client.merge_telemetry(telemetry);
        }
    }

    pub fn exec<T: DeserializeOwned>(
        &self,
        args: impl IntoIterator<Item = Value>,
    ) -> impl std::future::Future<Output = Result<T, WalsyError>> + '_ {
        let mut command = Vec::new();
        for arg in args {
            command.push(crate::command::serialize(arg));
        }
        let cmd = Cmd::new(command, self.options.exec_options());
        async move { self.run(cmd).await }
    }

    pub(crate) fn build(&self, args: Vec<Value>) -> Cmd {
        Cmd::new(args, self.options.exec_options())
    }

    pub(crate) async fn run<T: DeserializeOwned>(&self, cmd: Cmd) -> Result<T, WalsyError> {
        let value = self.run_value(cmd).await?;
        serde_json::from_value(value).map_err(WalsyError::from)
    }

    pub(crate) async fn run_value(&self, cmd: Cmd) -> Result<Value, WalsyError> {
        if let Some(auto) = &self.auto {
            // Streamed commands subscribing to an event feed never batch.
            if cmd.stream.is_some() {
                return cmd.exec_raw(&self.client).await;
            }
            let key = cmd.read_key();
            if !EXCLUDED_COMMANDS.contains(&key.as_str()) {
                let is_read = READ_COMMANDS.contains(&key.as_str());
                return auto.send(cmd, is_read).await;
            }
        }
        cmd.exec_raw(&self.client).await
    }
}

/// Commands that are never batched by the auto pipeline.
pub(crate) const EXCLUDED_COMMANDS: &[&str] = &[
    "scan",
    "keys",
    "flushdb",
    "flushall",
    "dbsize",
    "hscan",
    "hgetall",
    "hkeys",
    "lrange",
    "sscan",
    "smembers",
    "xrange",
    "xrevrange",
    "zscan",
    "zrange",
    "exec",
    "subscribe",
    "psubscribe",
];

/// Commands that may share a read pipeline. Keys are lowercase wire names.
pub(crate) const READ_COMMANDS: &[&str] = &[
    "arcount",
    "arget",
    "argetrange",
    "argrep",
    "arinfo",
    "arlastitems",
    "arlen",
    "armget",
    "arnext",
    "arop",
    "arscan",
    "get",
    "getrange",
    "mget",
    "strlen",
    "bitcount",
    "bitpos",
    "getbit",
    "hexists",
    "hget",
    "hgetall",
    "hkeys",
    "hlen",
    "hmget",
    "hrandfield",
    "hscan",
    "hstrlen",
    "httl",
    "hvals",
    "hexpiretime",
    "hpexpiretime",
    "hpttl",
    "lindex",
    "llen",
    "lpos",
    "lrange",
    "scard",
    "sdiff",
    "sinter",
    "sintercard",
    "sismember",
    "smembers",
    "smismember",
    "srandmember",
    "sscan",
    "sunion",
    "zcard",
    "zcount",
    "zlexcount",
    "zmscore",
    "zrange",
    "zrank",
    "zrevrank",
    "zscan",
    "zscore",
    "zunion",
    "exists",
    "type",
    "ttl",
    "pttl",
    "randomkey",
    "touch",
    "pfcount",
    "xinfo",
    "xlen",
    "xpending",
    "xrange",
    "xread",
    "xrevrange",
    "geodist",
    "geohash",
    "geopos",
    "geosearch",
    "script.exists",
    "dbsize",
    "echo",
    "ping",
    "time",
    "scan",
    "keys",
    "json.arrindex",
    "json.arrlen",
    "json.objkeys",
    "json.objlen",
    "json.resp",
    "function.list",
    "function.stats",
    "json.get",
    "json.mget",
    "eval_ro",
    "evalsha_ro",
    "fcall_ro",
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_set_has_expected_size() {
        // The read set has 92 entries, among them `json.get` and `json.mget`,
        // which are classified as read commands.
        assert_eq!(READ_COMMANDS.len(), 92);
    }

    #[test]
    fn excluded_commands_stay_excluded() {
        // These names appear in both sets; `run_value` checks EXCLUDED_COMMANDS
        // first, so the overlap never reaches the read lane.
        for name in [
            "dbsize",
            "hgetall",
            "hkeys",
            "hscan",
            "keys",
            "lrange",
            "scan",
            "smembers",
            "sscan",
            "xrange",
            "xrevrange",
            "zrange",
            "zscan",
        ] {
            assert!(EXCLUDED_COMMANDS.contains(&name), "{name} is not excluded");
            assert!(
                READ_COMMANDS.contains(&name),
                "{name} is missing from read set"
            );
        }
    }

    #[test]
    fn namespaced_reads_resolve_to_the_read_lane() {
        let json_arrlen = Cmd::new(
            vec![
                Value::String("JSON.ARRLEN".into()),
                Value::String("k".into()),
            ],
            ExecOptions::default(),
        );
        assert!(READ_COMMANDS.contains(&json_arrlen.read_key().as_str()));

        let function_list = Cmd::new(
            vec![
                Value::String("FUNCTION".into()),
                Value::String("LIST".into()),
            ],
            ExecOptions::default(),
        );
        assert!(READ_COMMANDS.contains(&function_list.read_key().as_str()));
    }

    use crate::http::{Request, Response};
    use std::sync::Mutex;

    struct RecordingRequester {
        seen: Arc<Mutex<Vec<Value>>>,
    }

    #[async_trait::async_trait]
    impl Requester for RecordingRequester {
        async fn request(&self, req: Request) -> Result<Response, crate::error::WalsyError> {
            self.seen.lock().unwrap().push(req.body.clone());
            Ok(Response {
                result: Some(Value::String("OK".into())),
                error: None,
            })
        }
    }

    struct ReadYourWritesRequester {
        enabled: Arc<std::sync::atomic::AtomicBool>,
        sets: Arc<Mutex<Vec<bool>>>,
    }

    #[async_trait::async_trait]
    impl Requester for ReadYourWritesRequester {
        async fn request(&self, _req: Request) -> Result<Response, crate::error::WalsyError> {
            Ok(Response {
                result: Some(Value::String("OK".into())),
                error: None,
            })
        }

        fn set_read_your_writes(&self, enabled: bool) {
            self.sets.lock().unwrap().push(enabled);
            self.enabled
                .store(enabled, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn new_only_overrides_read_your_writes_when_explicit() {
        let enabled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sets = Arc::new(Mutex::new(Vec::new()));
        let requester = Arc::new(ReadYourWritesRequester {
            enabled: enabled.clone(),
            sets: sets.clone(),
        });
        let options = WalsyOptions {
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        };
        let _client = Walsy::new(requester, options);
        assert!(sets.lock().unwrap().is_empty());
        assert!(!enabled.load(std::sync::atomic::Ordering::Relaxed));

        let enabled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sets = Arc::new(Mutex::new(Vec::new()));
        let requester = Arc::new(ReadYourWritesRequester {
            enabled: enabled.clone(),
            sets: sets.clone(),
        });
        let options = WalsyOptions {
            read_your_writes: Some(false),
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        };
        let _client = Walsy::new(requester, options);
        assert_eq!(*sets.lock().unwrap(), vec![false]);
        assert!(!enabled.load(std::sync::atomic::Ordering::Relaxed));
    }

    #[tokio::test]
    async fn middleware_wraps_every_request() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let options = WalsyOptions {
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        };
        let client = Walsy::new(Arc::new(RecordingRequester { seen: seen.clone() }), options);
        client.use_middleware(Arc::new(
            |req: Request,
             next: Arc<dyn Requester>|
             -> futures_util::future::BoxFuture<
                'static,
                Result<Response, crate::error::WalsyError>,
            > {
                Box::pin(async move {
                    let mut req = req;
                    req.body = serde_json::json!(["GET", "patched"]);
                    next.request(req).await
                })
            },
        ));
        let _ = client.get("k").await;
        assert_eq!(
            *seen.lock().unwrap(),
            vec![serde_json::json!(["GET", "patched"])]
        );
    }

    #[tokio::test]
    async fn wire_counts_are_deterministic_without_clock() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let options = WalsyOptions {
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        };
        let client = Walsy::new(Arc::new(RecordingRequester { seen: seen.clone() }), options);
        client.get("a").await.unwrap();
        client.get("b").await.unwrap();

        let bodies = seen.lock().unwrap().clone();
        assert_eq!(bodies.len(), 2);
        let args: usize = bodies
            .iter()
            .map(|body| body.as_array().map(Vec::len).unwrap_or(0))
            .sum();
        assert_eq!(args, 4);
        let bytes: usize = bodies.iter().map(|body| body.to_string().len()).sum();
        assert_eq!(bytes, 22);
    }
}
