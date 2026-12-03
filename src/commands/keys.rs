use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::{deserialize_scan_response, deserialize_scan_with_types_response};
use crate::walsy::Walsy;

commands! {
    dbsize: "DBSIZE";
    keys: "KEYS", pattern;
    persist: "PERSIST", key;
    pttl: "PTTL", key;
    randomkey: "RANDOMKEY";
    rename: "RENAME", source, destination;
    renamenx: "RENAMENX", source, destination;
    ttl: "TTL", key;
}

fn flat(prefix: &str, values: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned())];
    args.extend(values);
    args
}

/// Conditional token accepted by the `expire` family, sent after the number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpireCondition {
    Nx,
    Xx,
    Gt,
    Lt,
}

impl ExpireCondition {
    pub fn token(self) -> &'static str {
        match self {
            ExpireCondition::Nx => "NX",
            ExpireCondition::Xx => "XX",
            ExpireCondition::Gt => "GT",
            ExpireCondition::Lt => "LT",
        }
    }
}

/// Options for [`Walsy::scan`].
#[derive(Debug, Clone, Default)]
pub struct ScanOptions {
    pub match_: Option<String>,
    pub count: Option<u64>,
    pub type_: Option<String>,
    /// Asks the server for a `key`/`type` pair per entry instead of plain keys.
    pub with_type: bool,
}

fn scan_args(cursor: Value, opts: &ScanOptions) -> Vec<Value> {
    let mut args = vec![json!("SCAN"), cursor];
    if let Some(pattern) = &opts.match_ {
        args.push(json!("MATCH"));
        args.push(json!(pattern));
    }
    if let Some(count) = opts.count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    // The two type forms are mutually exclusive on the wire.
    if opts.with_type {
        args.push(json!("WITHTYPE"));
    } else if let Some(kind) = opts.type_.as_deref().filter(|kind| !kind.is_empty()) {
        args.push(json!("TYPE"));
        args.push(json!(kind));
    }
    args
}

fn expire_args(
    command: &str,
    key: Value,
    number: i64,
    condition: Option<ExpireCondition>,
) -> Vec<Value> {
    let mut args = vec![json!(command), key, json!(number)];
    if let Some(condition) = condition {
        args.push(json!(condition.token()));
    }
    args
}

fn copy_args(source: Value, destination: Value, replace: bool) -> Vec<Value> {
    let mut args = vec![json!("COPY"), source, destination];
    if replace {
        args.push(json!("REPLACE"));
    }
    args
}

/// Maps the integer reply of `copy` onto the documented pair of words.
fn copy_reply(result: Value) -> Value {
    match result.as_i64() {
        Some(count) if count > 0 => json!("COPIED"),
        _ => json!("NOT_COPIED"),
    }
}

fn type_args(key: Value) -> Vec<Value> {
    vec![json!("TYPE"), key]
}

fn flush_args(command: &str, is_async: bool) -> Vec<Value> {
    let mut args = vec![json!(command)];
    if is_async {
        args.push(json!("ASYNC"));
    }
    args
}

impl Walsy {
    pub async fn del(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("DEL", keys.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn exists(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("EXISTS", keys.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn unlink(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("UNLINK", keys.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn touch(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("TOUCH", keys.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn flushall(&self, is_async: bool) -> Result<Value, WalsyError> {
        self.run_value(self.build(flush_args("FLUSHALL", is_async)))
            .await
    }

    pub async fn flushdb(&self, is_async: bool) -> Result<Value, WalsyError> {
        self.run_value(self.build(flush_args("FLUSHDB", is_async)))
            .await
    }

    pub async fn scan(
        &self,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> Result<Value, WalsyError> {
        let args = scan_args(cursor.into(), &opts);
        let cmd = if opts.with_type {
            self.build(args)
                .with_deserializer(deserialize_scan_with_types_response)
        } else {
            self.build(args)
                .with_deserializer(deserialize_scan_response)
        };
        self.run_value(cmd).await
    }

    pub async fn expire(
        &self,
        key: impl Into<Value>,
        seconds: i64,
        condition: Option<ExpireCondition>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(expire_args("EXPIRE", key.into(), seconds, condition)))
            .await
    }

    pub async fn expireat(
        &self,
        key: impl Into<Value>,
        timestamp: i64,
        condition: Option<ExpireCondition>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(expire_args("EXPIREAT", key.into(), timestamp, condition)))
            .await
    }

    pub async fn pexpire(
        &self,
        key: impl Into<Value>,
        milliseconds: i64,
        condition: Option<ExpireCondition>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(expire_args("PEXPIRE", key.into(), milliseconds, condition)))
            .await
    }

    pub async fn pexpireat(
        &self,
        key: impl Into<Value>,
        timestamp: i64,
        condition: Option<ExpireCondition>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(expire_args("PEXPIREAT", key.into(), timestamp, condition)))
            .await
    }

    pub async fn copy(
        &self,
        source: impl Into<Value>,
        destination: impl Into<Value>,
        replace: bool,
    ) -> Result<Value, WalsyError> {
        let args = copy_args(source.into(), destination.into(), replace);
        self.run_value(self.build(args).with_deserializer(copy_reply))
            .await
    }

    pub async fn type_(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        self.run_value(self.build(type_args(key.into()))).await
    }
}

impl Pipeline {
    pub fn del(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("DEL", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn exists(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("EXISTS", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn unlink(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("UNLINK", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn touch(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("TOUCH", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn flushall(&mut self, is_async: bool) -> &mut Self {
        let args = flush_args("FLUSHALL", is_async);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn flushdb(&mut self, is_async: bool) -> &mut Self {
        let args = flush_args("FLUSHDB", is_async);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn scan(&mut self, cursor: impl Into<Value>, opts: ScanOptions) -> &mut Self {
        let args = scan_args(cursor.into(), &opts);
        let options = self.command_options();
        let cmd = if opts.with_type {
            Cmd::new(args, options).with_deserializer(deserialize_scan_with_types_response)
        } else {
            Cmd::new(args, options).with_deserializer(deserialize_scan_response)
        };
        self.push(cmd)
    }

    pub fn expire(
        &mut self,
        key: impl Into<Value>,
        seconds: i64,
        condition: Option<ExpireCondition>,
    ) -> &mut Self {
        let args = expire_args("EXPIRE", key.into(), seconds, condition);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn expireat(
        &mut self,
        key: impl Into<Value>,
        timestamp: i64,
        condition: Option<ExpireCondition>,
    ) -> &mut Self {
        let args = expire_args("EXPIREAT", key.into(), timestamp, condition);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn pexpire(
        &mut self,
        key: impl Into<Value>,
        milliseconds: i64,
        condition: Option<ExpireCondition>,
    ) -> &mut Self {
        let args = expire_args("PEXPIRE", key.into(), milliseconds, condition);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn pexpireat(
        &mut self,
        key: impl Into<Value>,
        timestamp: i64,
        condition: Option<ExpireCondition>,
    ) -> &mut Self {
        let args = expire_args("PEXPIREAT", key.into(), timestamp, condition);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn copy(
        &mut self,
        source: impl Into<Value>,
        destination: impl Into<Value>,
        replace: bool,
    ) -> &mut Self {
        let args = copy_args(source.into(), destination.into(), replace);
        let options = self.command_options();
        self.push(Cmd::new(args, options).with_deserializer(copy_reply))
    }

    pub fn type_(&mut self, key: impl Into<Value>) -> &mut Self {
        let args = type_args(key.into());
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expire_with_condition_puts_the_token_last() {
        assert_eq!(
            json!(expire_args(
                "EXPIRE",
                json!("k"),
                100,
                Some(ExpireCondition::Gt)
            )),
            json!(["EXPIRE", "k", 100, "GT"])
        );
    }

    #[test]
    fn expire_without_condition_sends_only_number() {
        assert_eq!(
            json!(expire_args("EXPIRE", json!("k"), 100, None)),
            json!(["EXPIRE", "k", 100])
        );
        assert_eq!(
            json!(expire_args(
                "PEXPIREAT",
                json!("k"),
                1_700_000_000_000i64,
                Some(ExpireCondition::Nx)
            )),
            json!(["PEXPIREAT", "k", 1_700_000_000_000i64, "NX"])
        );
    }

    #[test]
    fn copy_with_replace() {
        assert_eq!(
            json!(copy_args(json!("a"), json!("b"), true)),
            json!(["COPY", "a", "b", "REPLACE"])
        );
        assert_eq!(
            json!(copy_args(json!("a"), json!("b"), false)),
            json!(["COPY", "a", "b"])
        );
    }

    #[test]
    fn copy_reply_becomes_a_word() {
        assert_eq!(copy_reply(json!(1)), json!("COPIED"));
        assert_eq!(copy_reply(json!(0)), json!("NOT_COPIED"));
    }

    #[test]
    fn scan_with_type_flag_sends_wittype_instead_of_type() {
        let opts = ScanOptions {
            match_: Some("k*".into()),
            count: Some(10),
            with_type: true,
            ..ScanOptions::default()
        };
        assert_eq!(
            json!(scan_args(json!(0), &opts)),
            json!(["SCAN", 0, "MATCH", "k*", "COUNT", 10, "WITHTYPE"])
        );
    }

    #[test]
    fn scan_with_type_filter_sends_type_pair() {
        let opts = ScanOptions {
            type_: Some("hash".into()),
            ..ScanOptions::default()
        };
        assert_eq!(
            json!(scan_args(json!("0"), &opts)),
            json!(["SCAN", "0", "TYPE", "hash"])
        );
    }

    #[test]
    fn flush_with_async_flag() {
        assert_eq!(
            json!(flush_args("FLUSHDB", true)),
            json!(["FLUSHDB", "ASYNC"])
        );
        assert_eq!(json!(flush_args("FLUSHALL", false)), json!(["FLUSHALL"]));
    }
}
