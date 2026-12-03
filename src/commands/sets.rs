use serde_json::{json, Value};

use crate::command::Cmd;
use crate::commands::keys::ScanOptions;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::deserialize_scan_response;
use crate::walsy::Walsy;

commands! {
    scard: "SCARD", key;
    sismember: "SISMEMBER", key, member;
    smembers: "SMEMBERS", key;
    smove: "SMOVE", source, destination, member;
}

fn scan_args(command: &str, key: Value, cursor: Value, opts: ScanOptions) -> Vec<Value> {
    let mut args = vec![json!(command), key, cursor];
    if let Some(pattern) = opts.match_ {
        args.push(json!("MATCH"));
        args.push(json!(pattern));
    }
    if let Some(count) = opts.count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    args
}

fn flat(prefix: &str, values: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned())];
    args.extend(values);
    args
}

fn flat_with_count(prefix: &str, keys: Vec<Value>, tail: Vec<Value>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned()), json!(keys.len())];
    args.extend(keys);
    args.extend(tail);
    args
}

impl Walsy {
    pub async fn sadd(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SADD"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn srem(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SREM"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn smismember(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SMISMEMBER"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn sdiff(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(flat("SDIFF", keys.into_iter().map(Into::into))))
            .await
    }

    pub async fn sinter(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(flat("SINTER", keys.into_iter().map(Into::into))))
            .await
    }

    pub async fn sunion(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(flat("SUNION", keys.into_iter().map(Into::into))))
            .await
    }

    pub async fn sdiffstore(
        &self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("SDIFFSTORE"), destination.into()];
        args.extend(keys);
        self.run_value(self.build(args)).await
    }

    pub async fn sinterstore(
        &self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("SINTERSTORE"), destination.into()];
        args.extend(keys);
        self.run_value(self.build(args)).await
    }

    pub async fn sunionstore(
        &self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("SUNIONSTORE"), destination.into()];
        args.extend(keys);
        self.run_value(self.build(args)).await
    }

    pub async fn sintercard(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        limit: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let tail = match limit {
            Some(limit) => vec![json!("LIMIT"), json!(limit)],
            None => Vec::new(),
        };
        self.run_value(self.build(flat_with_count("SINTERCARD", keys, tail)))
            .await
    }

    pub async fn spop(
        &self,
        key: impl Into<Value>,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SPOP"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn srandmember(
        &self,
        key: impl Into<Value>,
        count: Option<i64>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SRANDMEMBER"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn sscan(
        &self,
        key: impl Into<Value>,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> Result<Value, WalsyError> {
        let args = scan_args("SSCAN", key.into(), cursor.into(), opts);
        self.run_value(
            self.build(args)
                .with_deserializer(deserialize_scan_response),
        )
        .await
    }
}

impl Pipeline {
    pub fn sadd(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SADD"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn srem(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SREM"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn smismember(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SMISMEMBER"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sdiff(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("SDIFF", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sinter(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("SINTER", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sunion(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("SUNION", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sdiffstore(
        &mut self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SDIFFSTORE"), destination.into()];
        args.extend(keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sinterstore(
        &mut self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SINTERSTORE"), destination.into()];
        args.extend(keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sunionstore(
        &mut self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SUNIONSTORE"), destination.into()];
        args.extend(keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sintercard(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        limit: Option<u64>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let tail = match limit {
            Some(limit) => vec![json!("LIMIT"), json!(limit)],
            None => Vec::new(),
        };
        let args = flat_with_count("SINTERCARD", keys, tail);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn spop(&mut self, key: impl Into<Value>, count: Option<u64>) -> &mut Self {
        let mut args = vec![json!("SPOP"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn srandmember(&mut self, key: impl Into<Value>, count: Option<i64>) -> &mut Self {
        let mut args = vec![json!("SRANDMEMBER"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn sscan(
        &mut self,
        key: impl Into<Value>,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> &mut Self {
        let args = scan_args("SSCAN", key.into(), cursor.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options).with_deserializer(deserialize_scan_response))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sscan_emits_match_then_count() {
        let opts = ScanOptions {
            match_: Some("m*".to_owned()),
            count: Some(5),
            ..Default::default()
        };
        assert_eq!(
            json!(scan_args("SSCAN", json!("s"), json!(0), opts)),
            json!(["SSCAN", "s", 0, "MATCH", "m*", "COUNT", 5])
        );
        assert_eq!(
            json!(scan_args(
                "SSCAN",
                json!("s"),
                json!(0),
                ScanOptions::default()
            )),
            json!(["SSCAN", "s", 0])
        );
    }

    #[test]
    fn sintercard_appends_upper_limit() {
        assert_eq!(
            json!(flat_with_count(
                "SINTERCARD",
                vec![json!("a"), json!("b")],
                vec![json!("LIMIT"), json!(3)]
            )),
            json!(["SINTERCARD", 2, "a", "b", "LIMIT", 3])
        );
        assert_eq!(
            json!(flat_with_count("SINTERCARD", vec![json!("a")], Vec::new())),
            json!(["SINTERCARD", 1, "a"])
        );
    }
}
