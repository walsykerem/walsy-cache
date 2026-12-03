use serde_json::{json, Value};

use crate::command::Cmd;
use crate::commands::keys::ScanOptions;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::{
    deserialize_scan_response, hash_fields_to_object, hgetall_pairs_to_object,
    plain_pairs_to_object,
};
use crate::walsy::Walsy;

commands! {
    hexists: "HEXISTS", key, field;
    hget: "HGET", key, field;
    hincrby: "HINCRBY", key, field, increment;
    hincrbyfloat: "HINCRBYFLOAT", key, field, increment;
    hkeys: "HKEYS", key;
    hlen: "HLEN", key;
    hstrlen: "HSTRLEN", key, field;
    hvals: "HVALS", key;
    hsetnx: "HSETNX", key, field, value;
}

/// Expiration applied by [`Walsy::hgetex`].
#[derive(Debug, Clone, Copy, Default)]
pub struct HGetExOptions {
    pub ex: Option<u64>,
    pub px: Option<u64>,
    pub exat: Option<u64>,
    pub pxat: Option<u64>,
    pub persist: bool,
}

impl HGetExOptions {
    pub fn ex(seconds: u64) -> Self {
        Self {
            ex: Some(seconds),
            ..Self::default()
        }
    }
    pub fn px(milliseconds: u64) -> Self {
        Self {
            px: Some(milliseconds),
            ..Self::default()
        }
    }
    pub fn exat(timestamp: u64) -> Self {
        Self {
            exat: Some(timestamp),
            ..Self::default()
        }
    }
    pub fn pxat(timestamp: u64) -> Self {
        Self {
            pxat: Some(timestamp),
            ..Self::default()
        }
    }
    pub fn persist(mut self) -> Self {
        self.persist = true;
        self
    }
}

/// Field condition applied by [`Walsy::hsetex`].
#[derive(Debug, Clone, Copy)]
pub enum HSetExConditional {
    /// Only set fields that do not exist yet.
    Fnx,
    /// Only set fields that already exist.
    Fxx,
}

impl HSetExConditional {
    fn wire(self) -> &'static str {
        match self {
            Self::Fnx => "FNX",
            Self::Fxx => "FXX",
        }
    }
}

/// Expiration applied by [`Walsy::hsetex`].
#[derive(Debug, Clone, Copy)]
pub enum HSetExExpiration {
    Ex(u64),
    Px(u64),
    ExAt(u64),
    PxAt(u64),
    KeepTtl,
}

/// Options for [`Walsy::hsetex`].
#[derive(Debug, Clone, Copy, Default)]
pub struct HSetExOptions {
    pub conditional: Option<HSetExConditional>,
    pub expiration: Option<HSetExExpiration>,
}

impl HSetExOptions {
    pub fn fnx() -> Self {
        Self {
            conditional: Some(HSetExConditional::Fnx),
            expiration: None,
        }
    }
    pub fn fxx() -> Self {
        Self {
            conditional: Some(HSetExConditional::Fxx),
            expiration: None,
        }
    }
    pub fn ex(mut self, seconds: u64) -> Self {
        self.expiration = Some(HSetExExpiration::Ex(seconds));
        self
    }
    pub fn px(mut self, milliseconds: u64) -> Self {
        self.expiration = Some(HSetExExpiration::Px(milliseconds));
        self
    }
    pub fn exat(mut self, timestamp: u64) -> Self {
        self.expiration = Some(HSetExExpiration::ExAt(timestamp));
        self
    }
    pub fn pxat(mut self, timestamp: u64) -> Self {
        self.expiration = Some(HSetExExpiration::PxAt(timestamp));
        self
    }
    pub fn keep_ttl(mut self) -> Self {
        self.expiration = Some(HSetExExpiration::KeepTtl);
        self
    }
}

fn append_expiration(args: &mut Vec<Value>, options: HGetExOptions) {
    if let Some(ex) = options.ex {
        args.push(json!("EX"));
        args.push(json!(ex));
    } else if let Some(px) = options.px {
        args.push(json!("PX"));
        args.push(json!(px));
    } else if let Some(exat) = options.exat {
        args.push(json!("EXAT"));
        args.push(json!(exat));
    } else if let Some(pxat) = options.pxat {
        args.push(json!("PXAT"));
        args.push(json!(pxat));
    } else if options.persist {
        args.push(json!("PERSIST"));
    }
}

fn hgetex_args(key: Value, options: HGetExOptions, fields: &[Value]) -> Vec<Value> {
    let mut args = vec![json!("HGETEX"), key];
    append_expiration(&mut args, options);
    args.push(json!("FIELDS"));
    args.push(json!(fields.len()));
    args.extend(fields.iter().cloned());
    args
}

fn hgetdel_args(key: Value, fields: &[Value]) -> Vec<Value> {
    let mut args = vec![json!("HGETDEL"), key, json!("FIELDS"), json!(fields.len())];
    args.extend(fields.iter().cloned());
    args
}

fn hsetex_args(key: Value, options: HSetExOptions, pairs: &[(Value, Value)]) -> Vec<Value> {
    let mut args = vec![json!("HSETEX"), key];
    if let Some(conditional) = options.conditional {
        args.push(json!(conditional.wire()));
    }
    match options.expiration {
        Some(HSetExExpiration::Ex(value)) => args.extend([json!("EX"), json!(value)]),
        Some(HSetExExpiration::Px(value)) => args.extend([json!("PX"), json!(value)]),
        Some(HSetExExpiration::ExAt(value)) => args.extend([json!("EXAT"), json!(value)]),
        Some(HSetExExpiration::PxAt(value)) => args.extend([json!("PXAT"), json!(value)]),
        Some(HSetExExpiration::KeepTtl) => args.push(json!("KEEPTTL")),
        None => {}
    }
    args.push(json!("FIELDS"));
    args.push(json!(pairs.len()));
    for (field, value) in pairs {
        args.push(field.clone());
        args.push(value.clone());
    }
    args
}

fn hpersist_args(key: Value, fields: &[Value]) -> Vec<Value> {
    let mut args = vec![json!("HPERSIST"), key, json!("FIELDS"), json!(fields.len())];
    args.extend(fields.iter().cloned());
    args
}

fn pipeline_hash_fields(
    pipeline: &mut Pipeline,
    command: Vec<Value>,
    fields: Vec<Value>,
) -> &mut Pipeline {
    let options = pipeline.command_options();
    pipeline.push(
        Cmd::new(command, options)
            .with_deserializer_fn(move |value| hash_fields_to_object(&fields, value)),
    )
}

fn flat(prefix: &str, key: Value, fields: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned()), key];
    args.extend(fields);
    args
}

fn pairs(prefix: &str, key: Value, values: impl IntoIterator<Item = (Value, Value)>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned()), key];
    for (field, value) in values {
        args.push(field);
        args.push(match value {
            Value::Object(_) | Value::Array(_) => Value::String(value.to_string()),
            other => other,
        });
    }
    args
}

fn hrandfield_args(key: Value, count: Option<i64>, with_values: bool) -> Vec<Value> {
    let mut args = vec![json!("HRANDFIELD"), key];
    if let Some(count) = count {
        args.push(json!(count));
    }
    if with_values {
        args.push(json!("WITHVALUES"));
    }
    args
}

fn hscan_args(key: Value, cursor: Value, opts: ScanOptions) -> Vec<Value> {
    let mut args = vec![json!("HSCAN"), key, cursor];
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

impl Walsy {
    pub async fn hset(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let args = pairs(
            "HSET",
            key.into(),
            values.into_iter().map(|(f, v)| (f.into(), v.into())),
        );
        self.run_value(self.build(args)).await
    }

    pub async fn hmset(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let args = pairs(
            "HMSET",
            key.into(),
            values.into_iter().map(|(f, v)| (f.into(), v.into())),
        );
        self.run_value(self.build(args)).await
    }

    pub async fn hdel(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("HDEL", key.into(), fields.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn hmget(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let mut args = flat("HMGET", key.into(), fields.iter().cloned());
        args.shrink_to_fit();
        self.run_value(
            self.build(args)
                .with_deserializer_fn(move |value| hash_fields_to_object(&fields, value)),
        )
        .await
    }

    pub async fn hgetex(
        &self,
        key: impl Into<Value>,
        options: HGetExOptions,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hgetex_args(key.into(), options, &fields);
        self.run_value(
            self.build(args)
                .with_deserializer_fn(move |value| hash_fields_to_object(&fields, value)),
        )
        .await
    }

    pub async fn hgetdel(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hgetdel_args(key.into(), &fields);
        self.run_value(
            self.build(args)
                .with_deserializer_fn(move |value| hash_fields_to_object(&fields, value)),
        )
        .await
    }

    pub async fn hsetex(
        &self,
        key: impl Into<Value>,
        options: HSetExOptions,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let pairs: Vec<(Value, Value)> = values
            .into_iter()
            .map(|(field, value)| (field.into(), value.into()))
            .collect();
        let args = hsetex_args(key.into(), options, &pairs);
        self.run_value(self.build(args)).await
    }

    pub async fn hgetall(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        let args = vec![json!("HGETALL"), key.into()];
        self.run_value(self.build(args).with_deserializer(hgetall_pairs_to_object))
            .await
    }

    pub async fn hrandfield(
        &self,
        key: impl Into<Value>,
        count: Option<i64>,
        with_values: bool,
    ) -> Result<Value, WalsyError> {
        let args = hrandfield_args(key.into(), count, with_values);
        let cmd = self.build(args);
        let cmd = if with_values {
            cmd.with_deserializer(plain_pairs_to_object)
        } else {
            cmd
        };
        self.run_value(cmd).await
    }

    pub async fn hscan(
        &self,
        key: impl Into<Value>,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> Result<Value, WalsyError> {
        let args = hscan_args(key.into(), cursor.into(), opts);
        self.run_value(
            self.build(args)
                .with_deserializer(deserialize_scan_response),
        )
        .await
    }

    pub async fn hpersist(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hpersist_args(key.into(), &fields);
        self.run_value(self.build(args)).await
    }

    pub async fn hexpire(
        &self,
        key: impl Into<Value>,
        seconds: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> Result<Value, WalsyError> {
        self.hash_expire("HEXPIRE", key, json!(seconds), fields, option)
            .await
    }

    pub async fn hexpireat(
        &self,
        key: impl Into<Value>,
        timestamp: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> Result<Value, WalsyError> {
        self.hash_expire("HEXPIREAT", key, json!(timestamp), fields, option)
            .await
    }

    pub async fn hexpiretime(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("HEXPIRETIME"), key.into(), json!("FIELDS")];
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        args.push(json!(fields.len()));
        args.extend(fields);
        self.run_value(self.build(args)).await
    }

    pub async fn hpexpire(
        &self,
        key: impl Into<Value>,
        milliseconds: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> Result<Value, WalsyError> {
        self.hash_expire("HPEXPIRE", key, json!(milliseconds), fields, option)
            .await
    }

    pub async fn hpexpireat(
        &self,
        key: impl Into<Value>,
        timestamp: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> Result<Value, WalsyError> {
        self.hash_expire("HPEXPIREAT", key, json!(timestamp), fields, option)
            .await
    }

    pub async fn hpexpiretime(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("HPEXPIRETIME"), key.into(), json!("FIELDS")];
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        args.push(json!(fields.len()));
        args.extend(fields);
        self.run_value(self.build(args)).await
    }

    pub async fn httl(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("HTTL"), key.into(), json!("FIELDS")];
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        args.push(json!(fields.len()));
        args.extend(fields);
        self.run_value(self.build(args)).await
    }

    pub async fn hpttl(
        &self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("HPTTL"), key.into(), json!("FIELDS")];
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        args.push(json!(fields.len()));
        args.extend(fields);
        self.run_value(self.build(args)).await
    }

    async fn hash_expire(
        &self,
        command: &str,
        key: impl Into<Value>,
        number: Value,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!(command), key.into(), number];
        if let Some(option) = option {
            args.push(json!(option));
        }
        args.push(json!("FIELDS"));
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        args.push(json!(fields.len()));
        args.extend(fields);
        self.run_value(self.build(args)).await
    }
}

impl Pipeline {
    pub fn hmget(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let mut command = vec![json!("HMGET"), key.into()];
        command.extend(fields.iter().cloned());
        pipeline_hash_fields(self, command, fields)
    }

    pub fn hgetex(
        &mut self,
        key: impl Into<Value>,
        options: HGetExOptions,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let command = hgetex_args(key.into(), options, &fields);
        pipeline_hash_fields(self, command, fields)
    }

    pub fn hgetdel(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let command = hgetdel_args(key.into(), &fields);
        pipeline_hash_fields(self, command, fields)
    }

    pub fn hsetex(
        &mut self,
        key: impl Into<Value>,
        options: HSetExOptions,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> &mut Self {
        let pairs: Vec<(Value, Value)> = values
            .into_iter()
            .map(|(field, value)| (field.into(), value.into()))
            .collect();
        let command = hsetex_args(key.into(), options, &pairs);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn hgetall(&mut self, key: impl Into<Value>) -> &mut Self {
        let command = vec![json!("HGETALL"), key.into()];
        let options = self.command_options();
        self.push(Cmd::new(command, options).with_deserializer(hgetall_pairs_to_object))
    }

    pub fn hscan(
        &mut self,
        key: impl Into<Value>,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> &mut Self {
        let command = hscan_args(key.into(), cursor.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(command, options).with_deserializer(deserialize_scan_response))
    }
}

fn hash_expire_pipeline_args(
    command: &str,
    key: Value,
    number: Value,
    fields: Vec<Value>,
    option: Option<String>,
) -> Vec<Value> {
    let mut args = vec![json!(command), key, number];
    if let Some(option) = option {
        args.push(json!(option));
    }
    args.push(json!("FIELDS"));
    args.push(json!(fields.len()));
    args.extend(fields);
    args
}

fn hash_fields_pipeline_args(command: &str, key: Value, fields: Vec<Value>) -> Vec<Value> {
    let mut args = vec![json!(command), key, json!("FIELDS"), json!(fields.len())];
    args.extend(fields);
    args
}

impl Pipeline {
    pub fn hset(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> &mut Self {
        let entries: Vec<(Value, Value)> = values
            .into_iter()
            .map(|(field, value)| (field.into(), value.into()))
            .collect();
        let args = pairs("HSET", key.into(), entries);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hmset(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> &mut Self {
        let entries: Vec<(Value, Value)> = values
            .into_iter()
            .map(|(field, value)| (field.into(), value.into()))
            .collect();
        let args = pairs("HMSET", key.into(), entries);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hdel(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = flat("HDEL", key.into(), fields.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hrandfield(
        &mut self,
        key: impl Into<Value>,
        count: Option<i64>,
        with_values: bool,
    ) -> &mut Self {
        let args = hrandfield_args(key.into(), count, with_values);
        let options = self.command_options();
        let cmd = Cmd::new(args, options);
        let cmd = if with_values {
            cmd.with_deserializer(plain_pairs_to_object)
        } else {
            cmd
        };
        self.push(cmd)
    }

    pub fn hpersist(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hpersist_args(key.into(), &fields);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hexpire(
        &mut self,
        key: impl Into<Value>,
        seconds: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hash_expire_pipeline_args("HEXPIRE", key.into(), json!(seconds), fields, option);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hexpireat(
        &mut self,
        key: impl Into<Value>,
        timestamp: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args =
            hash_expire_pipeline_args("HEXPIREAT", key.into(), json!(timestamp), fields, option);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hexpiretime(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hash_fields_pipeline_args("HEXPIRETIME", key.into(), fields);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hpexpire(
        &mut self,
        key: impl Into<Value>,
        milliseconds: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args =
            hash_expire_pipeline_args("HPEXPIRE", key.into(), json!(milliseconds), fields, option);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hpexpireat(
        &mut self,
        key: impl Into<Value>,
        timestamp: i64,
        fields: impl IntoIterator<Item = impl Into<Value>>,
        option: Option<String>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args =
            hash_expire_pipeline_args("HPEXPIREAT", key.into(), json!(timestamp), fields, option);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hpexpiretime(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hash_fields_pipeline_args("HPEXPIRETIME", key.into(), fields);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn httl(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hash_fields_pipeline_args("HTTL", key.into(), fields);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn hpttl(
        &mut self,
        key: impl Into<Value>,
        fields: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let fields: Vec<Value> = fields.into_iter().map(Into::into).collect();
        let args = hash_fields_pipeline_args("HPTTL", key.into(), fields);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hpersist_sends_fields_keyword_and_count() {
        assert_eq!(
            json!(hpersist_args(json!("h"), &[json!("f1"), json!("f2")])),
            json!(["HPERSIST", "h", "FIELDS", 2, "f1", "f2"])
        );
    }

    #[test]
    fn hrandfield_puts_count_before_withvalues() {
        assert_eq!(
            json!(hrandfield_args(json!("h"), Some(3), true)),
            json!(["HRANDFIELD", "h", 3, "WITHVALUES"])
        );
        assert_eq!(
            json!(hrandfield_args(json!("h"), None, false)),
            json!(["HRANDFIELD", "h"])
        );
        // Negative count still qualifies as a count token.
        assert_eq!(
            json!(hrandfield_args(json!("h"), Some(-2), false)),
            json!(["HRANDFIELD", "h", -2])
        );
    }

    #[test]
    fn hscan_emits_match_then_count() {
        let opts = ScanOptions {
            match_: Some("a*".to_owned()),
            count: Some(10),
            type_: Some("ignored".to_owned()),
            with_type: false,
        };
        assert_eq!(
            json!(hscan_args(json!("h"), json!(0), opts)),
            json!(["HSCAN", "h", 0, "MATCH", "a*", "COUNT", 10])
        );
        assert_eq!(
            json!(hscan_args(json!("h"), json!("0"), ScanOptions::default())),
            json!(["HSCAN", "h", "0"])
        );
    }

    #[test]
    fn hsetex_sends_condition_then_expiration_then_fields() {
        assert_eq!(
            json!(hsetex_args(
                json!("h"),
                HSetExOptions::fnx().keep_ttl(),
                &[(json!("f1"), json!("v1")), (json!("f2"), json!(2))]
            )),
            json!(["HSETEX", "h", "FNX", "KEEPTTL", "FIELDS", 2, "f1", "v1", "f2", 2])
        );
        assert_eq!(
            json!(hsetex_args(json!("h"), HSetExOptions::fxx().px(500), &[])),
            json!(["HSETEX", "h", "FXX", "PX", 500, "FIELDS", 0])
        );
    }

    #[test]
    fn hgetex_sends_the_expiration_before_fields() {
        assert_eq!(
            json!(hgetex_args(
                json!("h"),
                HGetExOptions::default().persist(),
                &[json!("f1")]
            )),
            json!(["HGETEX", "h", "PERSIST", "FIELDS", 1, "f1"])
        );
        assert_eq!(
            json!(hgetex_args(json!("h"), HGetExOptions::exat(1700), &[])),
            json!(["HGETEX", "h", "EXAT", 1700, "FIELDS", 0])
        );
    }

    #[test]
    fn hash_expire_puts_the_condition_before_the_fields_keyword() {
        assert_eq!(
            json!(hash_expire_pipeline_args(
                "HEXPIRE",
                json!("h"),
                json!(30),
                vec![json!("f1"), json!("f2")],
                Some("GT".to_owned())
            )),
            json!(["HEXPIRE", "h", 30, "GT", "FIELDS", 2, "f1", "f2"])
        );
        assert_eq!(
            json!(hash_fields_pipeline_args(
                "HTTL",
                json!("h"),
                vec![json!("f1")]
            )),
            json!(["HTTL", "h", "FIELDS", 1, "f1"])
        );
    }
}
