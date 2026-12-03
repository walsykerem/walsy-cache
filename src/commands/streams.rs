use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::stream_entries_to_object;
use crate::walsy::Walsy;

commands! {
    xlen: "XLEN", key;
}

/// Trimming applied by [`Walsy::xadd`] and the strategy used by [`Walsy::xtrim`].
#[derive(Debug, Clone, PartialEq)]
pub enum XTrimOptions {
    /// `MAXLEN` trims by entry count.
    MaxLen {
        threshold: u64,
        /// `~` when true, `=` when false.
        approximate: bool,
        limit: Option<u64>,
    },
    /// `MINID` trims entries older than an id.
    MinId {
        threshold: String,
        /// `~` when true, `=` when false.
        approximate: bool,
        limit: Option<u64>,
    },
}

impl XTrimOptions {
    pub fn maxlen(threshold: u64) -> Self {
        Self::MaxLen {
            threshold,
            approximate: true,
            limit: None,
        }
    }

    pub fn minid(threshold: impl Into<String>) -> Self {
        Self::MinId {
            threshold: threshold.into(),
            approximate: true,
            limit: None,
        }
    }

    fn args(&self) -> Vec<Value> {
        match self {
            Self::MaxLen {
                threshold,
                approximate,
                limit,
            } => trim_args("MAXLEN", json!(threshold), *approximate, *limit),
            Self::MinId {
                threshold,
                approximate,
                limit,
            } => trim_args("MINID", json!(threshold), *approximate, *limit),
        }
    }
}

fn trim_args(
    strategy: &str,
    threshold: Value,
    approximate: bool,
    limit: Option<u64>,
) -> Vec<Value> {
    let mut args = vec![
        json!(strategy),
        json!(if approximate { "~" } else { "=" }),
        threshold,
    ];
    if let Some(limit) = limit {
        args.push(json!("LIMIT"));
        args.push(json!(limit));
    }
    args
}

/// Options for [`Walsy::xadd`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct XAddOptions {
    pub no_mk_stream: bool,
    pub trim: Option<XTrimOptions>,
}

/// How a removal treats the references it leaves behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum XRefPolicy {
    #[default]
    KeepRef,
    DelRef,
    Acked,
}

impl XRefPolicy {
    fn wire(self) -> &'static str {
        match self {
            Self::KeepRef => "KEEPREF",
            Self::DelRef => "DELREF",
            Self::Acked => "ACKED",
        }
    }
}

/// Options for [`Walsy::xclaim`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct XClaimOptions {
    pub idle_ms: Option<u64>,
    pub time_ms: Option<u64>,
    pub retry_count: Option<u64>,
    pub force: bool,
    pub just_id: bool,
    pub last_id: Option<u64>,
}

/// Options for [`Walsy::xautoclaim`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct XAutoClaimOptions {
    pub count: Option<u64>,
    pub just_id: bool,
}

/// Subcommand and arguments for [`Walsy::xgroup`].
#[derive(Debug, Clone, PartialEq)]
pub enum XGroupOptions {
    Create {
        group: String,
        id: String,
        mk_stream: bool,
        entries_read: Option<u64>,
    },
    CreateConsumer {
        group: String,
        consumer: String,
    },
    DelConsumer {
        group: String,
        consumer: String,
    },
    Destroy {
        group: String,
    },
    SetId {
        group: String,
        id: String,
        entries_read: Option<u64>,
    },
}

impl XGroupOptions {
    pub fn create(group: impl Into<String>, id: impl Into<String>) -> Self {
        Self::Create {
            group: group.into(),
            id: id.into(),
            mk_stream: false,
            entries_read: None,
        }
    }

    pub fn create_consumer(group: impl Into<String>, consumer: impl Into<String>) -> Self {
        Self::CreateConsumer {
            group: group.into(),
            consumer: consumer.into(),
        }
    }

    pub fn del_consumer(group: impl Into<String>, consumer: impl Into<String>) -> Self {
        Self::DelConsumer {
            group: group.into(),
            consumer: consumer.into(),
        }
    }

    pub fn destroy(group: impl Into<String>) -> Self {
        Self::Destroy {
            group: group.into(),
        }
    }

    pub fn set_id(group: impl Into<String>, id: impl Into<String>) -> Self {
        Self::SetId {
            group: group.into(),
            id: id.into(),
            entries_read: None,
        }
    }
}

/// Subcommand for [`Walsy::xinfo`].
#[derive(Debug, Clone, PartialEq)]
pub enum XInfoOptions {
    Stream,
    Groups,
    Consumers { group: String },
}

impl XInfoOptions {
    pub fn consumers(group: impl Into<String>) -> Self {
        Self::Consumers {
            group: group.into(),
        }
    }
}

/// Options for [`Walsy::xpending_range`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct XPendingOptions {
    pub idle: Option<u64>,
    pub consumers: Vec<String>,
}

/// Options for [`Walsy::xread`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct XReadOptions {
    pub count: Option<u64>,
    pub block_ms: Option<u64>,
}

/// Options for [`Walsy::xreadgroup`].
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct XReadGroupOptions {
    pub count: Option<u64>,
    pub block_ms: Option<u64>,
    pub noack: bool,
}

fn stream_range_args(
    command: &str,
    key: Value,
    start: Value,
    end: Value,
    count: Option<i64>,
) -> Vec<Value> {
    let mut args = vec![json!(command), key, start, end];
    if let Some(count) = count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    args
}

fn xadd_args(
    key: impl Into<Value>,
    id: impl Into<Value>,
    entries: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    options: XAddOptions,
) -> Vec<Value> {
    let mut args = vec![json!("XADD"), key.into()];
    if options.no_mk_stream {
        args.push(json!("NOMKSTREAM"));
    }
    if let Some(trim) = options.trim {
        args.extend(trim.args());
    }
    args.push(id.into());
    for (field, value) in entries {
        args.push(field.into());
        args.push(value.into());
    }
    args
}

fn xack_args(
    key: impl Into<Value>,
    group: impl Into<Value>,
    ids: impl IntoIterator<Item = impl Into<Value>>,
) -> Vec<Value> {
    let mut args = vec![json!("XACK"), key.into(), group.into()];
    args.extend(ids.into_iter().map(Into::into));
    args
}

fn xdel_args(key: impl Into<Value>, ids: impl IntoIterator<Item = impl Into<Value>>) -> Vec<Value> {
    let mut args = vec![json!("XDEL"), key.into()];
    args.extend(ids.into_iter().map(Into::into));
    args
}

fn xackdel_args(
    key: impl Into<Value>,
    group: impl Into<Value>,
    policy: XRefPolicy,
    ids: impl IntoIterator<Item = impl Into<Value>>,
) -> Vec<Value> {
    let ids: Vec<Value> = ids.into_iter().map(Into::into).collect();
    let mut args = vec![
        json!("XACKDEL"),
        key.into(),
        group.into(),
        json!(policy.wire()),
    ];
    args.push(json!("IDS"));
    args.push(json!(ids.len()));
    args.extend(ids);
    args
}

fn xdelex_args(
    key: impl Into<Value>,
    policy: Option<XRefPolicy>,
    ids: impl IntoIterator<Item = impl Into<Value>>,
) -> Vec<Value> {
    let ids: Vec<Value> = ids.into_iter().map(Into::into).collect();
    let mut args = vec![json!("XDELEX"), key.into()];
    if let Some(policy) = policy {
        args.push(json!(policy.wire()));
    }
    args.push(json!("IDS"));
    args.push(json!(ids.len()));
    args.extend(ids);
    args
}

fn xclaim_args(
    key: impl Into<Value>,
    group: impl Into<Value>,
    consumer: impl Into<Value>,
    min_idle_time: impl Into<Value>,
    ids: impl IntoIterator<Item = impl Into<Value>>,
    options: XClaimOptions,
) -> Vec<Value> {
    let mut args = vec![
        json!("XCLAIM"),
        key.into(),
        group.into(),
        consumer.into(),
        min_idle_time.into(),
    ];
    args.extend(ids.into_iter().map(Into::into));
    if let Some(idle_ms) = options.idle_ms {
        args.push(json!("IDLE"));
        args.push(json!(idle_ms));
    }
    if let Some(time_ms) = options.time_ms {
        args.push(json!("TIME"));
        args.push(json!(time_ms));
    }
    if let Some(retry_count) = options.retry_count {
        args.push(json!("RETRYCOUNT"));
        args.push(json!(retry_count));
    }
    if options.force {
        args.push(json!("FORCE"));
    }
    if options.just_id {
        args.push(json!("JUSTID"));
    }
    // The source client skips a falsy value here, so `0` is dropped.
    if let Some(last_id) = options.last_id.filter(|id| *id != 0) {
        args.push(json!("LASTID"));
        args.push(json!(last_id));
    }
    args
}

fn xautoclaim_args(
    key: impl Into<Value>,
    group: impl Into<Value>,
    consumer: impl Into<Value>,
    min_idle_time: impl Into<Value>,
    start: impl Into<Value>,
    options: XAutoClaimOptions,
) -> Vec<Value> {
    let mut args = vec![
        json!("XAUTOCLAIM"),
        key.into(),
        group.into(),
        consumer.into(),
        min_idle_time.into(),
        start.into(),
    ];
    if let Some(count) = options.count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    if options.just_id {
        args.push(json!("JUSTID"));
    }
    args
}

fn xgroup_args(key: impl Into<Value>, options: XGroupOptions) -> Vec<Value> {
    let mut args = vec![json!("XGROUP")];
    match options {
        XGroupOptions::Create {
            group,
            id,
            mk_stream,
            entries_read,
        } => {
            args.push(json!("CREATE"));
            args.push(key.into());
            args.push(json!(group));
            args.push(json!(id));
            if mk_stream {
                args.push(json!("MKSTREAM"));
            }
            if let Some(entries_read) = entries_read {
                args.push(json!("ENTRIESREAD"));
                args.push(json!(entries_read.to_string()));
            }
        }
        XGroupOptions::CreateConsumer { group, consumer } => {
            args.push(json!("CREATECONSUMER"));
            args.push(key.into());
            args.push(json!(group));
            args.push(json!(consumer));
        }
        XGroupOptions::DelConsumer { group, consumer } => {
            args.push(json!("DELCONSUMER"));
            args.push(key.into());
            args.push(json!(group));
            args.push(json!(consumer));
        }
        XGroupOptions::Destroy { group } => {
            args.push(json!("DESTROY"));
            args.push(key.into());
            args.push(json!(group));
        }
        XGroupOptions::SetId {
            group,
            id,
            entries_read,
        } => {
            args.push(json!("SETID"));
            args.push(key.into());
            args.push(json!(group));
            args.push(json!(id));
            if let Some(entries_read) = entries_read {
                args.push(json!("ENTRIESREAD"));
                args.push(json!(entries_read.to_string()));
            }
        }
    }
    args
}

fn xinfo_args(key: impl Into<Value>, options: XInfoOptions) -> Vec<Value> {
    let mut args = vec![json!("XINFO")];
    match options {
        XInfoOptions::Stream => {
            args.push(json!("STREAM"));
            args.push(key.into());
        }
        XInfoOptions::Groups => {
            args.push(json!("GROUPS"));
            args.push(key.into());
        }
        XInfoOptions::Consumers { group } => {
            args.push(json!("CONSUMERS"));
            args.push(key.into());
            args.push(json!(group));
        }
    }
    args
}

fn xpending_range_args(
    key: impl Into<Value>,
    group: impl Into<Value>,
    start: impl Into<Value>,
    end: impl Into<Value>,
    count: impl Into<Value>,
    options: XPendingOptions,
) -> Vec<Value> {
    let mut args = vec![json!("XPENDING"), key.into(), group.into()];
    // A zero idle window means "no filter", so it is left out like the reference client.
    if let Some(idle) = options.idle.filter(|idle| *idle > 0) {
        args.push(json!("IDLE"));
        args.push(json!(idle));
    }
    args.push(start.into());
    args.push(end.into());
    args.push(count.into());
    for consumer in options.consumers {
        args.push(json!(consumer));
    }
    args
}

fn xread_args(
    streams: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    options: XReadOptions,
) -> Vec<Value> {
    let pairs: Vec<(Value, Value)> = streams
        .into_iter()
        .map(|(key, id)| (key.into(), id.into()))
        .collect();
    let mut args = vec![json!("XREAD")];
    if let Some(count) = options.count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    if let Some(block_ms) = options.block_ms {
        args.push(json!("BLOCK"));
        args.push(json!(block_ms));
    }
    args.push(json!("STREAMS"));
    args.extend(pairs.iter().map(|(key, _)| key.clone()));
    args.extend(pairs.into_iter().map(|(_, id)| id));
    args
}

fn xreadgroup_args(
    group: impl Into<Value>,
    consumer: impl Into<Value>,
    streams: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    options: XReadGroupOptions,
) -> Vec<Value> {
    let pairs: Vec<(Value, Value)> = streams
        .into_iter()
        .map(|(key, id)| (key.into(), id.into()))
        .collect();
    let mut args = vec![
        json!("XREADGROUP"),
        json!("GROUP"),
        group.into(),
        consumer.into(),
    ];
    if let Some(count) = options.count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    if let Some(block_ms) = options.block_ms {
        args.push(json!("BLOCK"));
        args.push(json!(block_ms));
    }
    if options.noack {
        args.push(json!("NOACK"));
    }
    args.push(json!("STREAMS"));
    args.extend(pairs.iter().map(|(key, _)| key.clone()));
    args.extend(pairs.into_iter().map(|(_, id)| id));
    args
}

fn xtrim_args(key: impl Into<Value>, options: XTrimOptions) -> Vec<Value> {
    let mut args = vec![json!("XTRIM"), key.into()];
    args.extend(options.args());
    args
}

impl Walsy {
    pub async fn xadd(
        &self,
        key: impl Into<Value>,
        id: impl Into<Value>,
        entries: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        options: XAddOptions,
    ) -> Result<Value, WalsyError> {
        let args = xadd_args(key, id, entries, options);
        self.run_value(self.build(args)).await
    }

    pub async fn xack(
        &self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xack_args(key, group, ids))).await
    }

    pub async fn xackdel(
        &self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        policy: XRefPolicy,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xackdel_args(key, group, policy, ids)))
            .await
    }

    pub async fn xdel(
        &self,
        key: impl Into<Value>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xdel_args(key, ids))).await
    }

    pub async fn xdelex(
        &self,
        key: impl Into<Value>,
        policy: Option<XRefPolicy>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xdelex_args(key, policy, ids)))
            .await
    }

    pub async fn xautoclaim(
        &self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        consumer: impl Into<Value>,
        min_idle_time: impl Into<Value>,
        start: impl Into<Value>,
        options: XAutoClaimOptions,
    ) -> Result<Value, WalsyError> {
        let args = xautoclaim_args(key, group, consumer, min_idle_time, start, options);
        self.run_value(self.build(args)).await
    }

    pub async fn xclaim(
        &self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        consumer: impl Into<Value>,
        min_idle_time: impl Into<Value>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
        options: XClaimOptions,
    ) -> Result<Value, WalsyError> {
        let args = xclaim_args(key, group, consumer, min_idle_time, ids, options);
        self.run_value(self.build(args)).await
    }

    pub async fn xgroup(
        &self,
        key: impl Into<Value>,
        options: XGroupOptions,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xgroup_args(key, options))).await
    }

    pub async fn xinfo(
        &self,
        key: impl Into<Value>,
        options: XInfoOptions,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xinfo_args(key, options))).await
    }

    /// Summary form: only the pending count and the id range.
    pub async fn xpending(
        &self,
        key: impl Into<Value>,
        group: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        let args = vec![json!("XPENDING"), key.into(), group.into()];
        self.run_value(self.build(args)).await
    }

    /// Detailed form with an id range, a count and optional filters.
    pub async fn xpending_range(
        &self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        count: impl Into<Value>,
        options: XPendingOptions,
    ) -> Result<Value, WalsyError> {
        let args = xpending_range_args(key, group, start, end, count, options);
        self.run_value(self.build(args)).await
    }

    pub async fn xread(
        &self,
        streams: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        options: XReadOptions,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xread_args(streams, options)))
            .await
    }

    pub async fn xreadgroup(
        &self,
        group: impl Into<Value>,
        consumer: impl Into<Value>,
        streams: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        options: XReadGroupOptions,
    ) -> Result<Value, WalsyError> {
        let args = xreadgroup_args(group, consumer, streams, options);
        self.run_value(self.build(args)).await
    }

    pub async fn xtrim(
        &self,
        key: impl Into<Value>,
        options: XTrimOptions,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(xtrim_args(key, options))).await
    }

    pub async fn xrange(
        &self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        count: Option<i64>,
    ) -> Result<Value, WalsyError> {
        let args = stream_range_args("XRANGE", key.into(), start.into(), end.into(), count);
        self.run_value(self.build(args).with_deserializer(stream_entries_to_object))
            .await
    }

    pub async fn xrevrange(
        &self,
        key: impl Into<Value>,
        end: impl Into<Value>,
        start: impl Into<Value>,
        count: Option<i64>,
    ) -> Result<Value, WalsyError> {
        let args = stream_range_args("XREVRANGE", key.into(), end.into(), start.into(), count);
        self.run_value(self.build(args).with_deserializer(stream_entries_to_object))
            .await
    }
}

impl Pipeline {
    pub fn xadd(
        &mut self,
        key: impl Into<Value>,
        id: impl Into<Value>,
        entries: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        options: XAddOptions,
    ) -> &mut Self {
        let args = xadd_args(key, id, entries, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xack(
        &mut self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = xack_args(key, group, ids);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xackdel(
        &mut self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        policy: XRefPolicy,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = xackdel_args(key, group, policy, ids);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xdel(
        &mut self,
        key: impl Into<Value>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = xdel_args(key, ids);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xdelex(
        &mut self,
        key: impl Into<Value>,
        policy: Option<XRefPolicy>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = xdelex_args(key, policy, ids);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xautoclaim(
        &mut self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        consumer: impl Into<Value>,
        min_idle_time: impl Into<Value>,
        start: impl Into<Value>,
        options: XAutoClaimOptions,
    ) -> &mut Self {
        let args = xautoclaim_args(key, group, consumer, min_idle_time, start, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xclaim(
        &mut self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        consumer: impl Into<Value>,
        min_idle_time: impl Into<Value>,
        ids: impl IntoIterator<Item = impl Into<Value>>,
        options: XClaimOptions,
    ) -> &mut Self {
        let args = xclaim_args(key, group, consumer, min_idle_time, ids, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xgroup(&mut self, key: impl Into<Value>, options: XGroupOptions) -> &mut Self {
        let args = xgroup_args(key, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xinfo(&mut self, key: impl Into<Value>, options: XInfoOptions) -> &mut Self {
        let args = xinfo_args(key, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xpending(&mut self, key: impl Into<Value>, group: impl Into<Value>) -> &mut Self {
        let args = vec![json!("XPENDING"), key.into(), group.into()];
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xpending_range(
        &mut self,
        key: impl Into<Value>,
        group: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        count: impl Into<Value>,
        options: XPendingOptions,
    ) -> &mut Self {
        let args = xpending_range_args(key, group, start, end, count, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xread(
        &mut self,
        streams: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        options: XReadOptions,
    ) -> &mut Self {
        let args = xread_args(streams, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xreadgroup(
        &mut self,
        group: impl Into<Value>,
        consumer: impl Into<Value>,
        streams: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        options: XReadGroupOptions,
    ) -> &mut Self {
        let args = xreadgroup_args(group, consumer, streams, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xtrim(&mut self, key: impl Into<Value>, options: XTrimOptions) -> &mut Self {
        let args = xtrim_args(key, options);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec))
    }

    pub fn xrange(
        &mut self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        count: Option<i64>,
    ) -> &mut Self {
        let args = stream_range_args("XRANGE", key.into(), start.into(), end.into(), count);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec).with_deserializer(stream_entries_to_object))
    }

    pub fn xrevrange(
        &mut self,
        key: impl Into<Value>,
        end: impl Into<Value>,
        start: impl Into<Value>,
        count: Option<i64>,
    ) -> &mut Self {
        let args = stream_range_args("XREVRANGE", key.into(), end.into(), start.into(), count);
        let exec = self.command_options();
        self.push(Cmd::new(args, exec).with_deserializer(stream_entries_to_object))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wire(args: Vec<Value>) -> Value {
        Value::Array(args)
    }

    #[test]
    fn xadd_with_trim_and_nomkstream() {
        let options = XAddOptions {
            no_mk_stream: true,
            trim: Some(XTrimOptions::MaxLen {
                threshold: 1000,
                approximate: true,
                limit: Some(50),
            }),
        };
        assert_eq!(
            json!(wire(xadd_args("s", "*", [("f", "v")], options))),
            json!([
                "XADD",
                "s",
                "NOMKSTREAM",
                "MAXLEN",
                "~",
                1000,
                "LIMIT",
                50,
                "*",
                "f",
                "v"
            ])
        );
    }

    #[test]
    fn xadd_without_options() {
        assert_eq!(
            json!(wire(xadd_args(
                "s",
                "1-*",
                [("f", 1)],
                XAddOptions::default()
            ))),
            json!(["XADD", "s", "1-*", "f", 1])
        );
    }

    #[test]
    fn xadd_keeps_structured_values() {
        let entries = [("obj", json!({"a": 1})), ("prim", json!(2))];
        assert_eq!(
            json!(wire(xadd_args("s", "*", entries, XAddOptions::default()))),
            json!(["XADD", "s", "*", "obj", {"a": 1}, "prim", 2])
        );
    }

    #[test]
    fn xclaim_drops_zero_last_id() {
        let options = XClaimOptions {
            last_id: Some(0),
            ..XClaimOptions::default()
        };
        assert_eq!(
            json!(wire(xclaim_args("s", "g", "c", 10, ["1-0"], options))),
            json!(["XCLAIM", "s", "g", "c", 10, "1-0"])
        );
    }

    #[test]
    fn xtrim_maxlen_exact() {
        let options = XTrimOptions::MaxLen {
            threshold: 100,
            approximate: false,
            limit: Some(10),
        };
        assert_eq!(
            json!(wire(xtrim_args("s", options))),
            json!(["XTRIM", "s", "MAXLEN", "=", 100, "LIMIT", 10])
        );
    }

    #[test]
    fn xtrim_minid_approximate() {
        assert_eq!(
            json!(wire(xtrim_args("s", XTrimOptions::minid("1-0")))),
            json!(["XTRIM", "s", "MINID", "~", "1-0"])
        );
    }

    #[test]
    fn xclaim_with_idle_time() {
        let options = XClaimOptions {
            idle_ms: Some(3600000),
            time_ms: Some(1700000000000),
            retry_count: Some(3),
            force: true,
            just_id: true,
            last_id: None,
        };
        assert_eq!(
            json!(wire(xclaim_args("s", "g", "c", 0, ["1-1", "1-2"], options))),
            json!([
                "XCLAIM",
                "s",
                "g",
                "c",
                0,
                "1-1",
                "1-2",
                "IDLE",
                3600000,
                "TIME",
                1_700_000_000_000i64,
                "RETRYCOUNT",
                3,
                "FORCE",
                "JUSTID"
            ])
        );
    }

    #[test]
    fn xautoclaim_with_count() {
        let options = XAutoClaimOptions {
            count: Some(25),
            just_id: true,
        };
        assert_eq!(
            json!(wire(xautoclaim_args("s", "g", "c", 60000, "0-0", options))),
            json!([
                "XAUTOCLAIM",
                "s",
                "g",
                "c",
                60000,
                "0-0",
                "COUNT",
                25,
                "JUSTID"
            ])
        );
    }

    #[test]
    fn xgroup_create_with_mkstream() {
        let options = XGroupOptions::Create {
            group: "g".into(),
            id: "$".into(),
            mk_stream: true,
            entries_read: Some(0),
        };
        assert_eq!(
            json!(wire(xgroup_args("s", options))),
            json!([
                "XGROUP",
                "CREATE",
                "s",
                "g",
                "$",
                "MKSTREAM",
                "ENTRIESREAD",
                "0"
            ])
        );
    }

    #[test]
    fn xgroup_destroy() {
        assert_eq!(
            json!(wire(xgroup_args("s", XGroupOptions::destroy("g")))),
            json!(["XGROUP", "DESTROY", "s", "g"])
        );
    }

    #[test]
    fn xinfo_groups() {
        assert_eq!(
            json!(wire(xinfo_args("s", XInfoOptions::Groups))),
            json!(["XINFO", "GROUPS", "s"])
        );
        assert_eq!(
            json!(wire(xinfo_args("s", XInfoOptions::consumers("g")))),
            json!(["XINFO", "CONSUMERS", "s", "g"])
        );
    }

    #[test]
    fn xpending_extended_range() {
        let options = XPendingOptions {
            idle: Some(500),
            consumers: vec!["c".into()],
        };
        assert_eq!(
            json!(wire(xpending_range_args(
                "s", "g", "(1-1", "+", 10, options
            ))),
            json!(["XPENDING", "s", "g", "IDLE", 500, "(1-1", "+", 10, "c"])
        );
        assert_eq!(
            json!(wire(xpending_range_args(
                "s",
                "g",
                "-",
                "+",
                10,
                XPendingOptions::default()
            ))),
            json!(["XPENDING", "s", "g", "-", "+", 10])
        );
    }

    #[test]
    fn xread_streams_with_count_and_block() {
        let options = XReadOptions {
            count: Some(10),
            block_ms: Some(5000),
        };
        assert_eq!(
            json!(wire(xread_args([("s1", "0"), ("s2", "$")], options))),
            json!(["XREAD", "COUNT", 10, "BLOCK", 5000, "STREAMS", "s1", "s2", "0", "$"])
        );
    }

    #[test]
    fn xreadgroup_noack() {
        let options = XReadGroupOptions {
            count: None,
            block_ms: None,
            noack: true,
        };
        assert_eq!(
            json!(wire(xreadgroup_args("g", "c", [("s", ">")], options))),
            json!([
                "XREADGROUP",
                "GROUP",
                "g",
                "c",
                "NOACK",
                "STREAMS",
                "s",
                ">"
            ])
        );
    }

    #[test]
    fn xackdel_and_xdelex_id_lists() {
        assert_eq!(
            json!(wire(xackdel_args(
                "s",
                "g",
                XRefPolicy::KeepRef,
                ["1-1", "1-2"]
            ))),
            json!(["XACKDEL", "s", "g", "KEEPREF", "IDS", 2, "1-1", "1-2"])
        );
        assert_eq!(
            json!(wire(xdelex_args("s", Some(XRefPolicy::DelRef), ["1-1"]))),
            json!(["XDELEX", "s", "DELREF", "IDS", 1, "1-1"])
        );
        assert_eq!(
            json!(wire(xdelex_args("s", None, ["1-1"]))),
            json!(["XDELEX", "s", "IDS", 1, "1-1"])
        );
    }

    #[test]
    fn xack_and_xdel_spread_ids() {
        assert_eq!(
            json!(wire(xack_args("s", "g", ["1-1", "1-2"]))),
            json!(["XACK", "s", "g", "1-1", "1-2"])
        );
        assert_eq!(
            json!(wire(xdel_args("s", ["1-1", "1-2"]))),
            json!(["XDEL", "s", "1-1", "1-2"])
        );
    }
}
