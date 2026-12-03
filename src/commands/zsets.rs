use crate::util::js_number_value;
use serde_json::{json, Value};

use crate::command::Cmd;
use crate::commands::keys::ScanOptions;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::deserialize_scan_response;
use crate::walsy::Walsy;

commands! {
    zcard: "ZCARD", key;
    zcount: "ZCOUNT", key, min, max;
    zincrby: "ZINCRBY", key, increment, member;
    zlexcount: "ZLEXCOUNT", key, min, max;
    zrank: "ZRANK", key, member;
    zremrangebylex: "ZREMRANGEBYLEX", key, min, max;
    zremrangebyrank: "ZREMRANGEBYRANK", key, start, stop;
    zremrangebyscore: "ZREMRANGEBYSCORE", key, min, max;
    zrevrank: "ZREVRANK", key, member;
    zscore: "ZSCORE", key, member;
}

/// Options for [`Walsy::zadd`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ZAddOptions {
    pub nx: bool,
    pub xx: bool,
    pub gt: bool,
    pub lt: bool,
    pub ch: bool,
    pub incr: bool,
}

/// Options for [`Walsy::zrange`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ZRangeOptions {
    pub by_score: bool,
    pub by_lex: bool,
    pub rev: bool,
    pub offset: Option<u64>,
    pub count: Option<u64>,
    pub with_scores: bool,
}

/// Options for the `ZUNION`, `ZUNIONSTORE`, `ZINTERSTORE` and `ZDIFF` family.
#[derive(Debug, Clone, Default)]
pub struct ZSetOptions {
    pub weights: Option<Vec<f64>>,
    pub aggregate: Option<StoreAggregate>,
    pub with_scores: bool,
}

/// Aggregate applied when the same member appears in several input sets.
#[derive(Debug, Clone, Copy)]
pub enum StoreAggregate {
    Sum,
    Min,
    Max,
}

impl StoreAggregate {
    fn wire(self) -> &'static str {
        match self {
            Self::Sum => "SUM",
            Self::Min => "MIN",
            Self::Max => "MAX",
        }
    }
}

/// Options for `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE`, `ZRANGEBYLEX` and `ZREVRANGEBYLEX`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ZRangeByOptions {
    /// Only accepted by the two score variants.
    pub with_scores: bool,
    pub offset: Option<u64>,
    pub count: Option<u64>,
}

/// Which end `ZMPOP` pops from.
#[derive(Debug, Clone, Copy)]
pub enum PopMode {
    Min,
    Max,
}

impl PopMode {
    fn wire(self) -> &'static str {
        match self {
            Self::Min => "MIN",
            Self::Max => "MAX",
        }
    }
}

fn zadd_args(key: Value, members: Vec<(Value, Value)>, opts: ZAddOptions) -> Vec<Value> {
    let mut args = vec![json!("ZADD"), key];
    if opts.nx {
        args.push(json!("NX"));
    } else if opts.xx {
        args.push(json!("XX"));
    }
    if opts.ch {
        args.push(json!("CH"));
    }
    if opts.incr {
        args.push(json!("INCR"));
    }
    if opts.lt {
        args.push(json!("LT"));
    } else if opts.gt {
        args.push(json!("GT"));
    }
    for (score, member) in members {
        args.push(score);
        args.push(member);
    }
    args
}

fn zrange_tail(args: &mut Vec<Value>, opts: ZRangeOptions) {
    if opts.by_score {
        args.push(json!("BYSCORE"));
    }
    // The source client pushes both when both are set.
    if opts.by_lex {
        args.push(json!("BYLEX"));
    }
    if opts.rev {
        args.push(json!("REV"));
    }
    push_limit(args, opts.offset, opts.count);
    if opts.with_scores {
        args.push(json!("WITHSCORES"));
    }
}

fn zrange_args(key: Value, start: Value, stop: Value, opts: ZRangeOptions) -> Vec<Value> {
    let mut args = vec![json!("ZRANGE"), key, start, stop];
    zrange_tail(&mut args, opts);
    args
}

fn zrangestore_args(
    destination: Value,
    source: Value,
    start: Value,
    stop: Value,
    opts: ZRangeOptions,
) -> Vec<Value> {
    let mut args = vec![json!("ZRANGESTORE"), destination, source, start, stop];
    zrange_tail(
        &mut args,
        ZRangeOptions {
            with_scores: false,
            ..opts
        },
    );
    args
}

fn push_limit(args: &mut Vec<Value>, offset: Option<u64>, count: Option<u64>) {
    if let (Some(offset), Some(count)) = (offset, count) {
        args.push(json!("LIMIT"));
        args.push(json!(offset));
        args.push(json!(count));
    }
}

fn zrangeby_args(
    command: &str,
    key: Value,
    min: Value,
    max: Value,
    opts: ZRangeByOptions,
) -> Vec<Value> {
    let mut args = vec![json!(command), key, min, max];
    if opts.with_scores {
        args.push(json!("WITHSCORES"));
    }
    push_limit(&mut args, opts.offset, opts.count);
    args
}

fn zrangebylex_args(
    command: &str,
    key: Value,
    min: Value,
    max: Value,
    opts: ZRangeByOptions,
) -> Vec<Value> {
    let mut args = vec![json!(command), key, min, max];
    push_limit(&mut args, opts.offset, opts.count);
    args
}

fn zintercard_args(keys: Vec<Value>, limit: Option<u64>) -> Vec<Value> {
    let mut args = vec![json!("ZINTERCARD"), json!(keys.len())];
    args.extend(keys);
    if let Some(limit) = limit {
        args.push(json!("LIMIT"));
        args.push(json!(limit));
    }
    args
}

fn zrandmember_args(key: Value, count: Option<i64>, with_scores: bool) -> Vec<Value> {
    let mut args = vec![json!("ZRANDMEMBER"), key];
    if let Some(count) = count {
        args.push(json!(count));
    }
    if with_scores {
        args.push(json!("WITHSCORES"));
    }
    args
}

fn zmpop_args(keys: Vec<Value>, mode: PopMode, count: Option<u64>) -> Vec<Value> {
    let mut args = vec![json!("ZMPOP"), json!(keys.len())];
    args.extend(keys);
    args.push(json!(mode.wire()));
    if let Some(count) = count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    args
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

fn zpop_args(command: &str, key: Value, count: Option<u64>) -> Vec<Value> {
    let mut args = vec![json!(command), key];
    if let Some(count) = count {
        args.push(json!(count));
    }
    args
}

impl Walsy {
    pub async fn zadd(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        opts: ZAddOptions,
    ) -> Result<Value, WalsyError> {
        let members = members
            .into_iter()
            .map(|(score, member)| (score.into(), member.into()))
            .collect();
        let args = zadd_args(key.into(), members, opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zrange(
        &self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        stop: impl Into<Value>,
        opts: ZRangeOptions,
    ) -> Result<Value, WalsyError> {
        let args = zrange_args(key.into(), start.into(), stop.into(), opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zpopmax(
        &self,
        key: impl Into<Value>,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let args = zpop_args("ZPOPMAX", key.into(), count);
        self.run_value(self.build(args)).await
    }

    pub async fn zpopmin(
        &self,
        key: impl Into<Value>,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let args = zpop_args("ZPOPMIN", key.into(), count);
        self.run_value(self.build(args)).await
    }

    pub async fn zmscore(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("ZMSCORE"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn zrem(
        &self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("ZREM"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn zscan(
        &self,
        key: impl Into<Value>,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> Result<Value, WalsyError> {
        let args = scan_args("ZSCAN", key.into(), cursor.into(), opts);
        self.run_value(
            self.build(args)
                .with_deserializer(deserialize_scan_response),
        )
        .await
    }

    pub async fn zunion(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        opts: ZSetOptions,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZUNION"), json!(keys.len())];
        args.extend(keys);
        push_zset_options(&mut args, &opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zunionstore(
        &self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        opts: ZSetOptions,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZUNIONSTORE"), destination.into(), json!(keys.len())];
        args.extend(keys);
        // Store variants take no WITHSCORES token.
        push_zset_options(
            &mut args,
            &ZSetOptions {
                with_scores: false,
                ..opts
            },
        );
        self.run_value(self.build(args)).await
    }

    pub async fn zinterstore(
        &self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        opts: ZSetOptions,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZINTERSTORE"), destination.into(), json!(keys.len())];
        args.extend(keys);
        // Store variants take no WITHSCORES token.
        push_zset_options(
            &mut args,
            &ZSetOptions {
                with_scores: false,
                ..opts
            },
        );
        self.run_value(self.build(args)).await
    }

    pub async fn zdiffstore(
        &self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZDIFFSTORE"), destination.into(), json!(keys.len())];
        args.extend(keys);
        self.run_value(self.build(args)).await
    }

    pub async fn zrangestore(
        &self,
        destination: impl Into<Value>,
        source: impl Into<Value>,
        start: impl Into<Value>,
        stop: impl Into<Value>,
        opts: ZRangeOptions,
    ) -> Result<Value, WalsyError> {
        let args = zrangestore_args(
            destination.into(),
            source.into(),
            start.into(),
            stop.into(),
            opts,
        );
        self.run_value(self.build(args)).await
    }

    pub async fn zrangebyscore(
        &self,
        key: impl Into<Value>,
        min: impl Into<Value>,
        max: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> Result<Value, WalsyError> {
        let args = zrangeby_args("ZRANGEBYSCORE", key.into(), min.into(), max.into(), opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zrevrangebyscore(
        &self,
        key: impl Into<Value>,
        max: impl Into<Value>,
        min: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> Result<Value, WalsyError> {
        let args = zrangeby_args("ZREVRANGEBYSCORE", key.into(), max.into(), min.into(), opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zrangebylex(
        &self,
        key: impl Into<Value>,
        min: impl Into<Value>,
        max: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> Result<Value, WalsyError> {
        let args = zrangebylex_args("ZRANGEBYLEX", key.into(), min.into(), max.into(), opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zrevrangebylex(
        &self,
        key: impl Into<Value>,
        max: impl Into<Value>,
        min: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> Result<Value, WalsyError> {
        let args = zrangebylex_args("ZREVRANGEBYLEX", key.into(), max.into(), min.into(), opts);
        self.run_value(self.build(args)).await
    }

    pub async fn zintercard(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        limit: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = zintercard_args(keys, limit);
        self.run_value(self.build(args)).await
    }

    pub async fn zrandmember(
        &self,
        key: impl Into<Value>,
        count: Option<i64>,
        with_scores: bool,
    ) -> Result<Value, WalsyError> {
        let args = zrandmember_args(key.into(), count, with_scores);
        self.run_value(self.build(args)).await
    }

    pub async fn zmpop(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        mode: PopMode,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = zmpop_args(keys, mode, count);
        self.run_value(self.build(args)).await
    }
}

fn push_zset_options(args: &mut Vec<Value>, opts: &ZSetOptions) {
    if let Some(weights) = &opts.weights {
        args.push(json!("WEIGHTS"));
        args.extend(weights.iter().map(|weight| js_number_value(*weight)));
    }
    if let Some(aggregate) = &opts.aggregate {
        args.push(json!("AGGREGATE"));
        args.push(json!(aggregate.wire()));
    }
    if opts.with_scores {
        args.push(json!("WITHSCORES"));
    }
}

impl Pipeline {
    pub fn zadd(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
        opts: ZAddOptions,
    ) -> &mut Self {
        let members = members
            .into_iter()
            .map(|(score, member)| (score.into(), member.into()))
            .collect();
        let args = zadd_args(key.into(), members, opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrange(
        &mut self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        stop: impl Into<Value>,
        opts: ZRangeOptions,
    ) -> &mut Self {
        let args = zrange_args(key.into(), start.into(), stop.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zpopmax(&mut self, key: impl Into<Value>, count: Option<u64>) -> &mut Self {
        let args = zpop_args("ZPOPMAX", key.into(), count);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zpopmin(&mut self, key: impl Into<Value>, count: Option<u64>) -> &mut Self {
        let args = zpop_args("ZPOPMIN", key.into(), count);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zmscore(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("ZMSCORE"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrem(
        &mut self,
        key: impl Into<Value>,
        members: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("ZREM"), key.into()];
        args.extend(members.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zscan(
        &mut self,
        key: impl Into<Value>,
        cursor: impl Into<Value>,
        opts: ScanOptions,
    ) -> &mut Self {
        let args = scan_args("ZSCAN", key.into(), cursor.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options).with_deserializer(deserialize_scan_response))
    }

    pub fn zunion(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        opts: ZSetOptions,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZUNION"), json!(keys.len())];
        args.extend(keys);
        push_zset_options(&mut args, &opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zunionstore(
        &mut self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        opts: ZSetOptions,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZUNIONSTORE"), destination.into(), json!(keys.len())];
        args.extend(keys);
        // Store variants take no WITHSCORES token.
        push_zset_options(
            &mut args,
            &ZSetOptions {
                with_scores: false,
                ..opts
            },
        );
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zinterstore(
        &mut self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        opts: ZSetOptions,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZINTERSTORE"), destination.into(), json!(keys.len())];
        args.extend(keys);
        // Store variants take no WITHSCORES token.
        push_zset_options(
            &mut args,
            &ZSetOptions {
                with_scores: false,
                ..opts
            },
        );
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zdiffstore(
        &mut self,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let mut args = vec![json!("ZDIFFSTORE"), destination.into(), json!(keys.len())];
        args.extend(keys);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrangestore(
        &mut self,
        destination: impl Into<Value>,
        source: impl Into<Value>,
        start: impl Into<Value>,
        stop: impl Into<Value>,
        opts: ZRangeOptions,
    ) -> &mut Self {
        let args = zrangestore_args(
            destination.into(),
            source.into(),
            start.into(),
            stop.into(),
            opts,
        );
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrangebyscore(
        &mut self,
        key: impl Into<Value>,
        min: impl Into<Value>,
        max: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> &mut Self {
        let args = zrangeby_args("ZRANGEBYSCORE", key.into(), min.into(), max.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrevrangebyscore(
        &mut self,
        key: impl Into<Value>,
        max: impl Into<Value>,
        min: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> &mut Self {
        let args = zrangeby_args("ZREVRANGEBYSCORE", key.into(), max.into(), min.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrangebylex(
        &mut self,
        key: impl Into<Value>,
        min: impl Into<Value>,
        max: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> &mut Self {
        let args = zrangebylex_args("ZRANGEBYLEX", key.into(), min.into(), max.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrevrangebylex(
        &mut self,
        key: impl Into<Value>,
        max: impl Into<Value>,
        min: impl Into<Value>,
        opts: ZRangeByOptions,
    ) -> &mut Self {
        let args = zrangebylex_args("ZREVRANGEBYLEX", key.into(), max.into(), min.into(), opts);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zintercard(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        limit: Option<u64>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = zintercard_args(keys, limit);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zrandmember(
        &mut self,
        key: impl Into<Value>,
        count: Option<i64>,
        with_scores: bool,
    ) -> &mut Self {
        let args = zrandmember_args(key.into(), count, with_scores);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn zmpop(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        mode: PopMode,
        count: Option<u64>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = zmpop_args(keys, mode, count);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zadd_orders_conditions_before_scores() {
        let args = zadd_args(
            json!("z"),
            vec![(json!(1), json!("a"))],
            ZAddOptions {
                nx: true,
                xx: false,
                gt: false,
                lt: false,
                ch: true,
                incr: true,
            },
        );
        assert_eq!(
            json!(args),
            json!(["ZADD", "z", "NX", "CH", "INCR", 1, "a"])
        );
    }

    #[test]
    fn zadd_nx_wins_over_xx_and_lt_over_gt() {
        let args = zadd_args(
            json!("z"),
            vec![],
            ZAddOptions {
                nx: true,
                xx: true,
                gt: true,
                lt: true,
                ch: false,
                incr: false,
            },
        );
        assert_eq!(json!(args), json!(["ZADD", "z", "NX", "LT"]));
    }

    #[test]
    fn zrange_limit_needs_offset_and_count() {
        let args = zrange_args(
            json!("z"),
            json!(0),
            json!(10),
            ZRangeOptions {
                by_score: true,
                by_lex: false,
                rev: false,
                offset: Some(1),
                count: None,
                with_scores: false,
            },
        );
        assert_eq!(json!(args), json!(["ZRANGE", "z", 0, 10, "BYSCORE"]));
    }

    #[test]
    fn zrange_emits_limit_with_real_count() {
        let args = zrange_args(
            json!("z"),
            json!(0),
            json!(10),
            ZRangeOptions {
                by_score: true,
                by_lex: false,
                rev: true,
                offset: Some(1),
                count: Some(5),
                with_scores: true,
            },
        );
        assert_eq!(
            json!(args),
            json!([
                "ZRANGE",
                "z",
                0,
                10,
                "BYSCORE",
                "REV",
                "LIMIT",
                1,
                5,
                "WITHSCORES"
            ])
        );
    }

    #[test]
    fn zpop_count_is_optional() {
        assert_eq!(
            json!(zpop_args("ZPOPMAX", json!("z"), None)),
            json!(["ZPOPMAX", "z"])
        );
        assert_eq!(
            json!(zpop_args("ZPOPMIN", json!("z"), Some(2))),
            json!(["ZPOPMIN", "z", 2])
        );
    }

    #[test]
    fn zadd_gt_and_ch_order() {
        let args = zadd_args(
            json!("z"),
            vec![(json!(2), json!("b"))],
            ZAddOptions {
                gt: true,
                ch: true,
                ..Default::default()
            },
        );
        assert_eq!(json!(args), json!(["ZADD", "z", "CH", "GT", 2, "b"]));
    }

    #[test]
    fn zscan_emits_match_then_count() {
        let opts = ScanOptions {
            match_: Some("m*".to_owned()),
            count: Some(7),
            ..Default::default()
        };
        assert_eq!(
            json!(scan_args("ZSCAN", json!("z"), json!(0), opts)),
            json!(["ZSCAN", "z", 0, "MATCH", "m*", "COUNT", 7])
        );
        assert_eq!(
            json!(scan_args(
                "ZSCAN",
                json!("z"),
                json!(0),
                ScanOptions::default()
            )),
            json!(["ZSCAN", "z", 0])
        );
    }

    #[test]
    fn zrangestore_mirrors_zrange_tail() {
        let opts = ZRangeOptions {
            by_score: true,
            rev: true,
            offset: Some(0),
            count: Some(5),
            ..Default::default()
        };
        assert_eq!(
            json!(zrangestore_args(
                json!("dst"),
                json!("src"),
                json!(0),
                json!(9),
                opts
            )),
            json!([
                "ZRANGESTORE",
                "dst",
                "src",
                0,
                9,
                "BYSCORE",
                "REV",
                "LIMIT",
                0,
                5
            ])
        );
        // with_scores must never leak into the store variant.
        let opts = ZRangeOptions {
            with_scores: true,
            ..Default::default()
        };
        assert_eq!(
            json!(zrangestore_args(
                json!("dst"),
                json!("src"),
                json!(0),
                json!(-1),
                opts
            )),
            json!(["ZRANGESTORE", "dst", "src", 0, -1])
        );
    }

    #[test]
    fn zrangeby_variants_order_keywords() {
        let opts = ZRangeByOptions {
            with_scores: true,
            offset: Some(2),
            count: Some(4),
        };
        assert_eq!(
            json!(zrangeby_args(
                "ZRANGEBYSCORE",
                json!("z"),
                json!("-inf"),
                json!("+inf"),
                opts
            )),
            json!([
                "ZRANGEBYSCORE",
                "z",
                "-inf",
                "+inf",
                "WITHSCORES",
                "LIMIT",
                2,
                4
            ])
        );
        assert_eq!(
            json!(zrangebylex_args(
                "ZRANGEBYLEX",
                json!("z"),
                json!("[a"),
                json!("[z"),
                ZRangeByOptions {
                    with_scores: true,
                    offset: Some(1),
                    count: None,
                }
            )),
            json!(["ZRANGEBYLEX", "z", "[a", "[z"])
        );
    }

    #[test]
    fn zintercard_zrandmember_zmpop_wire() {
        assert_eq!(
            json!(zintercard_args(vec![json!("a"), json!("b")], Some(3))),
            json!(["ZINTERCARD", 2, "a", "b", "LIMIT", 3])
        );
        assert_eq!(
            json!(zrandmember_args(json!("z"), Some(2), true)),
            json!(["ZRANDMEMBER", "z", 2, "WITHSCORES"])
        );
        assert_eq!(
            json!(zmpop_args(
                vec![json!("a"), json!("b")],
                PopMode::Max,
                Some(5)
            )),
            json!(["ZMPOP", 2, "a", "b", "MAX", "COUNT", 5])
        );
        assert_eq!(
            json!(zmpop_args(vec![json!("a")], PopMode::Min, None)),
            json!(["ZMPOP", 1, "a", "MIN"])
        );
    }

    #[test]
    fn store_options_order_and_aggregate_wire() {
        let mut args = vec![
            json!("ZUNIONSTORE"),
            json!("dst"),
            json!(2),
            json!("a"),
            json!("b"),
        ];
        push_zset_options(
            &mut args,
            &ZSetOptions {
                weights: Some(vec![1.0, 2.0]),
                aggregate: Some(StoreAggregate::Max),
                with_scores: false,
            },
        );
        assert_eq!(
            json!(args),
            json!([
                "ZUNIONSTORE",
                "dst",
                2,
                "a",
                "b",
                "WEIGHTS",
                1,
                2,
                "AGGREGATE",
                "MAX"
            ])
        );
    }
}
