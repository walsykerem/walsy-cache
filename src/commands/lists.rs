use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::walsy::Walsy;

commands! {
    lindex: "LINDEX", key, index;
    llen: "LLEN", key;
    lmove: "LMOVE", source, destination, from, to;
    lrange: "LRANGE", key, start, stop;
    lrem: "LREM", key, count, element;
    lset: "LSET", key, index, element;
    ltrim: "LTRIM", key, start, stop;
    linsert: "LINSERT", key, position, pivot, element;
}

/// Optional search constraints for [`Walsy::lpos`].
#[derive(Debug, Clone, Copy, Default)]
pub struct LPosOptions {
    pub rank: Option<i64>,
    pub count: Option<u64>,
    pub max_len: Option<u64>,
}

/// Side picked by [`Walsy::lmpop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LMPopDirection {
    Left,
    Right,
}

impl LMPopDirection {
    fn wire(self) -> &'static str {
        match self {
            Self::Left => "LEFT",
            Self::Right => "RIGHT",
        }
    }
}

fn flat(prefix: &str, key: Value, values: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned()), key];
    args.extend(values);
    args
}

fn lpos_args(key: Value, element: Value, options: LPosOptions) -> Vec<Value> {
    let mut args = vec![json!("LPOS"), key, element];
    if let Some(rank) = options.rank {
        args.push(json!("RANK"));
        args.push(json!(rank));
    }
    if let Some(count) = options.count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    if let Some(max_len) = options.max_len {
        args.push(json!("MAXLEN"));
        args.push(json!(max_len));
    }
    args
}

fn lmpop_args(keys: &[Value], direction: LMPopDirection, count: Option<u64>) -> Vec<Value> {
    let mut args = vec![json!("LMPOP"), json!(keys.len())];
    args.extend(keys.iter().cloned());
    args.push(json!(direction.wire()));
    if let Some(count) = count {
        args.push(json!("COUNT"));
        args.push(json!(count));
    }
    args
}

impl Walsy {
    pub async fn lpush(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("LPUSH", key.into(), values.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn lpushx(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("LPUSHX", key.into(), values.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn rpush(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("RPUSH", key.into(), values.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn rpushx(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("RPUSHX", key.into(), values.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn lpop(
        &self,
        key: impl Into<Value>,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("LPOP"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn rpop(
        &self,
        key: impl Into<Value>,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("RPOP"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn lpos(
        &self,
        key: impl Into<Value>,
        element: impl Into<Value>,
        options: LPosOptions,
    ) -> Result<Value, WalsyError> {
        let args = lpos_args(key.into(), element.into(), options);
        self.run_value(self.build(args)).await
    }

    pub async fn lmpop(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        direction: LMPopDirection,
        count: Option<u64>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = lmpop_args(&keys, direction, count);
        self.run_value(self.build(args)).await
    }
}

impl Pipeline {
    pub fn lpush(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = flat("LPUSH", key.into(), values.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn lpushx(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = flat("LPUSHX", key.into(), values.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn rpush(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = flat("RPUSH", key.into(), values.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn rpushx(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = flat("RPUSHX", key.into(), values.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn lpop(&mut self, key: impl Into<Value>, count: Option<u64>) -> &mut Self {
        let mut args = vec![json!("LPOP"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn rpop(&mut self, key: impl Into<Value>, count: Option<u64>) -> &mut Self {
        let mut args = vec![json!("RPOP"), key.into()];
        if let Some(count) = count {
            args.push(json!(count));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn lpos(
        &mut self,
        key: impl Into<Value>,
        element: impl Into<Value>,
        options: LPosOptions,
    ) -> &mut Self {
        let args = lpos_args(key.into(), element.into(), options);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn lmpop(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        direction: LMPopDirection,
        count: Option<u64>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = lmpop_args(&keys, direction, count);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lpos_emits_rank_count_and_maxlen_in_order() {
        assert_eq!(
            json!(lpos_args(
                json!("mylist"),
                json!("a"),
                LPosOptions {
                    rank: Some(-1),
                    count: Some(2),
                    max_len: Some(100)
                }
            )),
            json!(["LPOS", "mylist", "a", "RANK", -1, "COUNT", 2, "MAXLEN", 100])
        );
    }

    #[test]
    fn lpos_without_options_sends_only_key_and_element() {
        assert_eq!(
            json!(lpos_args(
                json!("mylist"),
                json!("a"),
                LPosOptions::default()
            )),
            json!(["LPOS", "mylist", "a"])
        );
    }

    #[test]
    fn lmpop_sends_numkeys_direction_and_count() {
        let keys = [json!("a"), json!("b")];
        assert_eq!(
            json!(lmpop_args(&keys, LMPopDirection::Left, Some(3))),
            json!(["LMPOP", 2, "a", "b", "LEFT", "COUNT", 3])
        );
    }

    #[test]
    fn lmpop_omits_count_when_absent() {
        let keys = [json!("a")];
        assert_eq!(
            json!(lmpop_args(&keys, LMPopDirection::Right, None)),
            json!(["LMPOP", 1, "a", "RIGHT"])
        );
    }

    #[test]
    fn lpop_only_appends_count_when_present() {
        assert_eq!(
            json!(flat("LPOP", json!("k"), [json!(2)])),
            json!(["LPOP", "k", 2])
        );
    }
}
