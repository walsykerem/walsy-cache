use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::walsy::Walsy;

commands! {
    getbit: "GETBIT", key, offset;
    setbit: "SETBIT", key, offset, value;
}

/// Options for [`Walsy::bitop`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitOp {
    And,
    Or,
    Xor,
    Not,
    Diff,
    Diff1,
    AndOr,
    One,
}

impl BitOp {
    fn token(self) -> &'static str {
        match self {
            BitOp::And => "AND",
            BitOp::Or => "OR",
            BitOp::Xor => "XOR",
            BitOp::Not => "NOT",
            BitOp::Diff => "DIFF",
            BitOp::Diff1 => "DIFF1",
            BitOp::AndOr => "ANDOR",
            BitOp::One => "ONE",
        }
    }
}

/// Unit a range window is counted in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitRangeMode {
    Byte,
    Bit,
}

impl BitRangeMode {
    fn token(self) -> &'static str {
        match self {
            BitRangeMode::Byte => "BYTE",
            BitRangeMode::Bit => "BIT",
        }
    }
}

/// Optional start/end window shared by `BITCOUNT` and `BITPOS`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BitRange {
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub mode: Option<BitRangeMode>,
}

fn push_range(args: &mut Vec<Value>, range: BitRange) {
    let Some(start) = range.start else {
        return;
    };
    args.push(json!(start));
    if let Some(end) = range.end {
        args.push(json!(end));
        // The unit token is only accepted after the end index.
        if let Some(mode) = range.mode {
            args.push(json!(mode.token()));
        }
    }
}

fn bitcount_args(key: Value, range: BitRange) -> Vec<Value> {
    let mut args = vec![json!("BITCOUNT"), key];
    push_range(&mut args, range);
    args
}

fn bitpos_args(key: Value, bit: u8, range: BitRange) -> Vec<Value> {
    let mut args = vec![json!("BITPOS"), key, json!(bit)];
    push_range(&mut args, range);
    args
}

/// One step of a `BITFIELD` / `BITFIELD_RO` call, sent in call order.
#[derive(Debug, Clone, PartialEq)]
pub enum BitFieldOp {
    Get {
        encoding: String,
        offset: Value,
    },
    Set {
        encoding: String,
        offset: Value,
        value: i64,
    },
    IncrBy {
        encoding: String,
        offset: Value,
        increment: i64,
    },
    Overflow(BitFieldOverflow),
}

/// Overflow behaviour for `BITFIELD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BitFieldOverflow {
    Wrap,
    Sat,
    Fail,
}

impl BitFieldOverflow {
    fn token(self) -> &'static str {
        match self {
            BitFieldOverflow::Wrap => "WRAP",
            BitFieldOverflow::Sat => "SAT",
            BitFieldOverflow::Fail => "FAIL",
        }
    }
}

fn bitop_args(operation: BitOp, destination: Value, keys: Vec<Value>) -> Vec<Value> {
    let mut args = vec![json!("BITOP"), json!(operation.token()), destination];
    args.extend(keys);
    args
}

fn bitfield_args(
    command: &str,
    key: Value,
    ops: impl IntoIterator<Item = BitFieldOp>,
) -> Vec<Value> {
    let mut args = vec![json!(command), key];
    for op in ops {
        match op {
            BitFieldOp::Get { encoding, offset } => {
                args.push(json!("GET"));
                args.push(json!(encoding));
                args.push(offset);
            }
            BitFieldOp::Set {
                encoding,
                offset,
                value,
            } => {
                args.push(json!("SET"));
                args.push(json!(encoding));
                args.push(offset);
                args.push(json!(value));
            }
            BitFieldOp::IncrBy {
                encoding,
                offset,
                increment,
            } => {
                args.push(json!("INCRBY"));
                args.push(json!(encoding));
                args.push(offset);
                args.push(json!(increment));
            }
            BitFieldOp::Overflow(overflow) => {
                args.push(json!("OVERFLOW"));
                args.push(json!(overflow.token()));
            }
        }
    }
    args
}

impl Walsy {
    pub async fn bitcount(
        &self,
        key: impl Into<Value>,
        range: BitRange,
    ) -> Result<Value, WalsyError> {
        let args = bitcount_args(key.into(), range);
        self.run_value(self.build(args)).await
    }

    pub async fn bitpos(
        &self,
        key: impl Into<Value>,
        bit: u8,
        range: BitRange,
    ) -> Result<Value, WalsyError> {
        let args = bitpos_args(key.into(), bit, range);
        self.run_value(self.build(args)).await
    }

    pub async fn bitop(
        &self,
        operation: BitOp,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = bitop_args(
            operation,
            destination.into(),
            keys.into_iter().map(Into::into).collect(),
        );
        self.run_value(self.build(args)).await
    }

    pub async fn bitfield(
        &self,
        key: impl Into<Value>,
        ops: impl IntoIterator<Item = BitFieldOp>,
    ) -> Result<Value, WalsyError> {
        let args = bitfield_args("BITFIELD", key.into(), ops);
        self.run_value(self.build(args)).await
    }

    pub async fn bitfield_ro(
        &self,
        key: impl Into<Value>,
        ops: impl IntoIterator<Item = BitFieldOp>,
    ) -> Result<Value, WalsyError> {
        let args = bitfield_args("BITFIELD_RO", key.into(), ops);
        self.run_value(self.build(args)).await
    }
}

impl Pipeline {
    pub fn bitcount(&mut self, key: impl Into<Value>, range: BitRange) -> &mut Self {
        let args = bitcount_args(key.into(), range);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn bitpos(&mut self, key: impl Into<Value>, bit: u8, range: BitRange) -> &mut Self {
        let args = bitpos_args(key.into(), bit, range);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn bitop(
        &mut self,
        operation: BitOp,
        destination: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let args = bitop_args(
            operation,
            destination.into(),
            keys.into_iter().map(Into::into).collect(),
        );
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn bitfield(
        &mut self,
        key: impl Into<Value>,
        ops: impl IntoIterator<Item = BitFieldOp>,
    ) -> &mut Self {
        let args = bitfield_args("BITFIELD", key.into(), ops);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn bitfield_ro(
        &mut self,
        key: impl Into<Value>,
        ops: impl IntoIterator<Item = BitFieldOp>,
    ) -> &mut Self {
        let args = bitfield_args("BITFIELD_RO", key.into(), ops);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitcount_byte_range_is_flat() {
        let range = BitRange {
            start: Some(0),
            end: Some(-1),
            mode: Some(BitRangeMode::Byte),
        };
        assert_eq!(
            json!(bitcount_args(json!("k"), range)),
            json!(["BITCOUNT", "k", 0, -1, "BYTE"])
        );
    }

    #[test]
    fn bitcount_without_range_sends_key_only() {
        assert_eq!(
            json!(bitcount_args(json!("k"), BitRange::default())),
            json!(["BITCOUNT", "k"])
        );
    }

    #[test]
    fn bitpos_bit_range_is_flat() {
        let range = BitRange {
            start: Some(0),
            end: Some(-1),
            mode: Some(BitRangeMode::Bit),
        };
        assert_eq!(
            json!(bitpos_args(json!("k"), 1, range)),
            json!(["BITPOS", "k", 1, 0, -1, "BIT"])
        );
    }

    #[test]
    fn bitpos_start_only_has_no_unit_token() {
        let range = BitRange {
            start: Some(2),
            end: None,
            mode: Some(BitRangeMode::Byte),
        };
        assert_eq!(
            json!(bitpos_args(json!("k"), 0, range)),
            json!(["BITPOS", "k", 0, 2])
        );
    }

    #[test]
    fn bitop_spreads_keys_after_destination() {
        assert_eq!(
            json!(bitop_args(
                BitOp::Diff1,
                json!("dest"),
                vec![json!("a"), json!("b")]
            )),
            json!(["BITOP", "DIFF1", "dest", "a", "b"])
        );
    }

    #[test]
    fn bitfield_get_and_set_keep_call_order() {
        let ops = [
            BitFieldOp::Get {
                encoding: "u8".into(),
                offset: json!(0),
            },
            BitFieldOp::Set {
                encoding: "u8".into(),
                offset: json!(8),
                value: 255,
            },
        ];
        assert_eq!(
            json!(bitfield_args("BITFIELD", json!("k"), ops)),
            json!(["BITFIELD", "k", "GET", "u8", 0, "SET", "u8", 8, 255])
        );
    }

    #[test]
    fn bitfield_overflows_before_incrby() {
        let ops = [
            BitFieldOp::Overflow(BitFieldOverflow::Fail),
            BitFieldOp::IncrBy {
                encoding: "u8".into(),
                offset: json!(100),
                increment: 1,
            },
        ];
        assert_eq!(
            json!(bitfield_args("BITFIELD", json!("k"), ops)),
            json!(["BITFIELD", "k", "OVERFLOW", "FAIL", "INCRBY", "u8", 100, 1])
        );
    }

    #[test]
    fn bitfield_ro_sends_get() {
        let ops = [BitFieldOp::Get {
            encoding: "u8".into(),
            offset: json!("#0"),
        }];
        assert_eq!(
            json!(bitfield_args("BITFIELD_RO", json!("k"), ops)),
            json!(["BITFIELD_RO", "k", "GET", "u8", "#0"])
        );
    }
}
