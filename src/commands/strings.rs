use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::walsy::Walsy;

commands! {
    append: "APPEND", key, value;
    decr: "DECR", key;
    decrby: "DECRBY", key, decrement;
    get: "GET", key;
    getrange: "GETRANGE", key, start, end;
    getset: "GETSET", key, value;
    getdel: "GETDEL", key;
    incr: "INCR", key;
    incrby: "INCRBY", key, increment;
    incrbyfloat: "INCRBYFLOAT", key, increment;
    psetex: "PSETEX", key, ttl, value;
    setex: "SETEX", key, ttl, value;
    setnx: "SETNX", key, value;
    setrange: "SETRANGE", key, offset, value;
    strlen: "STRLEN", key;
}

/// Options for [`Walsy::set`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SetOptions {
    pub ex: Option<u64>,
    pub px: Option<u64>,
    pub exat: Option<u64>,
    pub pxat: Option<u64>,
    pub keep_ttl: bool,
    pub nx: bool,
    pub xx: bool,
    pub get: bool,
}

impl SetOptions {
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

    pub fn nx(mut self) -> Self {
        self.nx = true;
        self
    }

    pub fn xx(mut self) -> Self {
        self.xx = true;
        self
    }

    pub fn get(mut self) -> Self {
        self.get = true;
        self
    }

    pub fn keep_ttl(mut self) -> Self {
        self.keep_ttl = true;
        self
    }
}

fn flat(prefix: &str, values: impl IntoIterator<Item = Value>) -> Vec<Value> {
    let mut args = vec![Value::String(prefix.to_owned())];
    args.extend(values);
    args
}

impl Walsy {
    pub async fn mget(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let args = flat("MGET", keys.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn mset(
        &self,
        values: impl IntoIterator<Item = (impl Into<String>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("MSET")];
        for (key, value) in values {
            args.push(json!(key.into()));
            args.push(opts_value(value.into()));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn msetnx(
        &self,
        values: impl IntoIterator<Item = (impl Into<String>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("MSETNX")];
        for (key, value) in values {
            args.push(json!(key.into()));
            args.push(opts_value(value.into()));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn set(
        &self,
        key: impl Into<String>,
        value: impl Into<Value>,
        opts: SetOptions,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SET"), json!(key.into()), opts_value(value.into())];
        if opts.nx {
            args.push(json!("NX"));
        } else if opts.xx {
            args.push(json!("XX"));
        }
        if opts.get {
            args.push(json!("GET"));
        }
        if let Some(ex) = opts.ex {
            args.push(json!("EX"));
            args.push(json!(ex));
        } else if let Some(px) = opts.px {
            args.push(json!("PX"));
            args.push(json!(px));
        } else if let Some(exat) = opts.exat {
            args.push(json!("EXAT"));
            args.push(json!(exat));
        } else if let Some(pxat) = opts.pxat {
            args.push(json!("PXAT"));
            args.push(json!(pxat));
        } else if opts.keep_ttl {
            args.push(json!("KEEPTTL"));
        }
        self.run_value(self.build(args)).await
    }
}

/// Options for [`Walsy::getex`].
#[derive(Debug, Clone, Copy, Default)]
pub struct GetExOptions {
    pub ex: Option<u64>,
    pub px: Option<u64>,
    pub exat: Option<u64>,
    pub pxat: Option<u64>,
    pub persist: bool,
}

impl Walsy {
    pub async fn getex(
        &self,
        key: impl Into<String>,
        opts: GetExOptions,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("GETEX"), json!(key.into())];
        if let Some(ex) = opts.ex {
            args.push(json!("EX"));
            args.push(json!(ex));
        } else if let Some(px) = opts.px {
            args.push(json!("PX"));
            args.push(json!(px));
        } else if let Some(exat) = opts.exat {
            args.push(json!("EXAT"));
            args.push(json!(exat));
        } else if let Some(pxat) = opts.pxat {
            args.push(json!("PXAT"));
            args.push(json!(pxat));
        } else if opts.persist {
            args.push(json!("PERSIST"));
        }
        self.run_value(self.build(args)).await
    }
}

pub(crate) fn opts_value(value: Value) -> Value {
    match value {
        Value::Object(_) | Value::Array(_) => Value::String(value.to_string()),
        other => other,
    }
}

impl Pipeline {
    pub fn mget(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = flat("MGET", keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn mset(
        &mut self,
        values: impl IntoIterator<Item = (impl Into<String>, impl Into<Value>)>,
    ) -> &mut Self {
        let mut args = vec![json!("MSET")];
        for (key, value) in values {
            args.push(json!(key.into()));
            args.push(opts_value(value.into()));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn msetnx(
        &mut self,
        values: impl IntoIterator<Item = (impl Into<String>, impl Into<Value>)>,
    ) -> &mut Self {
        let mut args = vec![json!("MSETNX")];
        for (key, value) in values {
            args.push(json!(key.into()));
            args.push(opts_value(value.into()));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn set(
        &mut self,
        key: impl Into<String>,
        value: impl Into<Value>,
        opts: SetOptions,
    ) -> &mut Self {
        let mut args = vec![json!("SET"), json!(key.into()), opts_value(value.into())];
        if opts.nx {
            args.push(json!("NX"));
        } else if opts.xx {
            args.push(json!("XX"));
        }
        if opts.get {
            args.push(json!("GET"));
        }
        if let Some(ex) = opts.ex {
            args.push(json!("EX"));
            args.push(json!(ex));
        } else if let Some(px) = opts.px {
            args.push(json!("PX"));
            args.push(json!(px));
        } else if let Some(exat) = opts.exat {
            args.push(json!("EXAT"));
            args.push(json!(exat));
        } else if let Some(pxat) = opts.pxat {
            args.push(json!("PXAT"));
            args.push(json!(pxat));
        } else if opts.keep_ttl {
            args.push(json!("KEEPTTL"));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn getex(&mut self, key: impl Into<String>, opts: GetExOptions) -> &mut Self {
        let mut args = vec![json!("GETEX"), json!(key.into())];
        if let Some(ex) = opts.ex {
            args.push(json!("EX"));
            args.push(json!(ex));
        } else if let Some(px) = opts.px {
            args.push(json!("PX"));
            args.push(json!(px));
        } else if let Some(exat) = opts.exat {
            args.push(json!("EXAT"));
            args.push(json!(exat));
        } else if let Some(pxat) = opts.pxat {
            args.push(json!("PXAT"));
            args.push(json!(pxat));
        } else if opts.persist {
            args.push(json!("PERSIST"));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}
