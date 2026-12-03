use serde_json::{json, Value};
use sha1::{Digest, Sha1};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::walsy::Walsy;

fn script_args(prefix: &str, script: &str, keys: &[Value], args: &[Value]) -> Vec<Value> {
    let mut command = vec![json!(prefix), json!(script), json!(keys.len())];
    command.extend(keys.iter().cloned());
    command.extend(args.iter().cloned());
    command
}

impl Walsy {
    /// Creates a [`Script`] handle for `source`.
    pub fn create_script(&self, source: impl Into<String>) -> Script {
        Script::new(source)
    }

    /// Creates a read-only [`ScriptRO`] handle for `source`.
    pub fn create_script_ro(&self, source: impl Into<String>) -> ScriptRO {
        ScriptRO(Script::new(source))
    }
}

/// A script whose digest is computed once.
pub struct Script {
    source: String,
    sha1: String,
}

impl Script {
    pub fn new(source: impl Into<String>) -> Self {
        let source = source.into();
        let mut hasher = Sha1::new();
        hasher.update(source.as_bytes());
        let sha1 = format!("{:x}", hasher.finalize());
        Self { source, sha1 }
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn sha1(&self) -> &str {
        &self.sha1
    }

    pub async fn eval(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        client.eval(&self.source, keys, args).await
    }

    pub async fn eval_ro(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        client.eval_ro(&self.source, keys, args).await
    }

    pub async fn evalsha(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        client.evalsha(&self.sha1, keys, args).await
    }

    /// Tries `EVALSHA` first and falls back to `EVAL` when the server reports `NOSCRIPT`.
    pub async fn exec(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        match self.evalsha(client, keys.clone(), args.clone()).await {
            Ok(value) => Ok(value),
            Err(error) if error.text().to_lowercase().contains("noscript") => {
                self.eval(client, keys, args).await
            }
            Err(error) => Err(error),
        }
    }

    pub async fn evalsha_ro(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        client.evalsha_ro(&self.sha1, keys, args).await
    }

    pub async fn load(&self, client: &Walsy) -> Result<Value, WalsyError> {
        client.script_load(&self.source).await
    }
}

/// A read-only script handle: every call uses the `_RO` verbs.
pub struct ScriptRO(Script);

impl ScriptRO {
    pub fn new(source: impl Into<String>) -> Self {
        Self(Script::new(source))
    }

    pub fn source(&self) -> &str {
        self.0.source()
    }

    pub fn sha1(&self) -> &str {
        self.0.sha1()
    }

    pub async fn eval(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        self.0.eval_ro(client, keys, args).await
    }

    pub async fn evalsha(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        self.0.evalsha_ro(client, keys, args).await
    }

    /// Tries `EVALSHA_RO` first and falls back to `EVAL_RO` on `NOSCRIPT`.
    pub async fn exec(
        &self,
        client: &Walsy,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        match self.evalsha(client, keys.clone(), args.clone()).await {
            Ok(value) => Ok(value),
            Err(error) if error.text().to_lowercase().contains("noscript") => {
                self.eval(client, keys, args).await
            }
            Err(error) => Err(error),
        }
    }
}

impl Walsy {
    pub async fn eval(
        &self,
        source: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        self.run_value(self.build(script_args("EVAL", &source.into(), &keys, &args)))
            .await
    }

    pub async fn eval_ro(
        &self,
        source: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        self.run_value(self.build(script_args("EVAL_RO", &source.into(), &keys, &args)))
            .await
    }

    pub async fn evalsha(
        &self,
        sha1: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        self.run_value(self.build(script_args("EVALSHA", &sha1.into(), &keys, &args)))
            .await
    }

    pub async fn evalsha_ro(
        &self,
        sha1: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        self.run_value(self.build(script_args("EVALSHA_RO", &sha1.into(), &keys, &args)))
            .await
    }

    pub async fn script_load(&self, source: impl Into<String>) -> Result<Value, WalsyError> {
        let args = vec![json!("SCRIPT"), json!("LOAD"), json!(source.into())];
        self.run_value(self.build(args)).await
    }

    pub async fn script_exists(
        &self,
        sha1s: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SCRIPT"), json!("EXISTS")];
        args.extend(sha1s.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn script_flush(&self, mode: Option<String>) -> Result<Value, WalsyError> {
        let mut args = vec![json!("SCRIPT"), json!("FLUSH")];
        if let Some(mode) = mode {
            args.push(json!(mode));
        }
        self.run_value(self.build(args)).await
    }

    pub async fn fcall(
        &self,
        name: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        self.run_value(self.build(script_args("FCALL", &name.into(), &keys, &args)))
            .await
    }

    pub async fn fcall_ro(
        &self,
        name: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        self.run_value(self.build(script_args("FCALL_RO", &name.into(), &keys, &args)))
            .await
    }
}

impl Pipeline {
    pub fn eval(
        &mut self,
        source: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        let command = script_args("EVAL", &source.into(), &keys, &args);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn eval_ro(
        &mut self,
        source: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        let command = script_args("EVAL_RO", &source.into(), &keys, &args);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn evalsha(
        &mut self,
        sha1: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        let command = script_args("EVALSHA", &sha1.into(), &keys, &args);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn evalsha_ro(
        &mut self,
        sha1: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        let command = script_args("EVALSHA_RO", &sha1.into(), &keys, &args);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn script_load(&mut self, source: impl Into<String>) -> &mut Self {
        let args = vec![json!("SCRIPT"), json!("LOAD"), json!(source.into())];
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn script_exists(
        &mut self,
        sha1s: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("SCRIPT"), json!("EXISTS")];
        args.extend(sha1s.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn script_flush(&mut self, mode: Option<String>) -> &mut Self {
        let mut args = vec![json!("SCRIPT"), json!("FLUSH")];
        if let Some(mode) = mode {
            args.push(json!(mode));
        }
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn fcall(
        &mut self,
        name: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        let command = script_args("FCALL", &name.into(), &keys, &args);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn fcall_ro(
        &mut self,
        name: impl Into<String>,
        keys: impl IntoIterator<Item = Value>,
        args: impl IntoIterator<Item = Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().collect();
        let args: Vec<Value> = args.into_iter().collect();
        let command = script_args("FCALL_RO", &name.into(), &keys, &args);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digest_matches_known_sha1() {
        assert_eq!(
            Script::new("return 1").sha1(),
            "e0e1f9fabfc9d4800c877a703b823ac0578ff8db"
        );
    }

    #[test]
    fn fcall_sends_the_key_count_before_keys() {
        assert_eq!(
            json!(script_args("FCALL", "f", &[json!("k")], &[json!("a")])),
            json!(["FCALL", "f", 1, "k", "a"])
        );
        assert_eq!(
            json!(script_args("FCALL_RO", "f", &[], &[])),
            json!(["FCALL_RO", "f", 0])
        );
    }
}
