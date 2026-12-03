use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::walsy::Walsy;

impl Walsy {
    pub async fn pfadd(
        &self,
        key: impl Into<Value>,
        elements: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("PFADD"), key.into()];
        args.extend(elements.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn pfcount(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("PFCOUNT")];
        args.extend(keys.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }

    pub async fn pfmerge(
        &self,
        destination: impl Into<Value>,
        sources: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("PFMERGE"), destination.into()];
        args.extend(sources.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }
}

impl Pipeline {
    pub fn pfadd(
        &mut self,
        key: impl Into<Value>,
        elements: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("PFADD"), key.into()];
        args.extend(elements.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn pfcount(&mut self, keys: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let mut args = vec![json!("PFCOUNT")];
        args.extend(keys.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn pfmerge(
        &mut self,
        destination: impl Into<Value>,
        sources: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut args = vec![json!("PFMERGE"), destination.into()];
        args.extend(sources.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}
