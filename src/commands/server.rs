use serde_json::{json, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::{kv_array_to_object, to_js_string};
use crate::walsy::Walsy;

commands! {
    echo: "ECHO", message;
    time: "TIME";
    publish: "PUBLISH", channel, message;
}

fn ping_args(message: Option<Value>) -> Vec<Value> {
    let mut args = vec![json!("PING")];
    if let Some(message) = message {
        args.push(message);
    }
    args
}

fn client_setinfo_args(attribute: impl Into<Value>, value: impl Into<Value>) -> Vec<Value> {
    let attribute = to_js_string(&attribute.into()).to_uppercase();
    vec![
        json!("CLIENT"),
        json!("SETINFO"),
        json!(attribute),
        value.into(),
    ]
}

fn function_load_args(code: Value, replace: bool) -> Vec<Value> {
    let mut args = vec![json!("FUNCTION"), json!("LOAD")];
    if replace {
        args.push(json!("REPLACE"));
    }
    args.push(code);
    args
}

fn deserialize_function_list(result: Value) -> Value {
    let libraries = match result.as_array() {
        Some(libraries) => libraries,
        None => return json!([]),
    };
    Value::Array(
        libraries
            .iter()
            .map(|raw| {
                let library = kv_array_to_object(raw.clone());
                let functions = library
                    .get("functions")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let functions = Value::Array(
                    functions
                        .iter()
                        .map(|raw| {
                            let function = kv_array_to_object(raw.clone());
                            let mut parsed = serde_json::Map::new();
                            parsed.insert(
                                "name".to_owned(),
                                function.get("name").cloned().unwrap_or(Value::Null),
                            );
                            if let Some(description) = function.get("description") {
                                if !description.is_null() {
                                    parsed.insert("description".to_owned(), description.clone());
                                }
                            }
                            parsed.insert(
                                "flags".to_owned(),
                                function.get("flags").cloned().unwrap_or_else(|| json!([])),
                            );
                            Value::Object(parsed)
                        })
                        .collect(),
                );
                let mut parsed = serde_json::Map::new();
                parsed.insert(
                    "libraryName".to_owned(),
                    library.get("library_name").cloned().unwrap_or(Value::Null),
                );
                parsed.insert(
                    "engine".to_owned(),
                    library.get("engine").cloned().unwrap_or(Value::Null),
                );
                parsed.insert("functions".to_owned(), functions);
                if let Some(code) = library.get("library_code") {
                    if !code.is_null() {
                        parsed.insert("libraryCode".to_owned(), code.clone());
                    }
                }
                Value::Object(parsed)
            })
            .collect(),
    )
}

fn deserialize_function_stats(result: Value) -> Value {
    let root = kv_array_to_object(result);
    let engines = kv_array_to_object(root.get("engines").cloned().unwrap_or(Value::Null));
    let mut parsed = serde_json::Map::new();
    for (name, value) in engines.as_object().into_iter().flat_map(|map| map.clone()) {
        let counts = kv_array_to_object(value);
        let mut entry = serde_json::Map::new();
        entry.insert(
            "librariesCount".to_owned(),
            counts
                .get("libraries_count")
                .cloned()
                .unwrap_or(Value::Null),
        );
        entry.insert(
            "functionsCount".to_owned(),
            counts
                .get("functions_count")
                .cloned()
                .unwrap_or(Value::Null),
        );
        parsed.insert(name, Value::Object(entry));
    }
    json!({ "engines": Value::Object(parsed) })
}

fn function_list_args(library_name: Option<Value>, with_code: bool) -> Vec<Value> {
    let mut args = vec![json!("FUNCTION"), json!("LIST")];
    if let Some(name) = library_name.filter(|name| !name.is_null() && name.as_str() != Some("")) {
        args.push(json!("LIBRARYNAME"));
        args.push(name);
    }
    if with_code {
        args.push(json!("WITHCODE"));
    }
    args
}

fn function_delete_args(library_name: Value) -> Vec<Value> {
    vec![json!("FUNCTION"), json!("DELETE"), library_name]
}

fn function_flush_args() -> Vec<Value> {
    vec![json!("FUNCTION"), json!("FLUSH")]
}

fn function_stats_args() -> Vec<Value> {
    vec![json!("FUNCTION"), json!("STATS")]
}

fn function_call_args(
    command: &str,
    name: Value,
    keys: Vec<Value>,
    args: Vec<Value>,
) -> Vec<Value> {
    let mut body = vec![json!(command), name, json!(keys.len())];
    body.extend(keys);
    body.extend(args);
    body
}

fn collect(values: impl IntoIterator<Item = impl Into<Value>>) -> Vec<Value> {
    values.into_iter().map(Into::into).collect()
}

// The source client stringifies every non-string argument before sending it.
fn exec_args(values: impl IntoIterator<Item = impl Into<Value>>) -> Vec<Value> {
    collect(values)
        .into_iter()
        .map(|value| match &value {
            Value::String(_) => value,
            other => Value::String(to_js_string(other)),
        })
        .collect()
}

impl Walsy {
    pub async fn ping(&self, message: Option<Value>) -> Result<Value, WalsyError> {
        self.run_value(self.build(ping_args(message))).await
    }

    /// Sets a library name or version in the connection info.
    pub async fn client_setinfo(
        &self,
        attribute: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        let args = client_setinfo_args(attribute, value);
        self.run_value(self.build(args)).await
    }

    /// Runs any command from a raw argument list.
    pub async fn exec_cmd(
        &self,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(exec_args(args))).await
    }

    pub async fn function_load(
        &self,
        code: impl Into<Value>,
        replace: bool,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(function_load_args(code.into(), replace)))
            .await
    }

    pub async fn function_list(
        &self,
        library_name: Option<Value>,
        with_code: bool,
    ) -> Result<Value, WalsyError> {
        self.run_value(
            self.build(function_list_args(library_name, with_code))
                .with_deserializer_fn(deserialize_function_list),
        )
        .await
    }

    pub async fn function_delete(
        &self,
        library_name: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(function_delete_args(library_name.into())))
            .await
    }

    pub async fn function_flush(&self) -> Result<Value, WalsyError> {
        self.run_value(self.build(function_flush_args())).await
    }

    pub async fn function_stats(&self) -> Result<Value, WalsyError> {
        self.run_value(
            self.build(function_stats_args())
                .with_deserializer_fn(deserialize_function_stats),
        )
        .await
    }

    pub async fn function_call(
        &self,
        name: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let body = function_call_args("FCALL", name.into(), collect(keys), collect(args));
        self.run_value(self.build(body)).await
    }

    pub async fn function_call_ro(
        &self,
        name: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let body = function_call_args("FCALL_RO", name.into(), collect(keys), collect(args));
        self.run_value(self.build(body)).await
    }
}

/// Namespace handle returned by [`Walsy::functions`].
pub struct FunctionsNamespace<'a>(&'a Walsy);

impl Walsy {
    pub fn functions(&self) -> FunctionsNamespace<'_> {
        FunctionsNamespace(self)
    }
}

impl<'a> FunctionsNamespace<'a> {
    pub async fn load(&self, code: impl Into<Value>, replace: bool) -> Result<Value, WalsyError> {
        self.0.function_load(code, replace).await
    }

    pub async fn list(
        &self,
        library_name: Option<Value>,
        with_code: bool,
    ) -> Result<Value, WalsyError> {
        self.0.function_list(library_name, with_code).await
    }

    pub async fn delete(&self, library_name: impl Into<Value>) -> Result<Value, WalsyError> {
        self.0.function_delete(library_name).await
    }

    pub async fn flush(&self) -> Result<Value, WalsyError> {
        self.0.function_flush().await
    }

    pub async fn stats(&self) -> Result<Value, WalsyError> {
        self.0.function_stats().await
    }

    pub async fn call(
        &self,
        name: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.0.function_call(name, keys, args).await
    }

    pub async fn call_ro(
        &self,
        name: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.0.function_call_ro(name, keys, args).await
    }
}

impl Pipeline {
    pub fn ping(&mut self, message: Option<Value>) -> &mut Self {
        let args = ping_args(message);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn client_setinfo(
        &mut self,
        attribute: impl Into<Value>,
        value: impl Into<Value>,
    ) -> &mut Self {
        let args = client_setinfo_args(attribute, value);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn exec_cmd(&mut self, args: impl IntoIterator<Item = impl Into<Value>>) -> &mut Self {
        let args = exec_args(args);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn function_load(&mut self, code: impl Into<Value>, replace: bool) -> &mut Self {
        let args = function_load_args(code.into(), replace);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn function_list(&mut self, library_name: Option<Value>, with_code: bool) -> &mut Self {
        let args = function_list_args(library_name, with_code);
        let options = self.command_options();
        self.push(Cmd::new(args, options).with_deserializer_fn(deserialize_function_list))
    }

    pub fn function_delete(&mut self, library_name: impl Into<Value>) -> &mut Self {
        let args = function_delete_args(library_name.into());
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn function_flush(&mut self) -> &mut Self {
        let args = function_flush_args();
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn function_stats(&mut self) -> &mut Self {
        let args = function_stats_args();
        let options = self.command_options();
        self.push(Cmd::new(args, options).with_deserializer_fn(deserialize_function_stats))
    }

    pub fn function_call(
        &mut self,
        name: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let body = function_call_args("FCALL", name.into(), collect(keys), collect(args));
        let options = self.command_options();
        self.push(Cmd::new(body, options))
    }

    pub fn function_call_ro(
        &mut self,
        name: impl Into<Value>,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let body = function_call_args("FCALL_RO", name.into(), collect(keys), collect(args));
        let options = self.command_options();
        self.push(Cmd::new(body, options))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exec_cmd_stringifies_non_string_arguments() {
        assert_eq!(
            json!(exec_args(vec![
                json!("MEMORY"),
                json!("USAGE"),
                json!(5),
                json!(true)
            ])),
            json!(["MEMORY", "USAGE", "5", "true"])
        );
    }

    #[test]
    fn setinfo_uppercases_the_attribute() {
        assert_eq!(
            json!(client_setinfo_args(json!("lib-name"), json!("walsy-cache"))),
            json!(["CLIENT", "SETINFO", "LIB-NAME", "walsy-cache"])
        );
    }

    #[test]
    fn ping_message_is_optional() {
        assert_eq!(json!(ping_args(None)), json!(["PING"]));
        assert_eq!(json!(ping_args(Some(json!("hi")))), json!(["PING", "hi"]));
    }

    #[test]
    fn function_call_always_sends_a_key_count() {
        assert_eq!(
            json!(function_call_args(
                "FCALL",
                json!("f"),
                Vec::new(),
                vec![json!("a")]
            )),
            json!(["FCALL", "f", 0, "a"])
        );
        assert_eq!(
            json!(function_call_args(
                "FCALL_RO",
                json!("f"),
                vec![json!("k")],
                Vec::new()
            )),
            json!(["FCALL_RO", "f", 1, "k"])
        );
    }

    #[test]
    fn function_list_options_are_optional() {
        assert_eq!(
            json!(function_list_args(None, false)),
            json!(["FUNCTION", "LIST"])
        );
        assert_eq!(
            json!(function_list_args(Some(json!("lib*")), true)),
            json!(["FUNCTION", "LIST", "LIBRARYNAME", "lib*", "WITHCODE"])
        );
    }

    #[test]
    fn function_load_replace_comes_before_code() {
        assert_eq!(
            json!(function_load_args(json!("#!lua name=lib"), true)),
            json!(["FUNCTION", "LOAD", "REPLACE", "#!lua name=lib"])
        );
    }
    #[test]
    fn function_list_reply_is_reshaped() {
        let reply = json!([[
            "library_name",
            "lib",
            "engine",
            "LUA",
            "functions",
            [["name", "f", "description", "d", "flags", ["no-writes"]]],
            "library_code",
            "source"
        ]]);
        assert_eq!(
            deserialize_function_list(reply),
            json!([{
                "libraryName": "lib",
                "engine": "LUA",
                "functions": [{ "name": "f", "description": "d", "flags": ["no-writes"] }],
                "libraryCode": "source"
            }])
        );
        assert_eq!(deserialize_function_list(json!({"a": 1})), json!([]));
    }

    #[test]
    fn function_stats_reply_is_reshaped() {
        let reply = json!([
            "engines",
            ["LUA", ["libraries_count", 2, "functions_count", 3]]
        ]);
        assert_eq!(
            deserialize_function_stats(reply),
            json!({"engines": {"LUA": {"librariesCount": 2, "functionsCount": 3}}})
        );
    }
}
