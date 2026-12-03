use serde_json::{json, Value};

use crate::command::{serialize, Cmd};
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::walsy::Walsy;

commands! {
    json_numincrby: "JSON.NUMINCRBY", key, path, value;
    json_nummultby: "JSON.NUMMULTBY", key, path, value;
    json_toggle: "JSON.TOGGLE", key, path;
}

/// Extra formatting applied by JSON.GET.
#[derive(Debug, Clone, Default)]
pub struct JsonGetOptions {
    pub indent: Option<String>,
    pub newline: Option<String>,
    pub space: Option<String>,
}

/// Write condition applied by JSON.SET.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonSetCondition {
    /// Only set a path that does not exist yet.
    Nx,
    /// Only set a path that already exists.
    Xx,
}

fn key_and_path(prefix: &str, key: Value, path: Option<Value>) -> Vec<Value> {
    let mut args = vec![json!(prefix), key];
    if let Some(path) = path {
        args.push(path);
    }
    args
}

fn json_arrappend_args(key: Value, path: Value, values: Vec<Value>) -> Vec<Value> {
    let mut args = vec![json!("JSON.ARRAPPEND"), key, path];
    args.extend(values.into_iter().map(serialize));
    args
}

fn json_arrindex_args(
    key: Value,
    path: Value,
    value: Value,
    start: Option<i64>,
    stop: Option<i64>,
) -> Vec<Value> {
    let mut args = vec![json!("JSON.ARRINDEX"), key, path, serialize(value)];
    if let Some(start) = start {
        args.push(json!(start));
    }
    if let Some(stop) = stop {
        args.push(json!(stop));
    }
    args
}

fn json_arrinsert_args(key: Value, path: Value, index: i64, values: Vec<Value>) -> Vec<Value> {
    let mut args = vec![json!("JSON.ARRINSERT"), key, path, json!(index)];
    args.extend(values.into_iter().map(serialize));
    args
}

fn json_arrlen_args(key: Value, path: Option<Value>) -> Vec<Value> {
    let path = path
        .filter(|path| !path.is_null())
        .unwrap_or_else(|| json!("$"));
    key_and_path("JSON.ARRLEN", key, Some(path))
}

fn json_arrpop_args(key: Value, path: Option<Value>, index: Option<i64>) -> Vec<Value> {
    let mut args = vec![json!("JSON.ARRPOP"), key];
    if path.is_some() || index.is_some() {
        args.push(path.unwrap_or_else(|| json!("$")));
    }
    if let Some(index) = index {
        args.push(json!(index));
    }
    args
}

fn json_arrtrim_args(
    key: Value,
    path: Option<Value>,
    start: Option<i64>,
    stop: Option<i64>,
) -> Vec<Value> {
    vec![
        json!("JSON.ARRTRIM"),
        key,
        path.unwrap_or_else(|| json!("$")),
        json!(start.unwrap_or(0)),
        json!(stop.unwrap_or(0)),
    ]
}

fn json_get_args(key: Value, options: JsonGetOptions, paths: Vec<Value>) -> Vec<Value> {
    let mut args = vec![json!("JSON.GET"), key];
    // The source only sends a tag when the value is truthy.
    for (tag, value) in [
        ("INDENT", options.indent),
        ("NEWLINE", options.newline),
        ("SPACE", options.space),
    ] {
        if let Some(value) = value.filter(|value| !value.is_empty()) {
            args.push(json!(tag));
            args.push(json!(value));
        }
    }
    args.extend(paths);
    args
}

fn json_set_args(
    key: Value,
    path: Value,
    value: Value,
    condition: Option<JsonSetCondition>,
) -> Vec<Value> {
    let mut args = vec![json!("JSON.SET"), key, path, serialize(value)];
    match condition {
        Some(JsonSetCondition::Nx) => args.push(json!("NX")),
        Some(JsonSetCondition::Xx) => args.push(json!("XX")),
        None => {}
    }
    args
}

fn json_mget_args(keys: Vec<Value>, path: Value) -> Vec<Value> {
    let mut args = vec![json!("JSON.MGET")];
    args.extend(keys);
    args.push(path);
    args
}

fn json_mset_args(items: Vec<(Value, Value, Value)>) -> Vec<Value> {
    let mut args = vec![json!("JSON.MSET")];
    for (key, path, value) in items {
        args.push(key);
        args.push(path);
        args.push(serialize(value));
    }
    args
}

fn json_value_args(prefix: &str, key: Value, path: Value, value: Value) -> Vec<Value> {
    vec![json!(prefix), key, path, serialize(value)]
}

impl Walsy {
    pub fn json(&self) -> JsonNamespace<'_> {
        JsonNamespace { client: self }
    }

    pub async fn json_arrappend(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let values: Vec<Value> = values.into_iter().map(Into::into).collect();
        let args = json_arrappend_args(key.into(), path.into(), values);
        self.run_value(self.build(args)).await
    }

    pub async fn json_arrindex(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> Result<Value, WalsyError> {
        let args = json_arrindex_args(key.into(), path.into(), value.into(), start, stop);
        self.run_value(self.build(args)).await
    }

    pub async fn json_arrinsert(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        index: i64,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let values: Vec<Value> = values.into_iter().map(Into::into).collect();
        let args = json_arrinsert_args(key.into(), path.into(), index, values);
        self.run_value(self.build(args)).await
    }

    pub async fn json_arrlen(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(json_arrlen_args(key.into(), path)))
            .await
    }

    pub async fn json_arrpop(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
        index: Option<i64>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(json_arrpop_args(key.into(), path, index)))
            .await
    }

    pub async fn json_arrtrim(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(json_arrtrim_args(key.into(), path, start, stop)))
            .await
    }

    pub async fn json_clear(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.CLEAR", key.into(), path)))
            .await
    }

    pub async fn json_del(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.DEL", key.into(), path)))
            .await
    }

    pub async fn json_forget(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.FORGET", key.into(), path)))
            .await
    }

    pub async fn json_get(
        &self,
        key: impl Into<Value>,
        options: JsonGetOptions,
        paths: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let paths: Vec<Value> = paths.into_iter().map(Into::into).collect();
        let args = json_get_args(key.into(), options, paths);
        self.run_value(self.build(args)).await
    }

    pub async fn json_merge(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        let args = json_value_args("JSON.MERGE", key.into(), path.into(), value.into());
        self.run_value(self.build(args)).await
    }

    pub async fn json_mget(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        path: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = json_mget_args(keys, path.into());
        self.run_value(self.build(args)).await
    }

    pub async fn json_mset(
        &self,
        items: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let items: Vec<(Value, Value, Value)> = items
            .into_iter()
            .map(|(key, path, value)| (key.into(), path.into(), value.into()))
            .collect();
        self.run_value(self.build(json_mset_args(items))).await
    }

    pub async fn json_objkeys(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.OBJKEYS", key.into(), path)))
            .await
    }

    pub async fn json_objlen(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.OBJLEN", key.into(), path)))
            .await
    }

    pub async fn json_resp(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.RESP", key.into(), path)))
            .await
    }

    pub async fn json_set(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
        condition: Option<JsonSetCondition>,
    ) -> Result<Value, WalsyError> {
        let args = json_set_args(key.into(), path.into(), value.into(), condition);
        self.run_value(self.build(args)).await
    }

    pub async fn json_strappend(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        let args = json_value_args("JSON.STRAPPEND", key.into(), path.into(), value.into());
        self.run_value(self.build(args)).await
    }

    pub async fn json_strlen(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.STRLEN", key.into(), path)))
            .await
    }

    pub async fn json_type(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(key_and_path("JSON.TYPE", key.into(), path)))
            .await
    }
}

impl Pipeline {
    pub fn json_arrappend(
        &mut self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let values: Vec<Value> = values.into_iter().map(Into::into).collect();
        let args = json_arrappend_args(key.into(), path.into(), values);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_arrindex(
        &mut self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> &mut Self {
        let args = json_arrindex_args(key.into(), path.into(), value.into(), start, stop);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_arrinsert(
        &mut self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        index: i64,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let values: Vec<Value> = values.into_iter().map(Into::into).collect();
        let args = json_arrinsert_args(key.into(), path.into(), index, values);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_arrlen(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = json_arrlen_args(key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_arrpop(
        &mut self,
        key: impl Into<Value>,
        path: Option<Value>,
        index: Option<i64>,
    ) -> &mut Self {
        let args = json_arrpop_args(key.into(), path, index);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_arrtrim(
        &mut self,
        key: impl Into<Value>,
        path: Option<Value>,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> &mut Self {
        let args = json_arrtrim_args(key.into(), path, start, stop);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_clear(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.CLEAR", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_del(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.DEL", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_forget(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.FORGET", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_get(
        &mut self,
        key: impl Into<Value>,
        options: JsonGetOptions,
        paths: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let paths: Vec<Value> = paths.into_iter().map(Into::into).collect();
        let args = json_get_args(key.into(), options, paths);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_merge(
        &mut self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> &mut Self {
        let args = json_value_args("JSON.MERGE", key.into(), path.into(), value.into());
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_mget(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        path: impl Into<Value>,
    ) -> &mut Self {
        let keys: Vec<Value> = keys.into_iter().map(Into::into).collect();
        let args = json_mget_args(keys, path.into());
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_mset(
        &mut self,
        items: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>, impl Into<Value>)>,
    ) -> &mut Self {
        let items: Vec<(Value, Value, Value)> = items
            .into_iter()
            .map(|(key, path, value)| (key.into(), path.into(), value.into()))
            .collect();
        let args = json_mset_args(items);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_objkeys(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.OBJKEYS", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_objlen(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.OBJLEN", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_resp(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.RESP", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_set(
        &mut self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
        condition: Option<JsonSetCondition>,
    ) -> &mut Self {
        let args = json_set_args(key.into(), path.into(), value.into(), condition);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_strappend(
        &mut self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> &mut Self {
        let args = json_value_args("JSON.STRAPPEND", key.into(), path.into(), value.into());
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_strlen(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.STRLEN", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }

    pub fn json_type(&mut self, key: impl Into<Value>, path: Option<Value>) -> &mut Self {
        let args = key_and_path("JSON.TYPE", key.into(), path);
        let options = self.command_options();
        self.push(Cmd::new(args, options))
    }
}

/// Access to the JSON commands.
pub struct JsonNamespace<'a> {
    client: &'a Walsy,
}

impl JsonNamespace<'_> {
    pub async fn arrappend(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.client.json_arrappend(key, path, values).await
    }

    pub async fn arrindex(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> Result<Value, WalsyError> {
        self.client
            .json_arrindex(key, path, value, start, stop)
            .await
    }

    pub async fn arrinsert(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        index: i64,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.client.json_arrinsert(key, path, index, values).await
    }

    pub async fn arrlen(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_arrlen(key, path).await
    }

    pub async fn arrpop(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
        index: Option<i64>,
    ) -> Result<Value, WalsyError> {
        self.client.json_arrpop(key, path, index).await
    }

    pub async fn arrtrim(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
        start: Option<i64>,
        stop: Option<i64>,
    ) -> Result<Value, WalsyError> {
        self.client.json_arrtrim(key, path, start, stop).await
    }

    pub async fn clear(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_clear(key, path).await
    }

    pub async fn del(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_del(key, path).await
    }

    pub async fn forget(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_forget(key, path).await
    }

    pub async fn get(
        &self,
        key: impl Into<Value>,
        options: JsonGetOptions,
        paths: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        self.client.json_get(key, options, paths).await
    }

    pub async fn merge(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_merge(key, path, value).await
    }

    pub async fn mget(
        &self,
        keys: impl IntoIterator<Item = impl Into<Value>>,
        path: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_mget(keys, path).await
    }

    pub async fn mset(
        &self,
        items: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        self.client.json_mset(items).await
    }

    pub async fn numincrby(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_numincrby(key, path, value).await
    }

    pub async fn nummultby(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_nummultby(key, path, value).await
    }

    pub async fn objkeys(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_objkeys(key, path).await
    }

    pub async fn objlen(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_objlen(key, path).await
    }

    pub async fn resp(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_resp(key, path).await
    }

    pub async fn set(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
        condition: Option<JsonSetCondition>,
    ) -> Result<Value, WalsyError> {
        self.client.json_set(key, path, value, condition).await
    }

    pub async fn strappend(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
        value: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_strappend(key, path, value).await
    }

    pub async fn strlen(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_strlen(key, path).await
    }

    pub async fn toggle(
        &self,
        key: impl Into<Value>,
        path: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_toggle(key, path).await
    }

    pub async fn type_(
        &self,
        key: impl Into<Value>,
        path: Option<Value>,
    ) -> Result<Value, WalsyError> {
        self.client.json_type(key, path).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_with_two_paths() {
        assert_eq!(
            json!(json_get_args(
                json!("k"),
                JsonGetOptions::default(),
                vec![json!("$.a"), json!("$.b")]
            )),
            json!(["JSON.GET", "k", "$.a", "$.b"])
        );
    }

    #[test]
    fn get_with_formatting_options() {
        let options = JsonGetOptions {
            indent: Some("  ".to_owned()),
            newline: Some("\n".to_owned()),
            space: Some(" ".to_owned()),
        };
        assert_eq!(
            json!(json_get_args(json!("k"), options, vec![json!("$.a")])),
            json!(["JSON.GET", "k", "INDENT", "  ", "NEWLINE", "\n", "SPACE", " ", "$.a"])
        );
    }

    #[test]
    fn set_with_nx() {
        assert_eq!(
            json!(json_set_args(
                json!("k"),
                json!("$"),
                json!({"a": 1}),
                Some(JsonSetCondition::Nx)
            )),
            json!(["JSON.SET", "k", "$", "{\"a\":1}", "NX"])
        );
    }

    #[test]
    fn set_without_condition() {
        assert_eq!(
            json!(json_set_args(json!("k"), json!("$"), json!("v"), None)),
            json!(["JSON.SET", "k", "$", "v"])
        );
    }

    #[test]
    fn arrlen_defaults_to_root() {
        assert_eq!(
            json!(json_arrlen_args(json!("k"), None)),
            json!(["JSON.ARRLEN", "k", "$"])
        );
    }

    #[test]
    fn arrtrim_defaults_path_and_range() {
        assert_eq!(
            json!(json_arrtrim_args(
                json!("k"),
                Some(json!("$.a")),
                None,
                Some(4)
            )),
            json!(["JSON.ARRTRIM", "k", "$.a", 0, 4])
        );
    }

    #[test]
    fn arrappend_flattens_values() {
        assert_eq!(
            json!(json_arrappend_args(
                json!("k"),
                json!("$.a"),
                vec![json!(1), json!(2)]
            )),
            json!(["JSON.ARRAPPEND", "k", "$.a", 1, 2])
        );
    }

    #[test]
    fn mget_flattens_keys_before_path() {
        assert_eq!(
            json!(json_mget_args(vec![json!("a"), json!("b")], json!("$.x"))),
            json!(["JSON.MGET", "a", "b", "$.x"])
        );
    }

    #[test]
    fn mset_flattens_triples() {
        assert_eq!(
            json!(json_mset_args(vec![
                (json!("a"), json!("$.x"), json!(1)),
                (json!("b"), json!("$.y"), json!({"z": 2})),
            ])),
            json!(["JSON.MSET", "a", "$.x", 1, "b", "$.y", "{\"z\":2}"])
        );
    }
}
