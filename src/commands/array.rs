use serde_json::{json, Map, Value};

use crate::command::Cmd;
use crate::error::WalsyError;
use crate::pipeline::Pipeline;
use crate::util::{parse_response, to_js_number, to_js_string};
use crate::walsy::Walsy;

/// Options for [`Walsy::arinfo`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ArInfoOptions {
    pub full: bool,
}

/// Predicate used by [`Walsy::argrep`].
#[derive(Debug, Clone)]
pub enum ArGrepPredicate {
    Exact(Value),
    Match(Value),
    Glob(Value),
    Re(Value),
}

/// Options for [`Walsy::argrep`].
#[derive(Debug, Clone, Default)]
pub struct ArGrepOptions {
    pub predicates: Vec<ArGrepPredicate>,
    pub combine: Option<ArGrepCombine>,
    pub no_case: bool,
    pub with_values: bool,
    pub limit: Option<i64>,
}

/// How [`Walsy::argrep`] combines its predicates.
#[derive(Debug, Clone, Copy)]
pub enum ArGrepCombine {
    And,
    Or,
}

/// Operation used by [`Walsy::arop`].
#[derive(Debug, Clone)]
pub enum ArOpOperation {
    Sum,
    Min,
    Max,
    And,
    Or,
    Xor,
    Used,
    Match(Value),
}

fn ar_info_transform(result: Value) -> Value {
    let entries: Vec<(Value, Value)> = match result {
        Value::Array(items) => items
            .chunks(2)
            .filter_map(|pair| Some((pair.first()?.clone(), pair.get(1)?.clone())))
            .collect(),
        Value::Object(object) => object
            .into_iter()
            .map(|(key, value)| (Value::String(key), value))
            .collect(),
        other => return other,
    };
    let mut object = Map::new();
    for (field, value) in entries {
        let field = to_js_string(&field);
        // Only uppercase a hyphen followed by a lowercase letter.
        let mut name = String::with_capacity(field.len());
        let mut chars = field.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '-' {
                match chars.peek() {
                    Some(next) if next.is_ascii_lowercase() => {
                        name.push(chars.next().unwrap().to_ascii_uppercase());
                    }
                    _ => name.push('-'),
                }
            } else {
                name.push(ch);
            }
        }
        if name == "len" || name == "nextInsertIndex" {
            object.insert(name, json!(to_js_string(&value)));
            continue;
        }
        let numeric = to_js_number(&value);
        object.insert(name, if numeric.is_null() { value } else { numeric });
    }
    Value::Object(object)
}

fn ar_scan_transform(result: Value) -> Value {
    let Value::Array(items) = parse_response(result) else {
        return Value::Null;
    };
    let mut pairs = Vec::new();
    for item in items {
        if let Value::Array(pair) = item {
            let index = pair.first().map(to_js_string).unwrap_or_default();
            pairs.push(json!([index, pair.get(1).cloned().unwrap_or(Value::Null)]));
        }
    }
    Value::Array(pairs)
}

fn ar_grep_transform(result: Value) -> Value {
    let Value::Array(items) = parse_response(result) else {
        return Value::Null;
    };
    let mut values = Vec::new();
    for item in items {
        if let Value::Array(pair) = item {
            let index = pair.first().map(to_js_string).unwrap_or_default();
            values.push(json!([index, pair.get(1).cloned().unwrap_or(Value::Null)]));
        } else {
            values.push(json!(to_js_string(&item)));
        }
    }
    Value::Array(values)
}

fn ar_next_transform(result: Value) -> Value {
    if result.is_null() {
        Value::Null
    } else {
        json!(to_js_string(&result))
    }
}

fn ar_op_transform(result: Value) -> Value {
    if result.is_null() {
        Value::Null
    } else {
        to_js_number(&result)
    }
}

fn plus_args(command: &str, key: Value, values: &[Value]) -> Vec<Value> {
    let mut args = vec![json!(command), key];
    args.extend(values.iter().cloned());
    args
}

fn ar_info_args(key: Value, options: ArInfoOptions) -> Vec<Value> {
    let mut args = vec![json!("ARINFO"), key];
    if options.full {
        args.push(json!("FULL"));
    }
    args
}

fn ar_last_items_args(key: Value, count: i64, rev: bool) -> Vec<Value> {
    let mut args = vec![json!("ARLASTITEMS"), key, json!(count)];
    if rev {
        args.push(json!("REV"));
    }
    args
}

fn ar_op_args(key: Value, start: Value, end: Value, operation: ArOpOperation) -> Vec<Value> {
    let mut args = vec![json!("AROP"), key, start, end];
    match operation {
        ArOpOperation::Sum => args.push(json!("SUM")),
        ArOpOperation::Min => args.push(json!("MIN")),
        ArOpOperation::Max => args.push(json!("MAX")),
        ArOpOperation::And => args.push(json!("AND")),
        ArOpOperation::Or => args.push(json!("OR")),
        ArOpOperation::Xor => args.push(json!("XOR")),
        ArOpOperation::Used => args.push(json!("USED")),
        ArOpOperation::Match(value) => {
            args.push(json!("MATCH"));
            args.push(value);
        }
    }
    args
}

fn ar_scan_args(key: Value, start: Value, end: Value, limit: Option<i64>) -> Vec<Value> {
    let mut args = vec![json!("ARSCAN"), key, start, end];
    if let Some(limit) = limit {
        args.push(json!("LIMIT"));
        args.push(json!(limit));
    }
    args
}

fn ar_grep_args(key: Value, start: Value, end: Value, options: ArGrepOptions) -> Vec<Value> {
    let mut args = vec![json!("ARGREP"), key, start, end];
    for predicate in options.predicates {
        match predicate {
            ArGrepPredicate::Exact(value) => {
                args.push(json!("EXACT"));
                args.push(value);
            }
            ArGrepPredicate::Match(value) => {
                args.push(json!("MATCH"));
                args.push(value);
            }
            ArGrepPredicate::Glob(value) => {
                args.push(json!("GLOB"));
                args.push(value);
            }
            ArGrepPredicate::Re(value) => {
                args.push(json!("RE"));
                args.push(value);
            }
        }
    }
    if let Some(combine) = options.combine {
        args.push(json!(match combine {
            ArGrepCombine::And => "AND",
            ArGrepCombine::Or => "OR",
        }));
    }
    if options.no_case {
        args.push(json!("NOCASE"));
    }
    if options.with_values {
        args.push(json!("WITHVALUES"));
    }
    if let Some(limit) = options.limit {
        args.push(json!("LIMIT"));
        args.push(json!(limit));
    }
    args
}

impl Walsy {
    pub fn array(&self) -> ArrayNamespace<'_> {
        ArrayNamespace { client: self }
    }

    pub async fn arcount(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        self.run_value(self.build(vec![json!("ARCOUNT"), key.into()]))
            .await
    }

    pub async fn ardel(
        &self,
        key: impl Into<Value>,
        indexes: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let indexes: Vec<Value> = indexes.into_iter().map(Into::into).collect();
        self.run_value(self.build(plus_args("ARDEL", key.into(), &indexes)))
            .await
    }

    pub async fn ardelrange(
        &self,
        key: impl Into<Value>,
        ranges: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("ARDELRANGE"), key.into()];
        for (start, end) in ranges {
            args.push(start.into());
            args.push(end.into());
        }
        self.run_value(self.build(args)).await
    }

    pub async fn arget(
        &self,
        key: impl Into<Value>,
        index: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(vec![json!("ARGET"), key.into(), index.into()]))
            .await
    }

    pub async fn argetrange(
        &self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        let args = vec![json!("ARGETRANGE"), key.into(), start.into(), end.into()];
        self.run_value(self.build(args)).await
    }

    pub async fn argrep(
        &self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        options: ArGrepOptions,
    ) -> Result<Value, WalsyError> {
        let args = ar_grep_args(key.into(), start.into(), end.into(), options);
        self.run_value(self.build(args).with_deserializer(ar_grep_transform))
            .await
    }

    pub async fn arinfo(
        &self,
        key: impl Into<Value>,
        options: ArInfoOptions,
    ) -> Result<Value, WalsyError> {
        let args = ar_info_args(key.into(), options);
        self.run_value(self.build(args).with_deserializer(ar_info_transform))
            .await
    }

    pub async fn arinsert(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let values: Vec<Value> = values.into_iter().map(Into::into).collect();
        let args = plus_args("ARINSERT", key.into(), &values);
        self.run_value(
            self.build(args)
                .with_deserializer(|value| json!(to_js_string(&value))),
        )
        .await
    }

    pub async fn arlastitems(
        &self,
        key: impl Into<Value>,
        count: i64,
        rev: bool,
    ) -> Result<Value, WalsyError> {
        let args = ar_last_items_args(key.into(), count, rev);
        self.run_value(self.build(args)).await
    }

    pub async fn arlen(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        self.run_value(
            self.build(vec![json!("ARLEN"), key.into()])
                .with_deserializer(|value| json!(to_js_string(&value))),
        )
        .await
    }

    pub async fn armget(
        &self,
        key: impl Into<Value>,
        indexes: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let indexes: Vec<Value> = indexes.into_iter().map(Into::into).collect();
        self.run_value(self.build(plus_args("ARMGET", key.into(), &indexes)))
            .await
    }

    pub async fn armset(
        &self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("ARMSET"), key.into()];
        for (index, value) in values {
            args.push(index.into());
            args.push(value.into());
        }
        self.run_value(self.build(args)).await
    }

    pub async fn arnext(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        self.run_value(
            self.build(vec![json!("ARNEXT"), key.into()])
                .with_deserializer(ar_next_transform),
        )
        .await
    }

    pub async fn arop(
        &self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        operation: ArOpOperation,
    ) -> Result<Value, WalsyError> {
        let args = ar_op_args(key.into(), start.into(), end.into(), operation);
        self.run_value(self.build(args).with_deserializer(ar_op_transform))
            .await
    }

    pub async fn arring(
        &self,
        key: impl Into<Value>,
        size: i64,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("ARRING"), key.into(), json!(size)];
        args.extend(values.into_iter().map(Into::into));
        self.run_value(
            self.build(args)
                .with_deserializer(|value| json!(to_js_string(&value))),
        )
        .await
    }

    pub async fn arscan(
        &self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        limit: Option<i64>,
    ) -> Result<Value, WalsyError> {
        let args = ar_scan_args(key.into(), start.into(), end.into(), limit);
        self.run_value(self.build(args).with_deserializer(ar_scan_transform))
            .await
    }

    pub async fn arseek(
        &self,
        key: impl Into<Value>,
        index: impl Into<Value>,
    ) -> Result<Value, WalsyError> {
        self.run_value(self.build(vec![json!("ARSEEK"), key.into(), index.into()]))
            .await
    }

    pub async fn arset(
        &self,
        key: impl Into<Value>,
        index: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut args = vec![json!("ARSET"), key.into(), index.into()];
        args.extend(values.into_iter().map(Into::into));
        self.run_value(self.build(args)).await
    }
}

impl Pipeline {
    pub fn arcount(&mut self, key: impl Into<Value>) -> &mut Self {
        let options = self.command_options();
        self.push(Cmd::new(vec![json!("ARCOUNT"), key.into()], options))
    }

    pub fn ardel(
        &mut self,
        key: impl Into<Value>,
        indexes: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let indexes: Vec<Value> = indexes.into_iter().map(Into::into).collect();
        let options = self.command_options();
        self.push(Cmd::new(plus_args("ARDEL", key.into(), &indexes), options))
    }

    pub fn ardelrange(
        &mut self,
        key: impl Into<Value>,
        ranges: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> &mut Self {
        let mut command = vec![json!("ARDELRANGE"), key.into()];
        for (start, end) in ranges {
            command.push(start.into());
            command.push(end.into());
        }
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn arget(&mut self, key: impl Into<Value>, index: impl Into<Value>) -> &mut Self {
        let options = self.command_options();
        self.push(Cmd::new(
            vec![json!("ARGET"), key.into(), index.into()],
            options,
        ))
    }

    pub fn argetrange(
        &mut self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
    ) -> &mut Self {
        let command = vec![json!("ARGETRANGE"), key.into(), start.into(), end.into()];
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn argrep(
        &mut self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        options: ArGrepOptions,
    ) -> &mut Self {
        let command = ar_grep_args(key.into(), start.into(), end.into(), options);
        let exec_options = self.command_options();
        self.push(Cmd::new(command, exec_options).with_deserializer(ar_grep_transform))
    }

    pub fn arinfo(&mut self, key: impl Into<Value>, options: ArInfoOptions) -> &mut Self {
        let command = ar_info_args(key.into(), options);
        let exec_options = self.command_options();
        self.push(Cmd::new(command, exec_options).with_deserializer(ar_info_transform))
    }

    pub fn arinsert(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let values: Vec<Value> = values.into_iter().map(Into::into).collect();
        let exec_options = self.command_options();
        self.push(
            Cmd::new(plus_args("ARINSERT", key.into(), &values), exec_options)
                .with_deserializer(|value| json!(to_js_string(&value))),
        )
    }

    pub fn arlastitems(&mut self, key: impl Into<Value>, count: i64, rev: bool) -> &mut Self {
        let command = ar_last_items_args(key.into(), count, rev);
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn arlen(&mut self, key: impl Into<Value>) -> &mut Self {
        let options = self.command_options();
        self.push(
            Cmd::new(vec![json!("ARLEN"), key.into()], options)
                .with_deserializer(|value| json!(to_js_string(&value))),
        )
    }

    pub fn armget(
        &mut self,
        key: impl Into<Value>,
        indexes: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let indexes: Vec<Value> = indexes.into_iter().map(Into::into).collect();
        let options = self.command_options();
        self.push(Cmd::new(plus_args("ARMGET", key.into(), &indexes), options))
    }

    pub fn armset(
        &mut self,
        key: impl Into<Value>,
        values: impl IntoIterator<Item = (impl Into<Value>, impl Into<Value>)>,
    ) -> &mut Self {
        let mut command = vec![json!("ARMSET"), key.into()];
        for (index, value) in values {
            command.push(index.into());
            command.push(value.into());
        }
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }

    pub fn arnext(&mut self, key: impl Into<Value>) -> &mut Self {
        let options = self.command_options();
        self.push(
            Cmd::new(vec![json!("ARNEXT"), key.into()], options)
                .with_deserializer(ar_next_transform),
        )
    }

    pub fn arop(
        &mut self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        operation: ArOpOperation,
    ) -> &mut Self {
        let command = ar_op_args(key.into(), start.into(), end.into(), operation);
        let options = self.command_options();
        self.push(Cmd::new(command, options).with_deserializer(ar_op_transform))
    }

    pub fn arring(
        &mut self,
        key: impl Into<Value>,
        size: i64,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut command = vec![json!("ARRING"), key.into(), json!(size)];
        command.extend(values.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(command, options).with_deserializer(|value| json!(to_js_string(&value))))
    }

    pub fn arscan(
        &mut self,
        key: impl Into<Value>,
        start: impl Into<Value>,
        end: impl Into<Value>,
        limit: Option<i64>,
    ) -> &mut Self {
        let command = ar_scan_args(key.into(), start.into(), end.into(), limit);
        let options = self.command_options();
        self.push(Cmd::new(command, options).with_deserializer(ar_scan_transform))
    }

    pub fn arseek(&mut self, key: impl Into<Value>, index: impl Into<Value>) -> &mut Self {
        let options = self.command_options();
        self.push(Cmd::new(
            vec![json!("ARSEEK"), key.into(), index.into()],
            options,
        ))
    }

    pub fn arset(
        &mut self,
        key: impl Into<Value>,
        index: impl Into<Value>,
        values: impl IntoIterator<Item = impl Into<Value>>,
    ) -> &mut Self {
        let mut command = vec![json!("ARSET"), key.into(), index.into()];
        command.extend(values.into_iter().map(Into::into));
        let options = self.command_options();
        self.push(Cmd::new(command, options))
    }
}

/// Access to the array commands.
pub struct ArrayNamespace<'a> {
    client: &'a Walsy,
}

impl ArrayNamespace<'_> {
    pub async fn count(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        self.client.arcount(key).await
    }

    pub async fn get(
        &self,
        key: impl Into<Value>,
        args: impl IntoIterator<Item = impl Into<Value>>,
    ) -> Result<Value, WalsyError> {
        let mut command = vec![Value::String("ARGET".into()), key.into()];
        command.extend(args.into_iter().map(Into::into));
        self.client.run_value(self.client.build(command)).await
    }

    pub async fn len(&self, key: impl Into<Value>) -> Result<Value, WalsyError> {
        self.client.arlen(key).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn argrep_keeps_predicates_before_combine_and_flags() {
        let options = ArGrepOptions {
            predicates: vec![
                ArGrepPredicate::Exact(json!("a")),
                ArGrepPredicate::Re(json!("b.*")),
            ],
            combine: Some(ArGrepCombine::Or),
            no_case: true,
            with_values: true,
            limit: Some(5),
        };
        assert_eq!(
            json!(ar_grep_args(json!("k"), json!(0), json!(-1), options)),
            json!([
                "ARGREP",
                "k",
                0,
                -1,
                "EXACT",
                "a",
                "RE",
                "b.*",
                "OR",
                "NOCASE",
                "WITHVALUES",
                "LIMIT",
                5
            ])
        );
        assert_eq!(
            json!(ar_grep_args(
                json!("k"),
                json!(0),
                json!(-1),
                ArGrepOptions {
                    predicates: vec![ArGrepPredicate::Glob(json!("x*"))],
                    combine: None,
                    no_case: false,
                    with_values: false,
                    limit: None,
                }
            )),
            json!(["ARGREP", "k", 0, -1, "GLOB", "x*"])
        );
    }

    #[test]
    fn arscan_and_arlastitems_only_send_their_optional_tail() {
        assert_eq!(
            json!(ar_scan_args(json!("k"), json!(0), json!(-1), Some(3))),
            json!(["ARSCAN", "k", 0, -1, "LIMIT", 3])
        );
        assert_eq!(
            json!(ar_scan_args(json!("k"), json!(0), json!(-1), None)),
            json!(["ARSCAN", "k", 0, -1])
        );
        assert_eq!(
            json!(ar_last_items_args(json!("k"), 3, true)),
            json!(["ARLASTITEMS", "k", 3, "REV"])
        );
        assert_eq!(
            json!(ar_last_items_args(json!("k"), 3, false)),
            json!(["ARLASTITEMS", "k", 3])
        );
    }

    #[test]
    fn arop_match_carries_its_argument() {
        assert_eq!(
            json!(ar_op_args(
                json!("k"),
                json!(0),
                json!(2),
                ArOpOperation::Match(json!("x"))
            )),
            json!(["AROP", "k", 0, 2, "MATCH", "x"])
        );
        assert_eq!(
            json!(ar_op_args(
                json!("k"),
                json!(0),
                json!(-1),
                ArOpOperation::Used
            )),
            json!(["AROP", "k", 0, -1, "USED"])
        );
    }
}
