use std::collections::HashSet;

use serde_json::{json, Map, Value};

use crate::error::WalsyError;
use crate::util::{js_truthy, to_js_number, to_js_string};
use crate::walsy::Walsy;

/// Field types accepted by a search index schema.
pub const FIELD_TYPES: [&str; 9] = [
    "TEXT", "U64", "I64", "F64", "BOOL", "DATE", "KEYWORD", "FACET", "HYBRID",
];

/// Entry point for the search commands.
pub struct SearchNamespace<'a> {
    client: &'a Walsy,
}

/// A handle to one search index.
pub struct SearchIndex<'a> {
    client: &'a Walsy,
    name: String,
}

/// Options for a search query.
#[derive(Debug, Clone, Default)]
pub struct QueryOptions {
    pub filter: Option<Value>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
    /// Selected fields. An empty list asks for keys only.
    pub select: Option<Vec<String>>,
    pub order_by: Option<Vec<(String, String)>>,
    pub highlight: Option<HighlightOptions>,
    pub score_func: Option<ScoreFunc>,
}

/// Fields to highlight in a query result.
#[derive(Debug, Clone, Default)]
pub struct HighlightOptions {
    pub fields: Vec<String>,
    pub pre_tag: Option<String>,
    pub post_tag: Option<String>,
}

/// How the score of a document is computed.
#[derive(Debug, Clone)]
pub enum ScoreFunc {
    /// Scores by the raw value of one field.
    FieldValue(String),
    /// Scores by one field with modifiers.
    Field(ScoreFuncField),
    /// Combines the scores of several fields.
    Fields {
        combine_mode: Option<String>,
        score_mode: Option<String>,
        fields: Vec<ScoreFuncField>,
    },
}

/// One field taking part in a score function.
#[derive(Debug, Clone, Default)]
pub struct ScoreFuncField {
    pub field: String,
    pub modifier: Option<String>,
    pub factor: Option<f64>,
    pub missing: Option<f64>,
    pub score_mode: Option<String>,
}

/// Options for an aggregation.
#[derive(Debug, Clone, Default)]
pub struct AggregateOptions {
    pub filter: Option<Value>,
    pub aggregations: Value,
}

/// Parameters for creating a search index.
#[derive(Debug, Clone)]
pub struct CreateIndexParams {
    pub name: String,
    /// `string`, `json`, `hash` or `stream`.
    pub data_type: String,
    pub prefix: Option<Vec<String>>,
    pub stream: Option<String>,
    /// Schema as an object mapping a path to a field type or a detailed field.
    pub schema: Value,
    pub language: Option<String>,
    pub skip_initial_scan: bool,
    pub exists_ok: bool,
}

impl CreateIndexParams {
    pub fn new(name: impl Into<String>, data_type: impl Into<String>, schema: Value) -> Self {
        Self {
            name: name.into(),
            data_type: data_type.into(),
            prefix: None,
            stream: None,
            schema,
            language: None,
            skip_initial_scan: false,
            exists_ok: false,
        }
    }
}

impl Walsy {
    pub fn search(&self) -> SearchNamespace<'_> {
        SearchNamespace { client: self }
    }
}

impl<'a> SearchNamespace<'a> {
    /// Creates an index and returns a handle to it.
    pub async fn create_index(
        &self,
        params: &CreateIndexParams,
    ) -> Result<SearchIndex<'a>, WalsyError> {
        let command = build_create_index_command(params);
        self.client.run_value(self.client.build(command)).await?;
        Ok(SearchIndex {
            client: self.client,
            name: params.name.clone(),
        })
    }

    /// Returns a handle to an existing index without sending a command.
    pub fn index(&self, name: impl Into<String>) -> SearchIndex<'a> {
        SearchIndex {
            client: self.client,
            name: name.into(),
        }
    }

    pub async fn list(&self) -> Result<Value, WalsyError> {
        let command = vec![json!("SEARCH.LIST")];
        self.client.run_value(self.client.build(command)).await
    }

    /// Lists the aliases as an object mapping alias to index name.
    pub async fn list_aliases(&self) -> Result<Value, WalsyError> {
        let command = vec![json!("SEARCH.LISTALIASES")];
        let result = self.client.run_value(self.client.build(command)).await?;
        Ok(deserialize_aliases(result))
    }

    pub async fn add_alias(
        &self,
        alias: impl Into<String>,
        index: impl Into<String>,
    ) -> Result<Value, WalsyError> {
        let command = vec![
            json!("SEARCH.ALIASADD"),
            json!(alias.into()),
            json!(index.into()),
        ];
        self.client.run_value(self.client.build(command)).await
    }

    pub async fn del_alias(&self, alias: impl Into<String>) -> Result<Value, WalsyError> {
        let command = vec![json!("SEARCH.ALIASDEL"), json!(alias.into())];
        self.client.run_value(self.client.build(command)).await
    }
}

impl SearchIndex<'_> {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn describe(&self) -> Result<Value, WalsyError> {
        let command = vec![json!("SEARCH.DESCRIBE"), json!(self.name)];
        let result = self.client.run_value(self.client.build(command)).await?;
        if !js_truthy(&result) {
            return Ok(Value::Null);
        }
        Ok(deserialize_describe_response(result))
    }

    pub async fn query(&self, options: Option<&QueryOptions>) -> Result<Value, WalsyError> {
        let command = build_query_command("SEARCH.QUERY", &self.name, options);
        let result = self.client.run_value(self.client.build(command)).await?;
        if !js_truthy(&result) {
            return Ok(result);
        }
        Ok(deserialize_query_response(result))
    }

    /// Counts the documents matching the filter.
    pub async fn count(&self, filter: Option<&Value>) -> Result<Value, WalsyError> {
        let command = build_query_command(
            "SEARCH.COUNT",
            &self.name,
            Some(&QueryOptions {
                filter: filter.cloned(),
                ..QueryOptions::default()
            }),
        );
        let result = self.client.run_value(self.client.build(command)).await?;
        Ok(json!({ "count": parse_count_response(result) }))
    }

    pub async fn aggregate(&self, options: &AggregateOptions) -> Result<Value, WalsyError> {
        let command = build_aggregate_command(&self.name, options);
        let result = self.client.run_value(self.client.build(command)).await?;
        Ok(deserialize_aggregate_response(result))
    }

    pub async fn drop(&self) -> Result<Value, WalsyError> {
        let command = vec![json!("SEARCH.DROP"), json!(self.name)];
        self.client.run_value(self.client.build(command)).await
    }

    pub async fn add_alias(&self, alias: impl Into<String>) -> Result<Value, WalsyError> {
        let command = vec![
            json!("SEARCH.ALIASADD"),
            json!(alias.into()),
            json!(self.name),
        ];
        self.client.run_value(self.client.build(command)).await
    }

    pub async fn wait_indexing(&self) -> Result<Value, WalsyError> {
        let command = vec![json!("SEARCH.WAITINDEXING"), json!(self.name)];
        self.client.run_value(self.client.build(command)).await
    }
}

/// Builds `SEARCH.QUERY` or `SEARCH.COUNT`.
pub fn build_query_command(wire: &str, name: &str, options: Option<&QueryOptions>) -> Vec<Value> {
    // `options?.filter ?? {}`: an explicit null filter is not sent as `null`.
    let filter = options
        .and_then(|options| options.filter.clone())
        .filter(|filter| !filter.is_null())
        .unwrap_or(Value::Object(Map::new()));
    let mut command = vec![
        json!(wire),
        json!(name),
        json!(serde_json::to_string(&filter).unwrap_or_default()),
    ];
    let Some(options) = options else {
        return command;
    };

    if let Some(limit) = options.limit {
        command.push(json!("LIMIT"));
        command.push(json!(limit.to_string()));
    }
    if let Some(offset) = options.offset {
        command.push(json!("OFFSET"));
        command.push(json!(offset.to_string()));
    }
    if let Some(select) = &options.select {
        if select.is_empty() {
            command.push(json!("NOCONTENT"));
        }
    }
    if let Some(order_by) = options.order_by.as_ref().filter(|ob| !ob.is_empty()) {
        command.push(json!("ORDERBY"));
        for (field, direction) in order_by {
            command.push(json!(field));
            command.push(json!(direction));
        }
    } else if let Some(score_func) = &options.score_func {
        command.push(json!("SCOREFUNC"));
        build_score_func(score_func, &mut command);
    }
    if let Some(highlight) = &options.highlight {
        command.push(json!("HIGHLIGHT"));
        command.push(json!("FIELDS"));
        command.push(json!(highlight.fields.len().to_string()));
        command.extend(highlight.fields.iter().map(|field| json!(field)));
        if let (Some(pre), Some(post)) = (&highlight.pre_tag, &highlight.post_tag) {
            // Empty tags are falsy and suppress TAGS.
            if !pre.is_empty() && !post.is_empty() {
                command.push(json!("TAGS"));
                command.push(json!(pre));
                command.push(json!(post));
            }
        }
    }
    if let Some(select) = &options.select {
        if !select.is_empty() {
            command.push(json!("SELECT"));
            command.push(json!(select.len().to_string()));
            command.extend(select.iter().map(|key| json!(key)));
        }
    }
    command
}

/// Builds `SEARCH.AGGREGATE`.
pub fn build_aggregate_command(name: &str, options: &AggregateOptions) -> Vec<Value> {
    let filter = options
        .filter
        .clone()
        .filter(|filter| !filter.is_null())
        .unwrap_or(Value::Object(Map::new()));
    vec![
        json!("SEARCH.AGGREGATE"),
        json!(name),
        json!(serde_json::to_string(&filter).unwrap_or_default()),
        json!(serde_json::to_string(&options.aggregations).unwrap_or_default()),
    ]
}

/// Builds `SEARCH.CREATE`.
pub fn build_create_index_command(params: &CreateIndexParams) -> Vec<Value> {
    let mut command = vec![json!("SEARCH.CREATE"), json!(params.name.clone())];
    if params.skip_initial_scan {
        command.push(json!("SKIPINITIALSCAN"));
    }
    if params.exists_ok {
        command.push(json!("EXISTSOK"));
    }
    if params.data_type == "stream" {
        command.push(json!("ON"));
        command.push(json!("STREAM"));
        command.push(json!(params.stream.clone().unwrap_or_default()));
    } else {
        let prefixes = params.prefix.clone().unwrap_or_default();
        command.push(json!("ON"));
        command.push(json!(params.data_type.to_uppercase()));
        command.push(json!("PREFIX"));
        command.push(json!(prefixes.len().to_string()));
        command.extend(prefixes.into_iter().map(|prefix| json!(prefix)));
    }
    if let Some(language) = params.language.as_deref().filter(|value| !value.is_empty()) {
        command.push(json!("LANGUAGE"));
        command.push(json!(language));
    }
    command.push(json!("SCHEMA"));
    for field in flatten_schema(&params.schema) {
        command.push(json!(field.path));
        command.push(json!(field.field_type));
        if field.fast {
            command.push(json!("FAST"));
        }
        if field.no_tokenize {
            command.push(json!("NOTOKENIZE"));
        }
        if field.no_stem {
            command.push(json!("NOSTEM"));
        }
        if let Some(from) = field.from {
            command.push(json!("FROM"));
            command.push(json!(from));
        }
    }
    command
}

/// One schema field after the nested schema has been flattened.
#[derive(Debug, Clone)]
pub struct FlatField {
    pub path: String,
    pub field_type: String,
    pub fast: bool,
    pub no_tokenize: bool,
    pub no_stem: bool,
    pub from: Option<String>,
}

/// Flattens a nested schema into the list of fields the wire format needs.
pub fn flatten_schema(schema: &Value) -> Vec<FlatField> {
    let mut fields = Vec::new();
    flatten_into(schema, &[], &mut fields);
    fields
}

fn flatten_into(schema: &Value, prefix: &[String], fields: &mut Vec<FlatField>) {
    let Value::Object(entries) = schema else {
        return;
    };
    for (key, value) in entries {
        let mut path = prefix.to_vec();
        path.push(key.clone());
        let path_string = path.join(".");
        match value {
            Value::String(text) if FIELD_TYPES.contains(&text.as_str()) => {
                fields.push(FlatField {
                    path: path_string,
                    field_type: text.clone(),
                    fast: false,
                    no_tokenize: false,
                    no_stem: false,
                    from: None,
                });
            }
            Value::Object(details) => {
                let is_field = details
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|text| FIELD_TYPES.contains(&text));
                if is_field {
                    fields.push(FlatField {
                        path: path_string,
                        field_type: details["type"].as_str().unwrap_or_default().to_owned(),
                        fast: details
                            .get("fast")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        no_tokenize: details
                            .get("noTokenize")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        no_stem: details
                            .get("noStem")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                        from: details
                            .get("from")
                            .and_then(Value::as_str)
                            .filter(|value| !value.is_empty())
                            .map(str::to_owned),
                    });
                } else {
                    flatten_into(value, &path, fields);
                }
            }
            _ => {}
        }
    }
}

fn build_score_func(score: &ScoreFunc, command: &mut Vec<Value>) {
    match score {
        ScoreFunc::FieldValue(field) => {
            command.push(json!("FIELDVALUE"));
            command.push(json!(field.clone()));
        }
        ScoreFunc::Field(field) => build_score_func_field(field, command),
        ScoreFunc::Fields {
            combine_mode,
            score_mode,
            fields,
        } => {
            if let Some(mode) = combine_mode {
                command.push(json!("COMBINEMODE"));
                command.push(json!(mode.to_uppercase()));
            }
            if let Some(mode) = score_mode {
                command.push(json!("SCOREMODE"));
                command.push(json!(mode.to_uppercase()));
            }
            for field in fields {
                build_score_func_field(field, command);
            }
        }
    }
}

fn build_score_func_field(field: &ScoreFuncField, command: &mut Vec<Value>) {
    if let Some(mode) = &field.score_mode {
        command.push(json!("SCOREMODE"));
        command.push(json!(mode.to_uppercase()));
    }
    command.push(json!("FIELDVALUE"));
    command.push(json!(field.field.clone()));
    if let Some(modifier) = &field.modifier {
        command.push(json!("MODIFIER"));
        command.push(json!(modifier.to_uppercase()));
    }
    if let Some(factor) = field.factor {
        command.push(json!("FACTOR"));
        command.push(json!(js_number(factor)));
    }
    if let Some(missing) = field.missing {
        command.push(json!("MISSING"));
        command.push(json!(js_number(missing)));
    }
}

/// Formats a number the way `String(number)` does.
fn js_number(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e21 {
        format!("{}", value as i64)
    } else {
        value.to_string()
    }
}

/// Builds the object returned by `SEARCH.LISTALIASES`.
pub fn deserialize_aliases(result: Value) -> Value {
    let Value::Array(items) = result else {
        return Value::Object(Map::new());
    };
    let mut aliases = Map::new();
    for pair in items {
        let Value::Array(pair) = pair else { continue };
        if pair.len() == 2 {
            if let Value::String(alias) = &pair[0] {
                aliases.insert(alias.clone(), pair[1].clone());
            }
        }
    }
    Value::Object(aliases)
}

/// Builds the array of documents returned by `SEARCH.QUERY`.
pub fn deserialize_query_response(result: Value) -> Value {
    let Value::Array(items) = result else {
        return result;
    };
    let mut documents = Vec::with_capacity(items.len());
    for item in items {
        let Value::Array(entry) = item else {
            documents.push(item);
            continue;
        };
        let key = entry.first().cloned().unwrap_or(Value::Null);
        let score = to_js_number(entry.get(1).unwrap_or(&Value::Null));
        let Some(fields) = entry.get(2) else {
            documents.push(json!({ "key": key, "score": score }));
            continue;
        };
        let Some(fields) = fields.as_array() else {
            documents.push(json!({ "key": key, "score": score, "data": {} }));
            continue;
        };
        if fields.is_empty() {
            documents.push(json!({ "key": key, "score": score, "data": {} }));
            continue;
        }
        let pairs: Vec<(String, Value)> = fields
            .iter()
            .filter_map(|pair| {
                let pair = pair.as_array()?;
                let name = pair.first()?.as_str()?.to_owned();
                Some((name, pair.get(1).cloned().unwrap_or(Value::Null)))
            })
            .collect();
        if pairs.len() == 1 && pairs[0].0 == "$" && pairs[0].1.is_object() {
            documents.push(json!({ "key": key, "score": score, "data": pairs[0].1 }));
            continue;
        }
        documents.push(json!({ "key": key, "score": score, "data": merge_fields(&pairs) }));
    }
    Value::Array(documents)
}

/// Merges field pairs into an object, expanding dotted paths.
fn merge_fields(fields: &[(String, Value)]) -> Value {
    let names: HashSet<String> = fields.iter().map(|(name, _)| name.clone()).collect();
    let mut data = Map::new();
    for (name, value) in fields {
        let parts: Vec<&str> = name.split('.').collect();
        if has_field_above(&parts, &names) {
            data.insert(name.clone(), value.clone());
            continue;
        }
        let mut current = &mut data;
        for part in &parts[..parts.len() - 1] {
            let entry = current
                .entry(part.to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            if !entry.is_object() {
                *entry = Value::Object(Map::new());
            }
            current = entry.as_object_mut().expect("object");
        }
        current.insert(parts[parts.len() - 1].to_string(), value.clone());
    }
    Value::Object(data)
}

/// Reports whether a shorter path of the same name is a field on its own.
fn has_field_above(parts: &[&str], names: &HashSet<String>) -> bool {
    for length in 1..parts.len() {
        if names.contains(&parts[..length].join(".")) {
            return true;
        }
    }
    false
}

/// Builds the description returned by `SEARCH.DESCRIBE`.
pub fn deserialize_describe_response(result: Value) -> Value {
    let Value::Array(items) = result else {
        return result;
    };
    let mut description = Map::new();
    for pair in items.chunks(2) {
        let (Some(descriptor), Some(value)) = (pair.first(), pair.get(1)) else {
            continue;
        };
        let Some(descriptor) = descriptor.as_str() else {
            continue;
        };
        match descriptor {
            "name" => {
                description.insert("name".into(), value.clone());
            }
            "type" => {
                description.insert("dataType".into(), json!(to_js_string(value).to_lowercase()));
            }
            "prefixes" => {
                description.insert("prefixes".into(), value.clone());
            }
            "language" => {
                description.insert("language".into(), value.clone());
            }
            "schema" => {
                description.insert("schema".into(), deserialize_schema(value));
            }
            _ => {}
        }
    }
    Value::Object(description)
}

/// Builds the schema map returned by `SEARCH.DESCRIBE`.
fn deserialize_schema(value: &Value) -> Value {
    let Value::Array(fields) = value else {
        return Value::Object(Map::new());
    };
    let mut schema = Map::new();
    for field in fields {
        let Value::Array(descriptor) = field else {
            continue;
        };
        let Some(name) = descriptor.first().and_then(Value::as_str) else {
            continue;
        };
        let mut info = Map::new();
        if let Some(kind) = descriptor.get(1) {
            info.insert("type".into(), kind.clone());
        }
        let mut index = 2;
        while index < descriptor.len() {
            match descriptor[index].as_str() {
                Some("NOSTEM") => {
                    info.insert("noStem".into(), json!(true));
                }
                Some("NOTOKENIZE") => {
                    info.insert("noTokenize".into(), json!(true));
                }
                Some("FAST") => {
                    info.insert("fast".into(), json!(true));
                }
                Some("FROM") => {
                    index += 1;
                    if let Some(from) = descriptor.get(index) {
                        info.insert("from".into(), from.clone());
                    }
                }
                _ => {}
            }
            index += 1;
        }
        schema.insert(name.to_owned(), Value::Object(info));
    }
    Value::Object(schema)
}

/// Matches `Number.parseInt(value, 10)`: base ten, so a `0x` prefix stops at `0`.
fn js_parse_int(text: &str) -> Option<i64> {
    let text = text.trim_start();
    let (sign, rest) = match text.strip_prefix('-') {
        Some(rest) => (-1i64, rest),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return None;
    }
    digits
        .parse::<i64>()
        .ok()
        .map(|value| value.saturating_mul(sign))
}

/// Parses the number returned by `SEARCH.COUNT`.
pub fn parse_count_response(result: Value) -> Value {
    // A numeric reply is kept as is; a string reply is truncated with `parseInt`.
    match result {
        Value::Number(_) => result,
        Value::String(text) => js_parse_int(&text)
            .map(|number| json!(number))
            .unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

/// Builds the object returned by `SEARCH.AGGREGATE`.
pub fn deserialize_aggregate_response(result: Value) -> Value {
    match result {
        Value::Array(items) => parse_aggregation_array(&items),
        other => other,
    }
}

fn parse_aggregation_array(items: &[Value]) -> Value {
    let mut result = Map::new();
    let mut index = 0;
    while index + 1 < items.len() {
        let key = to_js_string(&items[index]);
        let value = &items[index + 1];
        let parsed = match value {
            Value::Array(values) if !values.is_empty() && values[0].is_string() => {
                if values[0] == "buckets" {
                    parse_buckets(values)
                } else {
                    parse_stats(values)
                }
            }
            Value::Array(values) => parse_aggregation_array(values),
            other => other.clone(),
        };
        result.insert(key, parsed);
        index += 2;
    }
    Value::Object(result)
}

fn parse_stats(items: &[Value]) -> Value {
    let mut result = Map::new();
    let mut index = 0;
    while index + 1 < items.len() {
        let key = to_js_string(&items[index]);
        let value = &items[index + 1];
        let parsed = match value {
            Value::Array(values) if !values.is_empty() => {
                if values[0].is_string() {
                    parse_stats(values)
                } else if values[0]
                    .as_array()
                    .and_then(|inner| inner.first())
                    .and_then(Value::as_str)
                    .is_some()
                {
                    Value::Array(
                        values
                            .iter()
                            .map(|item| {
                                parse_stats(item.as_array().map(Vec::as_slice).unwrap_or_default())
                            })
                            .collect(),
                    )
                } else {
                    value.clone()
                }
            }
            other => coerce_numeric_string(other),
        };
        result.insert(key, parsed);
        index += 2;
    }
    Value::Object(result)
}

fn parse_buckets(items: &[Value]) -> Value {
    if items.first().and_then(Value::as_str) != Some("buckets") {
        return Value::Array(items.to_vec());
    }
    let Some(Value::Array(buckets)) = items.get(1) else {
        return Value::Array(items.to_vec());
    };
    let mut result = Map::new();
    result.insert(
        "buckets".into(),
        Value::Array(
            buckets
                .iter()
                .map(|bucket| {
                    let Value::Array(entries) = bucket else {
                        return bucket.clone();
                    };
                    let mut object = Map::new();
                    let mut index = 0;
                    while index + 1 < entries.len() {
                        let key = to_js_string(&entries[index]);
                        let value = &entries[index + 1];
                        let parsed = match value {
                            Value::Array(values) if !values.is_empty() && values[0].is_string() => {
                                parse_stats(values)
                            }
                            other => other.clone(),
                        };
                        object.insert(key, parsed);
                        index += 2;
                    }
                    Value::Object(object)
                })
                .collect(),
        ),
    );
    let mut index = 2;
    while index + 1 < items.len() {
        result.insert(to_js_string(&items[index]), items[index + 1].clone());
        index += 2;
    }
    Value::Object(result)
}

fn coerce_numeric_string(value: &Value) -> Value {
    // The empty string and unparseable text are left untouched.
    match value {
        Value::String(text) if !text.is_empty() => {
            crate::util::js_number_from_str(text).unwrap_or_else(|| value.clone())
        }
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_strings_follow_parse_int() {
        assert_eq!(parse_count_response(json!("12")), json!(12));
        assert_eq!(parse_count_response(json!("1e3")), json!(1));
        assert_eq!(parse_count_response(json!("0x10")), json!(0));
        assert_eq!(parse_count_response(json!(" 7abc")), json!(7));
        assert_eq!(parse_count_response(json!("-3.9")), json!(-3));
        assert_eq!(parse_count_response(json!("junk")), Value::Null);
    }

    #[test]
    fn query_command_follows_the_token_order() {
        let options = QueryOptions {
            filter: Some(json!({ "name": "a" })),
            limit: Some(10),
            offset: Some(2),
            select: Some(vec![]),
            order_by: Some(vec![("price".into(), "DESC".into())]),
            highlight: Some(HighlightOptions {
                fields: vec!["title".into()],
                pre_tag: Some("<b>".into()),
                post_tag: Some("</b>".into()),
            }),
            ..QueryOptions::default()
        };
        assert_eq!(
            build_query_command("SEARCH.QUERY", "idx", Some(&options)),
            vec![
                json!("SEARCH.QUERY"),
                json!("idx"),
                json!("{\"name\":\"a\"}"),
                json!("LIMIT"),
                json!("10"),
                json!("OFFSET"),
                json!("2"),
                json!("NOCONTENT"),
                json!("ORDERBY"),
                json!("price"),
                json!("DESC"),
                json!("HIGHLIGHT"),
                json!("FIELDS"),
                json!("1"),
                json!("title"),
                json!("TAGS"),
                json!("<b>"),
                json!("</b>"),
            ]
        );
    }

    #[test]
    fn query_command_without_options_only_sends_the_filter() {
        assert_eq!(
            build_query_command("SEARCH.COUNT", "idx", None),
            vec![json!("SEARCH.COUNT"), json!("idx"), json!("{}")]
        );
    }

    #[test]
    fn select_keys_are_sent_after_highlight() {
        let options = QueryOptions {
            select: Some(vec!["a".into(), "b".into()]),
            ..QueryOptions::default()
        };
        assert_eq!(
            build_query_command("SEARCH.QUERY", "idx", Some(&options)),
            vec![
                json!("SEARCH.QUERY"),
                json!("idx"),
                json!("{}"),
                json!("SELECT"),
                json!("2"),
                json!("a"),
                json!("b"),
            ]
        );
    }

    #[test]
    fn empty_order_by_does_not_send_a_dangling_token() {
        let options = QueryOptions {
            order_by: Some(vec![]),
            score_func: Some(ScoreFunc::FieldValue("price".into())),
            ..QueryOptions::default()
        };
        assert_eq!(
            build_query_command("SEARCH.QUERY", "idx", Some(&options)),
            vec![
                json!("SEARCH.QUERY"),
                json!("idx"),
                json!("{}"),
                json!("SCOREFUNC"),
                json!("FIELDVALUE"),
                json!("price"),
            ]
        );
    }

    #[test]
    fn score_function_is_sent_as_tokens() {
        let options = QueryOptions {
            score_func: Some(ScoreFunc::Fields {
                combine_mode: Some("multiply".into()),
                score_mode: Some("sum".into()),
                fields: vec![ScoreFuncField {
                    field: "price".into(),
                    modifier: Some("log2".into()),
                    factor: Some(2.0),
                    ..ScoreFuncField::default()
                }],
            }),
            ..QueryOptions::default()
        };
        assert_eq!(
            build_query_command("SEARCH.QUERY", "idx", Some(&options)),
            vec![
                json!("SEARCH.QUERY"),
                json!("idx"),
                json!("{}"),
                json!("SCOREFUNC"),
                json!("COMBINEMODE"),
                json!("MULTIPLY"),
                json!("SCOREMODE"),
                json!("SUM"),
                json!("FIELDVALUE"),
                json!("price"),
                json!("MODIFIER"),
                json!("LOG2"),
                json!("FACTOR"),
                json!("2"),
            ]
        );
    }

    #[test]
    fn create_index_flattens_the_schema() {
        let params = CreateIndexParams {
            name: "idx".into(),
            data_type: "json".into(),
            prefix: Some(vec!["doc:".into()]),
            stream: None,
            schema: json!({
                "title": "TEXT",
                "meta": { "author": { "type": "TEXT", "noStem": true } },
                "price": { "type": "U64", "fast": true }
            }),
            language: Some("english".into()),
            skip_initial_scan: true,
            exists_ok: true,
        };
        assert_eq!(
            build_create_index_command(&params),
            vec![
                json!("SEARCH.CREATE"),
                json!("idx"),
                json!("SKIPINITIALSCAN"),
                json!("EXISTSOK"),
                json!("ON"),
                json!("JSON"),
                json!("PREFIX"),
                json!("1"),
                json!("doc:"),
                json!("LANGUAGE"),
                json!("english"),
                json!("SCHEMA"),
                json!("meta.author"),
                json!("TEXT"),
                json!("NOSTEM"),
                json!("price"),
                json!("U64"),
                json!("FAST"),
                json!("title"),
                json!("TEXT"),
            ]
        );
    }

    #[test]
    fn aggregate_command_sends_filter_and_aggregations() {
        let options = AggregateOptions {
            filter: Some(json!({ "a": 1 })),
            aggregations: json!([{ "avg": { "field": "price" } }]),
        };
        assert_eq!(
            build_aggregate_command("idx", &options),
            vec![
                json!("SEARCH.AGGREGATE"),
                json!("idx"),
                json!("{\"a\":1}"),
                json!("[{\"avg\":{\"field\":\"price\"}}]"),
            ]
        );
    }

    #[test]
    fn query_response_merges_dotted_paths() {
        let raw = json!([
            ["doc:1", "1.5", [["title", "hi"], ["meta.author", "ada"]]],
            ["doc:2", "2", []]
        ]);
        assert_eq!(
            json!(deserialize_query_response(raw)),
            json!([
                {"key": "doc:1", "score": 1.5, "data": {"title": "hi", "meta": {"author": "ada"}}},
                {"key": "doc:2", "score": 2, "data": {}}
            ])
        );
    }

    #[test]
    fn query_response_keeps_a_whole_document() {
        let raw = json!([["doc:1", "1", [["$", {"a": 1}]]]]);
        assert_eq!(
            json!(deserialize_query_response(raw)),
            json!([{"key": "doc:1", "score": 1, "data": {"a": 1}}])
        );
    }

    #[test]
    fn describe_response_becomes_an_object() {
        let raw = json!([
            "name",
            "idx",
            "type",
            "JSON",
            "prefixes",
            ["doc:"],
            "schema",
            [
                ["title", "TEXT", "NOSTEM"],
                ["price", "U64", "FAST", "FROM", "price"]
            ]
        ]);
        assert_eq!(
            deserialize_describe_response(raw),
            json!({
                "name": "idx",
                "dataType": "json",
                "prefixes": ["doc:"],
                "schema": {
                    "title": {"type": "TEXT", "noStem": true},
                    "price": {"type": "U64", "fast": true, "from": "price"}
                }
            })
        );
    }

    #[test]
    fn aggregate_response_parses_stats_and_buckets() {
        let raw = json!([
            "total",
            3,
            "avg_price",
            ["avg", "2.5"],
            "by_tag",
            [
                "buckets",
                [["tag", "a", "count", "2"]],
                "sumOtherDocCount",
                1
            ]
        ]);
        assert_eq!(
            deserialize_aggregate_response(raw),
            json!({
                "total": 3,
                "avg_price": {"avg": 2.5},
                "by_tag": {"buckets": [{"tag": "a", "count": "2"}], "sumOtherDocCount": 1}
            })
        );
    }

    #[test]
    fn aliases_become_an_object() {
        assert_eq!(
            deserialize_aliases(json!([["a", "idx"], ["b", "idx2"]])),
            json!({"a": "idx", "b": "idx2"})
        );
        assert_eq!(deserialize_aliases(json!(0)), json!({}));
    }

    #[test]
    fn count_response_is_a_number() {
        assert_eq!(parse_count_response(json!("7")), json!(7));
        assert_eq!(parse_count_response(json!(7)), json!(7));
        // `parseInt` truncates, and junk becomes null.
        assert_eq!(parse_count_response(json!("7.9")), json!(7));
        assert_eq!(parse_count_response(json!("nope")), Value::Null);
    }
}
