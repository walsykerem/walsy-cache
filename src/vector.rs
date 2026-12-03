use serde_json::{json, Map, Value};

use crate::error::WalsyError;
use crate::util::{kv_array_to_object, to_js_number, to_js_string};
use crate::walsy::Walsy;

/// Options for [`VectorNamespace::create_index`].
#[derive(Debug, Clone)]
pub struct VectorCreateOptions {
    pub dimension: u32,
    /// Cosine, euclidean or dot; sent uppercased.
    pub metric: String,
    /// Reuse an index that already exists instead of failing.
    pub exists_ok: bool,
}

impl VectorCreateOptions {
    pub fn new(dimension: u32, metric: impl Into<String>) -> Self {
        Self {
            dimension,
            metric: metric.into(),
            exists_ok: false,
        }
    }

    pub fn exists_ok(mut self) -> Self {
        self.exists_ok = true;
        self
    }
}

/// A vector payload: components sent as `VALUES`, or a base64 FP32 payload.
#[derive(Debug, Clone)]
pub enum VectorInput {
    Values(Vec<f64>),
    Base64(String),
}

impl VectorInput {
    /// Encodes `values` as little-endian FP32 base64, like a `Float32Array`.
    pub fn float32(values: &[f32]) -> Self {
        use base64::Engine as _;
        let mut bytes = Vec::with_capacity(values.len() * 4);
        for value in values {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        Self::Base64(base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    fn tokens(self) -> Vec<Value> {
        match self {
            Self::Base64(payload) => vec![json!("BASE64-FP32"), json!(payload)],
            Self::Values(values) => {
                let values: Vec<Value> = values.into_iter().map(|value| json!(value)).collect();
                let mut tokens = vec![json!("VALUES"), json!(values.len())];
                tokens.extend(values);
                tokens
            }
        }
    }
}

impl From<Vec<f64>> for VectorInput {
    fn from(values: Vec<f64>) -> Self {
        Self::Values(values)
    }
}

impl<const N: usize> From<[f64; N]> for VectorInput {
    fn from(values: [f64; N]) -> Self {
        Self::Values(values.to_vec())
    }
}

impl From<String> for VectorInput {
    fn from(payload: String) -> Self {
        Self::Base64(payload)
    }
}

impl From<&str> for VectorInput {
    fn from(payload: &str) -> Self {
        Self::Base64(payload.to_owned())
    }
}

fn vector_tokens(vector: impl Into<VectorInput>) -> Vec<Value> {
    vector.into().tokens()
}

fn vector_create_args(name: Value, options: VectorCreateOptions) -> Vec<Value> {
    let mut args = vec![
        json!("VECTOR.CREATE"),
        name,
        json!("DIM"),
        json!(options.dimension),
        json!("METRIC"),
        json!(options.metric.to_uppercase()),
    ];
    if options.exists_ok {
        args.push(json!("EXISTSOK"));
    }
    args
}

fn vector_add_args(name: &str, id: Value, vector: impl Into<VectorInput>) -> Vec<Value> {
    let mut args = vec![json!("VECTOR.ADD"), json!(name), id];
    args.extend(vector_tokens(vector));
    args
}

fn vector_query_args(
    name: &str,
    vector: impl Into<VectorInput>,
    top_k: u32,
    profile: Option<String>,
) -> Vec<Value> {
    let mut args = vec![
        json!("VECTOR.QUERY"),
        json!(name),
        json!("TOPK"),
        json!(top_k),
    ];
    if let Some(profile) = profile {
        args.push(json!("PROFILE"));
        args.push(json!(profile.to_uppercase()));
    }
    args.extend(vector_tokens(vector));
    args
}

fn deserialize_values(result: Value) -> Value {
    match result {
        Value::Array(items) => Value::Array(items.iter().map(to_js_number).collect()),
        other => other,
    }
}

fn deserialize_info(result: Value) -> Value {
    if result.is_null() {
        return Value::Null;
    }
    let fields = match result {
        Value::Array(_) => kv_array_to_object(result),
        Value::Object(map) => Value::Object(map),
        _ => Map::new().into(),
    };
    let Value::Object(fields) = fields else {
        return Value::Null;
    };
    let dimension = fields
        .get("dimension")
        .map(to_js_number)
        .unwrap_or(Value::Null);
    let metric = match fields.get("metric") {
        Some(value) => Value::String(to_js_string(value).to_uppercase()),
        None => json!("UNDEFINED"),
    };
    let mut object = Map::new();
    object.insert("dimension".into(), dimension);
    object.insert("metric".into(), metric);
    Value::Object(object)
}

fn deserialize_query(result: Value) -> Value {
    let Value::Array(items) = result else {
        return Value::Array(Vec::new());
    };
    let mut parsed = Vec::with_capacity(items.len());
    for item in items {
        let Value::Array(pair) = item else { continue };
        let (Some(id), Some(score)) = (pair.first(), pair.get(1)) else {
            continue;
        };
        let mut object = Map::new();
        object.insert("id".into(), Value::String(to_js_string(id)));
        object.insert("score".into(), to_js_number(score));
        parsed.push(Value::Object(object));
    }
    Value::Array(parsed)
}

/// Entry point for the vector commands.
pub struct VectorNamespace<'a> {
    client: &'a Walsy,
}

/// A handle to one vector index.
pub struct VectorIndex<'a> {
    client: &'a Walsy,
    name: String,
}

impl Walsy {
    pub fn vector(&self) -> VectorNamespace<'_> {
        VectorNamespace { client: self }
    }
}

impl VectorNamespace<'_> {
    pub async fn create_index(
        &self,
        name: impl Into<String>,
        options: VectorCreateOptions,
    ) -> Result<Value, WalsyError> {
        let args = vector_create_args(json!(name.into()), options);
        self.client.run_value(self.client.build(args)).await
    }

    pub fn index(&self, name: impl Into<String>) -> VectorIndex<'_> {
        VectorIndex {
            client: self.client,
            name: name.into(),
        }
    }
}

impl VectorIndex<'_> {
    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn add(
        &self,
        id: impl Into<Value>,
        vector: impl Into<VectorInput>,
    ) -> Result<Value, WalsyError> {
        let args = vector_add_args(&self.name, id.into(), vector);
        self.client.run_value(self.client.build(args)).await
    }

    pub async fn get(&self, id: impl Into<Value>) -> Result<Value, WalsyError> {
        let args = vec![json!("VECTOR.GET"), json!(self.name), id.into()];
        self.client
            .run_value(
                self.client
                    .build(args)
                    .with_deserializer(deserialize_values),
            )
            .await
    }

    pub async fn del(&self, id: impl Into<Value>) -> Result<Value, WalsyError> {
        let args = vec![json!("VECTOR.DEL"), json!(self.name), id.into()];
        self.client.run_value(self.client.build(args)).await
    }

    pub async fn count(&self) -> Result<Value, WalsyError> {
        let args = vec![json!("VECTOR.COUNT"), json!(self.name)];
        self.client.run_value(self.client.build(args)).await
    }

    pub async fn info(&self) -> Result<Value, WalsyError> {
        let args = vec![json!("VECTOR.INFO"), json!(self.name)];
        self.client
            .run_value(self.client.build(args).with_deserializer(deserialize_info))
            .await
    }

    pub async fn drop(&self) -> Result<Value, WalsyError> {
        let args = vec![json!("VECTOR.DROP"), json!(self.name)];
        self.client.run_value(self.client.build(args)).await
    }

    pub async fn query(
        &self,
        vector: impl Into<VectorInput>,
        top_k: u32,
        profile: Option<String>,
    ) -> Result<Value, WalsyError> {
        let args = vector_query_args(&self.name, vector, top_k, profile);
        self.client
            .run_value(self.client.build(args).with_deserializer(deserialize_query))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_index_with_exists_ok() {
        assert_eq!(
            json!(vector_create_args(
                json!("idx"),
                VectorCreateOptions::new(3, "cosine").exists_ok()
            )),
            json!([
                "VECTOR.CREATE",
                "idx",
                "DIM",
                3,
                "METRIC",
                "COSINE",
                "EXISTSOK"
            ])
        );
    }

    #[test]
    fn add_flattens_values() {
        assert_eq!(
            json!(vector_add_args("idx", json!("a"), [1.0, 0.0])),
            json!(["VECTOR.ADD", "idx", "a", "VALUES", 2, 1.0, 0.0])
        );
    }

    #[test]
    fn query_puts_topk_before_values() {
        assert_eq!(
            json!(vector_query_args(
                "idx",
                [1.0, 0.0],
                1,
                Some("fast".to_owned())
            )),
            json!([
                "VECTOR.QUERY",
                "idx",
                "TOPK",
                1,
                "PROFILE",
                "FAST",
                "VALUES",
                2,
                1.0,
                0.0
            ])
        );
    }

    #[test]
    fn query_without_profile() {
        assert_eq!(
            json!(vector_query_args("idx", [1.0], 2, None)),
            json!(["VECTOR.QUERY", "idx", "TOPK", 2, "VALUES", 1, 1.0])
        );
    }

    #[test]
    fn base64_input_uses_fp32_token() {
        let payload = VectorInput::float32(&[1.0, 0.5]);
        assert_eq!(
            json!(vector_add_args("idx", json!("a"), payload.clone())),
            json!(["VECTOR.ADD", "idx", "a", "BASE64-FP32", "AACAPwAAAD8="])
        );
        assert_eq!(
            json!(vector_query_args("idx", payload, 1, None)),
            json!([
                "VECTOR.QUERY",
                "idx",
                "TOPK",
                1,
                "BASE64-FP32",
                "AACAPwAAAD8="
            ])
        );
    }

    #[test]
    fn get_reply_becomes_numbers() {
        assert_eq!(
            json!(deserialize_values(json!(["1", "0.5"]))),
            json!([1, 0.5])
        );
        assert_eq!(deserialize_values(Value::Null), Value::Null);
    }

    #[test]
    fn info_reply_gets_uppercase_metric() {
        assert_eq!(
            deserialize_info(json!(["dimension", "3", "metric", "cosine"])),
            json!({"dimension": 3, "metric": "COSINE"})
        );
    }

    #[test]
    fn info_reply_for_missing_index_is_null() {
        assert_eq!(deserialize_info(Value::Null), Value::Null);
    }

    #[test]
    fn query_reply_becomes_id_score_objects() {
        assert_eq!(
            json!(deserialize_query(json!([["a", "1"], [7, 0.5]]))),
            json!([{"id": "a", "score": 1}, {"id": "7", "score": 0.5}])
        );
    }
}
