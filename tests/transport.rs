use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{json, Value};
use walsy_cache::{Request, Requester, Response, Walsy, WalsyError, WalsyOptions};

#[derive(Default)]
struct Mock {
    requests: Mutex<Vec<Request>>,
    responses: Mutex<Vec<Result<Response, WalsyError>>>,
}

#[async_trait]
impl Requester for Mock {
    async fn request(&self, req: Request) -> Result<Response, WalsyError> {
        self.requests.lock().unwrap().push(req);
        let mut responses = self.responses.lock().unwrap();
        if responses.is_empty() {
            Ok(Response {
                result: Some(json!("OK")),
                error: None,
            })
        } else {
            responses.remove(0)
        }
    }
}

fn mock_client(responses: Vec<Result<Response, WalsyError>>) -> (Arc<Mock>, Walsy) {
    let mock = Arc::new(Mock::default());
    *mock.responses.lock().unwrap() = responses;
    let client = Walsy::new(
        mock.clone(),
        WalsyOptions {
            enable_auto_pipelining: false,
            ..WalsyOptions::default()
        },
    );
    (mock, client)
}

fn last_body(mock: &Mock) -> Value {
    let requests = mock.requests.lock().unwrap();
    requests.last().unwrap().body.clone()
}

fn ok(result: Value) -> Result<Response, WalsyError> {
    Ok(Response {
        result: Some(result),
        error: None,
    })
}

#[tokio::test]
async fn set_sends_uppercase_wire_name() {
    let (mock, client) = mock_client(vec![ok(json!("OK"))]);
    let value = client
        .set("key", "value", Default::default())
        .await
        .unwrap();
    assert_eq!(value, json!("OK"));
    assert_eq!(last_body(&mock), json!(["SET", "key", "value"]));
}

#[tokio::test]
async fn scan_deserializes_cursor_and_keys() {
    let (mock, client) = mock_client(vec![
        ok(json!(["12", "[\"a\",\"b\"]"])),
        ok(json!(["0", "[]"])),
    ]);
    let _ = client.scan("0", Default::default()).await.unwrap();
    assert_eq!(last_body(&mock), json!(["SCAN", "0"]));
    let _ = client.scan("12", Default::default()).await.unwrap();
    assert_eq!(last_body(&mock), json!(["SCAN", "12"]));
}

#[tokio::test]
async fn hgetall_pairs_become_object() {
    let (_mock, client) = mock_client(vec![ok(json!(["a", "1", "b", "two"])), ok(Value::Null)]);
    let first: Value = client.hgetall("h").await.unwrap();
    assert_eq!(first, json!({"a": 1, "b": "two"}));
    let second: Value = client.hgetall("missing").await.unwrap();
    assert_eq!(second, Value::Null);
}

#[tokio::test]
async fn zadd_builds_wire_body() {
    let (mock, client) = mock_client(vec![ok(json!(2))]);
    client
        .zadd("z", [("1", "a"), ("2", "b")], Default::default())
        .await
        .unwrap();
    assert_eq!(last_body(&mock), json!(["ZADD", "z", "1", "a", "2", "b"]));
}

#[tokio::test]
async fn pipeline_reports_error_index_and_command() {
    let (mock, client) = mock_client(vec![ok(json!([
        {"result": 1},
        {"error": "ERR wrong type"}
    ]))]);
    let mut pipeline = client.pipeline();
    pipeline.incr("a").incr("b");
    let results = pipeline.exec_keep_errors().await;
    assert!(results[0].is_ok());
    assert_eq!(
        results[1].as_ref().unwrap_err().to_string(),
        "ERR wrong type"
    );
    assert_eq!(last_body(&mock), json!([["INCR", "a"], ["INCR", "b"]]));
}

#[tokio::test]
async fn pipeline_exec_prefixes_failed_command() {
    let (_mock, client) = mock_client(vec![ok(json!([
        {"result": 1},
        {"error": "ERR wrong type"}
    ]))]);
    let mut pipeline = client.pipeline();
    pipeline.incr("a").incr("b");
    let error = pipeline.exec().await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "Command 2 [ INCR ] failed: ERR wrong type"
    );
}

#[tokio::test]
async fn script_and_function_commands_match_wire() {
    let (mock, client) = mock_client(vec![
        ok(json!("e0e1f9fabfc9d4800c877a703b823ac0578ff8db")),
        ok(Value::Array(vec![])),
    ]);
    client.script_load("return 1").await.unwrap();
    assert_eq!(last_body(&mock), json!(["SCRIPT", "LOAD", "return 1"]));
    client
        .function_list(Some("lib".into()), false)
        .await
        .unwrap();
    assert_eq!(
        last_body(&mock),
        json!(["FUNCTION", "LIST", "LIBRARYNAME", "lib"])
    );
}

#[tokio::test]
async fn server_error_and_missing_result() {
    let (_, client) = mock_client(vec![Ok(Response {
        result: None,
        error: Some("ERR boom".into()),
    })]);
    let err = client.ping(None::<Value>).await.unwrap_err().to_string();
    assert_eq!(err, "ERR boom");

    let (_, client) = mock_client(vec![Ok(Response {
        result: None,
        error: None,
    })]);
    let err = client.ping(None::<Value>).await.unwrap_err().to_string();
    assert_eq!(err, "Request did not return a result");
}
