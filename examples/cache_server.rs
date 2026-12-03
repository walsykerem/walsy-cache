// Minimal in-memory walsy-protocol cache server used by the bench harness.
//
// Accepts POST bodies that are JSON command arrays such as ["SET","k","v"] and
// answers {"result": ...}. A batch such as [["GET","a"],["GET","b"]] is answered
// with one {"result": ...} entry per command. Connections are kept alive.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const ADDR: &str = "127.0.0.1:8123";

type Store = Arc<Mutex<HashMap<String, Value>>>;

fn dispatch(store: &Store, args: &[Value]) -> Result<Value, String> {
    let name = args
        .first()
        .and_then(Value::as_str)
        .ok_or("ERR missing command")?
        .to_uppercase();
    let mut data = store.lock().unwrap();
    let result = match name.as_str() {
        "PING" => args.get(1).cloned().unwrap_or_else(|| json!("PONG")),
        "ECHO" => args.get(1).cloned().unwrap_or(Value::Null),
        "SET" => {
            data.insert(args[1].as_str().unwrap_or("").to_owned(), args[2].clone());
            json!("OK")
        }
        "GET" => data
            .get(args[1].as_str().unwrap_or(""))
            .cloned()
            .unwrap_or(Value::Null),
        "MGET" => Value::Array(
            args[1..]
                .iter()
                .map(|key| {
                    data.get(key.as_str().unwrap_or(""))
                        .cloned()
                        .unwrap_or(Value::Null)
                })
                .collect(),
        ),
        "MSET" => {
            let mut index = 1;
            while index + 1 < args.len() {
                data.insert(
                    args[index].as_str().unwrap_or("").to_owned(),
                    args[index + 1].clone(),
                );
                index += 2;
            }
            json!("OK")
        }
        "DEL" => {
            let removed = args[1..]
                .iter()
                .filter(|key| data.remove(key.as_str().unwrap_or("")).is_some())
                .count();
            json!(removed)
        }
        "EXISTS" => {
            let found = args[1..]
                .iter()
                .filter(|key| data.contains_key(key.as_str().unwrap_or("")))
                .count();
            json!(found)
        }
        "INCR" | "DECR" | "INCRBY" | "DECRBY" => {
            let key = args[1].as_str().unwrap_or("").to_owned();
            let step = match name.as_str() {
                "INCR" => 1,
                "DECR" => -1,
                "INCRBY" => args[2].as_i64().unwrap_or(0),
                _ => -args[2].as_i64().unwrap_or(0),
            };
            let current = data.get(&key).and_then(Value::as_i64).unwrap_or(0);
            let next = current + step;
            data.insert(key, json!(next));
            json!(next)
        }
        _ => return Err(format!("ERR unknown command {name}")),
    };
    Ok(result)
}

fn run_batch(store: &Store, body: &Value) -> Value {
    let commands = body.as_array().cloned().unwrap_or_default();
    if commands.first().is_some_and(Value::is_array) {
        let entries = commands
            .iter()
            .map(|command| match command.as_array() {
                Some(args) => match dispatch(store, args) {
                    Ok(result) => json!({ "result": result }),
                    Err(error) => json!({ "error": error }),
                },
                None => json!({ "error": "ERR invalid command" }),
            })
            .collect::<Vec<Value>>();
        json!({ "result": entries })
    } else {
        match dispatch(store, &commands) {
            Ok(result) => json!({ "result": result }),
            Err(_) => json!({ "result": Value::Null }),
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn serve(mut stream: TcpStream, store: Store) {
    let mut buffer = Vec::new();
    loop {
        let head_end = loop {
            if let Some(index) = find(&buffer, b"\r\n\r\n") {
                break index;
            }
            let mut chunk = [0u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(count) => buffer.extend_from_slice(&chunk[..count]),
            }
        };
        let head = String::from_utf8_lossy(&buffer[..head_end]).to_lowercase();
        let length: usize = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse().ok())
            .unwrap_or(0);
        let body_start = head_end + 4;
        while buffer.len() < body_start + length {
            let mut chunk = [0u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(count) => buffer.extend_from_slice(&chunk[..count]),
            }
        }
        let body: Value =
            serde_json::from_slice(&buffer[body_start..body_start + length]).unwrap_or(Value::Null);
        let payload = run_batch(&store, &body).to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
            payload.len(),
            payload
        );
        if stream.write_all(reply.as_bytes()).await.is_err() {
            return;
        }
        buffer.drain(..body_start + length);
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let listener = TcpListener::bind(ADDR).await?;
    println!("walsy cache server on {ADDR}");
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(serve(stream, store.clone()));
    }
}
