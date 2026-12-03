// Minimal in-memory walsy-protocol cache server used by the bench harness.
//
// Accepts POST bodies that are JSON command arrays such as ["SET","k","v"] and
// answers {"result": ...}. A batch such as [["GET","a"],["GET","b"]] is answered
// with one {"result": ...} entry per command. Connections are kept alive.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const DEFAULT_ADDR: &str = "127.0.0.1:8123";

struct Entry {
    value: Value,
    expires: Option<Instant>,
}

type Store = Arc<Mutex<HashMap<String, Entry>>>;

fn as_int(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

fn as_uint(value: &Value) -> Option<u64> {
    as_int(value).and_then(|number| u64::try_from(number).ok())
}

fn key(args: &[Value], index: usize) -> String {
    args.get(index)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned()
}

fn arg(args: &[Value], index: usize) -> Value {
    args.get(index).cloned().unwrap_or(Value::Null)
}

fn live(entry: &Entry) -> bool {
    match entry.expires {
        Some(at) => at > Instant::now(),
        None => true,
    }
}

fn read<'a>(store: &'a mut HashMap<String, Entry>, name: &str) -> Option<&'a mut Entry> {
    let expired = store.get(name).is_some_and(|entry| !live(entry));
    if expired {
        store.remove(name);
    }
    store.get_mut(name)
}

fn string_of(entry: &Entry) -> Result<String, String> {
    match &entry.value {
        Value::String(text) => Ok(text.clone()),
        Value::Null => Ok(String::new()),
        other => Ok(other.to_string()),
    }
}

fn integer(entry: Option<&Entry>) -> Result<i64, String> {
    match entry.map(|entry| &entry.value) {
        None => Ok(0),
        Some(Value::Number(number)) => number
            .as_i64()
            .ok_or_else(|| "ERR value is not an integer".to_owned()),
        Some(Value::String(text)) => text
            .parse::<i64>()
            .map_err(|_| "ERR value is not an integer".to_owned()),
        Some(_) => Err("ERR value is not an integer".to_owned()),
    }
}

fn as_list(entry: Option<&mut Entry>) -> Result<&mut Vec<Value>, String> {
    match entry {
        None => Err("ERR no such key".to_owned()),
        Some(entry) => entry
            .value
            .as_array_mut()
            .ok_or_else(|| "ERR value is not a list".to_owned()),
    }
}

fn as_set(entry: Option<&mut Entry>) -> Result<&mut Vec<Value>, String> {
    match entry {
        None => Err("ERR no such key".to_owned()),
        Some(entry) => entry
            .value
            .as_array_mut()
            .ok_or_else(|| "ERR value is not a set".to_owned()),
    }
}

fn as_hash(entry: Option<&mut Entry>) -> Result<&mut Map<String, Value>, String> {
    match entry {
        None => Err("ERR no such key".to_owned()),
        Some(entry) => entry
            .value
            .as_object_mut()
            .ok_or_else(|| "ERR value is not a hash".to_owned()),
    }
}

fn range_bounds(length: usize, start: Value, stop: Value) -> (usize, usize) {
    let len = length as i64;
    let start = as_int(&start).unwrap_or(0);
    let stop = as_int(&stop).unwrap_or(-1);
    let start = if start < 0 {
        (len + start).max(0)
    } else {
        start
    };
    let stop = if stop < 0 { len + stop } else { stop };
    // An empty range when the window is inverted or starts past the end.
    if start > stop || start >= len {
        return (0, 0);
    }
    (start as usize, stop.min(len - 1) as usize + 1)
}

fn dispatch(store: &Store, args: &[Value]) -> Result<Value, String> {
    let name = args
        .first()
        .and_then(Value::as_str)
        .ok_or("ERR missing command")?
        .to_uppercase();
    let mut data = store.lock().unwrap();
    let result = match name.as_str() {
        "PING" => {
            if arg(args, 1).is_null() {
                json!("PONG")
            } else {
                arg(args, 1)
            }
        }
        "ECHO" => arg(args, 1),
        "SET" => {
            let mut expires = None;
            let mut index = 3;
            while index < args.len() {
                match args[index].as_str().unwrap_or("").to_uppercase().as_str() {
                    "EX" => {
                        expires = Some(
                            Instant::now()
                                + Duration::from_secs(as_uint(&args[index + 1]).unwrap_or(0)),
                        );
                        index += 2;
                    }
                    "PX" => {
                        expires = Some(
                            Instant::now()
                                + Duration::from_millis(as_uint(&args[index + 1]).unwrap_or(0)),
                        );
                        index += 2;
                    }
                    _ => index += 1,
                }
            }
            data.insert(
                key(args, 1),
                Entry {
                    value: arg(args, 2),
                    expires,
                },
            );
            json!("OK")
        }
        "SETNX" => {
            let name = key(args, 1);
            if data.get(&name).is_some_and(live) {
                json!(0)
            } else {
                data.insert(
                    name,
                    Entry {
                        value: arg(args, 2),
                        expires: None,
                    },
                );
                json!(1)
            }
        }
        "SETEX" => {
            let seconds = args.get(2).and_then(as_uint).unwrap_or(0);
            data.insert(
                key(args, 1),
                Entry {
                    value: arg(args, 3),
                    expires: Some(Instant::now() + Duration::from_secs(seconds)),
                },
            );
            json!("OK")
        }
        "GET" => read(&mut data, &key(args, 1))
            .map(|entry| string_of(entry))
            .transpose()?
            .map_or(Value::Null, |text| json!(text)),
        "GETSET" => {
            let name = key(args, 1);
            let previous = read(&mut data, &name)
                .map(|entry| string_of(entry))
                .transpose()?
                .map_or(Value::Null, |text| json!(text));
            data.insert(
                name,
                Entry {
                    value: arg(args, 2),
                    expires: None,
                },
            );
            previous
        }
        "MGET" => Value::Array(
            args[1..]
                .iter()
                .map(|item| {
                    read(&mut data, item.as_str().unwrap_or(""))
                        .map(|entry| string_of(entry))
                        .transpose()
                        .ok()
                        .flatten()
                        .map_or(Value::Null, |text| json!(text))
                })
                .collect(),
        ),
        "MSET" => {
            let mut index = 1;
            while index + 1 < args.len() {
                data.insert(
                    key(args, index),
                    Entry {
                        value: arg(args, index + 1),
                        expires: None,
                    },
                );
                index += 2;
            }
            json!("OK")
        }
        "APPEND" => {
            let name = key(args, 1);
            let suffix = arg(args, 2).as_str().unwrap_or("").to_owned();
            let entry = data.entry(name).or_insert_with(|| Entry {
                value: json!(""),
                expires: None,
            });
            let mut text = string_of(entry)?;
            text.push_str(&suffix);
            let length = text.len();
            entry.value = json!(text);
            json!(length)
        }
        "STRLEN" => {
            let text = read(&mut data, &key(args, 1))
                .map(|entry| string_of(entry))
                .transpose()?;
            json!(text.map_or(0, |text| text.len()))
        }
        "DEL" => {
            let removed = args[1..]
                .iter()
                .filter(|item| data.remove(item.as_str().unwrap_or("")).is_some())
                .count();
            json!(removed)
        }
        "EXISTS" => {
            let found = args[1..]
                .iter()
                .filter(|item| read(&mut data, item.as_str().unwrap_or("")).is_some())
                .count();
            json!(found)
        }
        "INCR" | "DECR" | "INCRBY" | "DECRBY" => {
            let name = key(args, 1);
            let delta = match args
                .first()
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_uppercase()
                .as_str()
            {
                "INCR" => 1,
                "DECR" => -1,
                "INCRBY" => args.get(2).and_then(as_int).unwrap_or(0),
                _ => -(args.get(2).and_then(as_int).unwrap_or(0)),
            };
            let current = integer(read(&mut data, &name).map(|entry| &*entry)).unwrap_or(0);
            let next = current + delta;
            data.insert(
                name,
                Entry {
                    value: json!(next),
                    expires: None,
                },
            );
            json!(next)
        }
        "EXPIRE" => {
            let name = key(args, 1);
            let seconds = args.get(2).and_then(as_uint).unwrap_or(0);
            match read(&mut data, &name) {
                Some(entry) => {
                    entry.expires = Some(Instant::now() + Duration::from_secs(seconds));
                    json!(1)
                }
                None => json!(0),
            }
        }
        "TTL" => {
            let name = key(args, 1);
            match data.get(&name) {
                Some(entry) if live(entry) => match entry.expires {
                    Some(at) => {
                        json!(at.saturating_duration_since(Instant::now()).as_secs() as i64)
                    }
                    None => json!(-1),
                },
                _ => {
                    data.remove(&name);
                    json!(-2)
                }
            }
        }
        "PERSIST" => match read(&mut data, &key(args, 1)) {
            Some(entry) => {
                let had = entry.expires.is_some();
                entry.expires = None;
                json!(i64::from(had))
            }
            None => json!(0),
        },
        "TYPE" => {
            let kind = match read(&mut data, &key(args, 1)) {
                None => "none",
                Some(entry) => match &entry.value {
                    Value::String(_) => "string",
                    Value::Array(_) => "list",
                    Value::Object(_) => "hash",
                    Value::Null => "none",
                    _ => "string",
                },
            };
            json!(kind)
        }
        "DBSIZE" => json!(data.values().filter(|entry| live(entry)).count()),
        "FLUSHALL" => {
            data.clear();
            json!("OK")
        }
        "KEYS" => {
            let pattern = args.get(1).and_then(Value::as_str).unwrap_or("*");
            let names: Vec<Value> = data
                .keys()
                .filter(|name| matches(name.as_str(), pattern))
                .map(|name| json!(name))
                .collect();
            Value::Array(names)
        }
        "LPUSH" | "RPUSH" => {
            let entry = data.entry(key(args, 1)).or_insert_with(|| Entry {
                value: json!([]),
                expires: None,
            });
            let list = entry
                .value
                .as_array_mut()
                .ok_or("ERR value is not a list")?;
            for item in &args[2..] {
                if name == "LPUSH" {
                    list.insert(0, item.clone());
                } else {
                    list.push(item.clone());
                }
            }
            json!(list.len())
        }
        "LPOP" | "RPOP" => {
            let key = key(args, 1);
            let Some(list) = read(&mut data, &key).and_then(|entry| entry.value.as_array_mut())
            else {
                return Ok(Value::Null);
            };
            let popped = if name == "LPOP" {
                list.first().cloned()
            } else {
                list.pop()
            };
            if name == "LPOP" && popped.is_some() {
                list.remove(0);
            }
            popped.unwrap_or(Value::Null)
        }
        "LLEN" => json!(read(&mut data, &key(args, 1))
            .and_then(|entry| entry.value.as_array().map(Vec::len))
            .unwrap_or(0)),
        "LINDEX" => {
            let list = as_list(read(&mut data, &key(args, 1)))?;
            let mut index = args.get(2).and_then(as_int).unwrap_or(0);
            if index < 0 {
                index += list.len() as i64;
            }
            list.get(index.max(0) as usize)
                .cloned()
                .unwrap_or(Value::Null)
        }
        "LRANGE" => {
            let key = key(args, 1);
            let list = read(&mut data, &key)
                .and_then(|entry| entry.value.as_array().cloned())
                .unwrap_or_default();
            let bounds = range_bounds(list.len(), arg(args, 2), arg(args, 3));
            Value::Array(list[bounds.0..bounds.1].to_vec())
        }
        "HSET" | "HMSET" => {
            let entry = data.entry(key(args, 1)).or_insert_with(|| Entry {
                value: json!({}),
                expires: None,
            });
            let hash = entry
                .value
                .as_object_mut()
                .ok_or("ERR value is not a hash")?;
            let mut index = 2;
            while index + 1 < args.len() {
                hash.insert(
                    args[index].as_str().unwrap_or("").to_owned(),
                    arg(args, index + 1),
                );
                index += 2;
            }
            json!(hash.len())
        }
        "HGET" => as_hash(read(&mut data, &key(args, 1)))
            .ok()
            .and_then(|hash| {
                hash.get(args.get(2).and_then(Value::as_str).unwrap_or(""))
                    .cloned()
            })
            .unwrap_or(Value::Null),
        "HMGET" => Value::Array(
            args[2..]
                .iter()
                .map(|field| {
                    as_hash(read(&mut data, &key(args, 1)))
                        .ok()
                        .and_then(|hash| hash.get(field.as_str().unwrap_or("")).cloned())
                        .unwrap_or(Value::Null)
                })
                .collect(),
        ),
        "HGETALL" => as_hash(read(&mut data, &key(args, 1)))
            .map_or(Value::Object(Map::new()), |hash| {
                Value::Object(hash.clone())
            }),
        "HDEL" => {
            let fields: Vec<String> = args[2..]
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let key = key(args, 1);
            let Some(hash) = read(&mut data, &key).and_then(|entry| entry.value.as_object_mut())
            else {
                return Ok(json!(0));
            };
            let removed = fields
                .iter()
                .filter(|field| hash.remove(field.as_str()).is_some())
                .count();
            json!(removed)
        }
        "HLEN" => json!(as_hash(read(&mut data, &key(args, 1))).map_or(0, |hash| hash.len())),
        "HEXISTS" => {
            let field = args.get(2).and_then(Value::as_str).unwrap_or("").to_owned();
            let key = key(args, 1);
            as_hash(read(&mut data, &key))
                .map_or(json!(0), |hash| json!(i64::from(hash.contains_key(&field))))
        }
        "SADD" => {
            let entry = data.entry(key(args, 1)).or_insert_with(|| Entry {
                value: json!([]),
                expires: None,
            });
            let set = entry.value.as_array_mut().ok_or("ERR value is not a set")?;
            let mut added = 0;
            for item in &args[2..] {
                if !set.contains(item) {
                    set.push(item.clone());
                    added += 1;
                }
            }
            json!(added)
        }
        "SREM" => {
            let members: Vec<String> = args[2..]
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let key = key(args, 1);
            let Some(set) = read(&mut data, &key).and_then(|entry| entry.value.as_array_mut())
            else {
                return Ok(json!(0));
            };
            let mut removed = 0;
            set.retain(|item| {
                let keep = match item.as_str() {
                    Some(text) => !members.iter().any(|member| member == text),
                    None => true,
                };
                if !keep {
                    removed += 1;
                }
                keep
            });
            json!(removed)
        }
        "SMEMBERS" => read(&mut data, &key(args, 1))
            .and_then(|entry| entry.value.as_array().cloned())
            .map_or(Value::Array(vec![]), Value::Array),
        "SCARD" => json!(as_set(read(&mut data, &key(args, 1))).map_or(0, |list| list.len())),
        "SISMEMBER" => {
            let member = arg(args, 2);
            let key = key(args, 1);
            match read(&mut data, &key).and_then(|entry| entry.value.as_array()) {
                Some(set) => json!(i64::from(set.contains(&member))),
                None => json!(0),
            }
        }
        "ZADD" => {
            let entry = data.entry(key(args, 1)).or_insert_with(|| Entry {
                value: json!({}),
                expires: None,
            });
            let scores = entry
                .value
                .as_object_mut()
                .ok_or("ERR value is not a sorted set")?;
            let mut index = 2;
            while index + 1 < args.len() {
                scores.insert(
                    args[index + 1].as_str().unwrap_or("").to_owned(),
                    args[index].clone(),
                );
                index += 2;
            }
            json!(scores.len())
        }
        "ZSCORE" => as_hash(read(&mut data, &key(args, 1)))
            .ok()
            .and_then(|scores| {
                scores
                    .get(args.get(2).and_then(Value::as_str).unwrap_or(""))
                    .cloned()
            })
            .unwrap_or(Value::Null),
        "ZREM" => {
            let members: Vec<String> = args[2..]
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let key = key(args, 1);
            let Some(scores) = read(&mut data, &key).and_then(|entry| entry.value.as_object_mut())
            else {
                return Ok(json!(0));
            };
            let removed = members
                .iter()
                .filter(|member| scores.remove(member.as_str()).is_some())
                .count();
            json!(removed)
        }
        "ZCARD" => json!(as_hash(read(&mut data, &key(args, 1))).map_or(0, |hash| hash.len())),
        "ZRANGE" => {
            let key = key(args, 1);
            if read(&mut data, &key).is_none() {
                return Ok(Value::Array(vec![]));
            }
            let with_scores = args.iter().any(|item| {
                item.as_str()
                    .is_some_and(|text| text.eq_ignore_ascii_case("WITHSCORES"))
            });
            let bounds = range_bounds(
                as_hash(read(&mut data, &key)).map_or(0, |hash| hash.len()),
                arg(args, 2),
                arg(args, 3),
            );
            let scores = as_hash(read(&mut data, &key))?;
            let mut ordered: Vec<(String, Value)> = scores
                .iter()
                .map(|(member, score)| (member.clone(), score.clone()))
                .collect();
            ordered.sort_by(|left, right| {
                left.1
                    .as_f64()
                    .unwrap_or(0.0)
                    .partial_cmp(&right.1.as_f64().unwrap_or(0.0))
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            if with_scores {
                Value::Array(
                    ordered[bounds.0..bounds.1]
                        .iter()
                        .flat_map(|(member, score)| [json!(member), score.clone()])
                        .collect(),
                )
            } else {
                Value::Array(
                    ordered[bounds.0..bounds.1]
                        .iter()
                        .map(|(member, _)| json!(member))
                        .collect(),
                )
            }
        }
        _ => return Err(format!("ERR unknown command {name}")),
    };
    Ok(result)
}

fn matches(name: &str, pattern: &str) -> bool {
    // shortcut: supports '*' and '?' but not '[...]' classes or escapes;
    // upgrade if key patterns need the full glob syntax.
    let name = name.as_bytes();
    let pattern = pattern.as_bytes();
    let (mut n, mut p) = (0usize, 0usize);
    let (mut star, mut resume) = (None, 0usize);
    while n < name.len() {
        if p < pattern.len() && pattern[p] == b'*' {
            star = Some(p);
            resume = n;
            p += 1;
        } else if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == name[n]) {
            n += 1;
            p += 1;
        } else if let Some(at) = star {
            p = at + 1;
            resume += 1;
            n = resume;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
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
            Err(error) => json!({ "error": error }),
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
    let addr = std::env::var("WALSY_ADDR").unwrap_or_else(|_| DEFAULT_ADDR.to_owned());
    let listener = TcpListener::bind(&addr).await?;
    println!("walsy cache server on {addr}");
    let store: Store = Arc::new(Mutex::new(HashMap::new()));
    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(serve(stream, store.clone()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn range_bounds_clamps_inverted_and_out_of_range_windows() {
        let (length, start, stop) = (3usize, json!(1), json!(0));
        assert_eq!(range_bounds(length, start, stop), (0, 0));
        assert_eq!(range_bounds(3, json!(5), json!(-100)), (0, 0));
        assert_eq!(range_bounds(3, json!(0), json!(-1)), (0, 3));
        assert_eq!(range_bounds(0, json!(0), json!(-1)), (0, 0));
        assert_eq!(range_bounds(3, json!(-2), json!(9)), (1, 3));
    }

    #[test]
    fn matches_handles_wildcards_anywhere() {
        assert!(matches("user:1", "user:*"));
        assert!(matches("user:1", "*:1"));
        assert!(matches("user:1", "u*r:?"));
        assert!(matches("user:1", "*"));
        assert!(matches("*", "*?"));
        assert!(matches("user:1", "user:1"));
        assert!(!matches("user:1", "user:2"));
        assert!(!matches("user:1", "u?er:2"));
        assert!(!matches("user:1", "user:*2"));
    }
}
