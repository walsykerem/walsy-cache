// In-memory walsy-protocol cache server with plain HTTP cache semantics.
//
// `POST /` keeps the command protocol: a JSON command array such as
// ["SET","k","v"] answers {"result": ...}, a batch such as [["GET","a"],["GET","b"]]
// answers one {"result": ...} per command. The REST face is `PUT/GET/HEAD/DELETE
// /k/{key}` with ETag, Last-Modified, Cache-Control and conditional requests.
// Connections are kept alive unless the client asks to close.
use std::collections::HashMap;
use std::net::SocketAddr;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[allow(dead_code)]
const DEFAULT_ADDR: &str = "127.0.0.1:8123";
const MAX_HEAD: usize = 64 * 1024;
const MAX_BODY: usize = 8 * 1024 * 1024;
const MAX_KEY: usize = 512;
const MAX_BATCH_COMMANDS: usize = 10_000;

struct Entry {
    value: Value,
    expires: Option<Instant>,
}

#[derive(Default)]
struct Metrics {
    hits: u64,
    misses: u64,
    stale: u64,
    not_modified: u64,
    evictions: u64,
    rate_limited: u64,
}

struct Meta {
    etag: String,
    modified: u64,
}

#[derive(Default)]
struct State {
    map: HashMap<String, Entry>,
    recency: HashMap<String, u64>,
    meta: HashMap<String, Meta>,
    tick: u64,
    metrics: Metrics,
}

// Command handlers inherited from the original fixture address the store as a map,
// so the state dereferences to one; only the REST face uses the extra bookkeeping.
impl Deref for State {
    type Target = HashMap<String, Entry>;

    fn deref(&self) -> &Self::Target {
        &self.map
    }
}

impl DerefMut for State {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.map
    }
}

struct Config {
    token: Option<String>,
    admin_token: Option<String>,
    rate_limit: u32,
    stale_window: Duration,
    max_entries: usize,
}

impl Config {
    #[allow(dead_code)]
    fn from_env() -> Self {
        Self {
            token: std::env::var("WALSY_TOKEN").ok(),
            admin_token: std::env::var("WALSY_ADMIN_TOKEN").ok(),
            rate_limit: std::env::var("WALSY_RATE_LIMIT")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(0),
            stale_window: Duration::from_millis(
                std::env::var("WALSY_STALE_WINDOW_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(0),
            ),
            // A finite default keeps one huge request from growing the store
            // without bound; set the variable to 0 for an unlimited fixture.
            max_entries: std::env::var("WALSY_MAX_ENTRIES")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(100_000),
        }
    }
}

type Store = Arc<Mutex<State>>;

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

// An expiry far in the future must fail as a bad request, not overflow `Instant`
// and take the connection task down with it.
fn deadline(duration: Duration) -> Result<Instant, String> {
    Instant::now()
        .checked_add(duration)
        .ok_or_else(|| "ERR invalid expire time".to_owned())
}

fn read<'a>(state: &'a mut State, name: &str) -> Option<&'a mut Entry> {
    let expired = state.map.get(name).is_some_and(|entry| !live(entry));
    if expired {
        state.map.remove(name);
        state.meta.remove(name);
        state.recency.remove(name);
    }
    state.map.get_mut(name)
}

fn forget(state: &mut State, name: &str) {
    state.meta.remove(name);
    state.recency.remove(name);
}

// Emptying a container removes the key, so an absent key and an emptied one
// answer alike.
fn drop_if_empty(state: &mut State, name: &str) {
    let empty = state.map.get(name).is_some_and(|entry| match &entry.value {
        Value::Array(items) => items.is_empty(),
        Value::Object(fields) => fields.is_empty(),
        _ => false,
    });
    if empty {
        state.map.remove(name);
        forget(state, name);
    }
}

// Keys written by a command, so the REST face can drop stale validators and
// recency. Reads and no-op lookups are absent; expiry paths invalidate in place.
fn mutation_keys(name: &str, args: &[Value]) -> Vec<String> {
    match name {
        "SET" | "SETNX" | "SETEX" | "GETSET" | "APPEND" | "INCR" | "DECR" | "INCRBY" | "DECRBY"
        | "LPUSH" | "RPUSH" | "LPOP" | "RPOP" | "HSET" | "HMSET" | "HDEL" | "SADD" | "SREM"
        | "ZADD" | "ZREM" | "EXPIRE" | "PERSIST" => vec![key(args, 1)],
        "MSET" => (1..args.len().saturating_sub(1))
            .step_by(2)
            .map(|i| key(args, i))
            .collect(),
        "DEL" => args
            .get(1..)
            .unwrap_or_default()
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        _ => Vec::new(),
    }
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

fn dispatch(store: &Store, args: &[Value], max_entries: usize) -> Result<Value, String> {
    let name = args
        .first()
        .and_then(Value::as_str)
        .ok_or("ERR missing command")?
        .to_uppercase();
    let mut data = store.lock().unwrap_or_else(|poison| poison.into_inner());
    let result = run_command(&mut data, &name, args);
    let keys = mutation_keys(&name, args);
    // A failed or no-op command must not drop a validator the REST face recorded;
    // only a command that actually changed a key invalidates its meta and recency.
    let wrote = match (name.as_str(), &result) {
        (_, Err(_)) => false,
        ("SETNX", Ok(value)) => value.as_i64() == Some(1),
        ("HDEL" | "SREM" | "ZREM" | "EXPIRE" | "PERSIST", Ok(value)) => {
            value.as_i64().unwrap_or(0) > 0
        }
        ("LPOP" | "RPOP", Ok(value)) => !value.is_null(),
        // A command that names keys in the write list is a write.
        _ => !keys.is_empty(),
    };
    // Every command-face write invalidates the cached validator and recency in
    // the same critical section that mutates the map, then restamps recency so
    // eviction still sees the key.
    if wrote {
        for touched in &keys {
            forget(&mut data, touched);
            if data.contains_key(touched) {
                touch(&mut data, touched);
            }
        }
    } else if matches!(
        name.as_str(),
        "GET" | "HGET" | "LLEN" | "HLEN" | "SCARD" | "ZCARD" | "TYPE" | "TTL"
    ) {
        // A read through the command face is a use for eviction too, so the
        // victim is the key nobody actually looked at.
        let touched = key(args, 1);
        if data.contains_key(&touched) {
            touch(&mut data, &touched);
        }
    }
    // Keep the entry cap even in the middle of a batch, so one huge request
    // cannot hold far more keys than the configured bound.
    evict(&mut data, max_entries);
    result
}

fn run_command(data: &mut State, name: &str, args: &[Value]) -> Result<Value, String> {
    let result = match name {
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
                let option = args[index].as_str().unwrap_or("").to_uppercase();
                match option.as_str() {
                    "EX" => {
                        let seconds = args
                            .get(index + 1)
                            .and_then(as_uint)
                            .ok_or("ERR syntax error")?;
                        expires = Some(deadline(Duration::from_secs(seconds))?);
                        index += 2;
                    }
                    "PX" => {
                        let millis = args
                            .get(index + 1)
                            .and_then(as_uint)
                            .ok_or("ERR syntax error")?;
                        expires = Some(deadline(Duration::from_millis(millis))?);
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
            let seconds = args.get(2).and_then(as_uint).ok_or("ERR syntax error")?;
            let expires = deadline(Duration::from_secs(seconds))?;
            data.insert(
                key(args, 1),
                Entry {
                    value: arg(args, 3),
                    expires: Some(expires),
                },
            );
            json!("OK")
        }
        "GET" => read(data, &key(args, 1))
            .map(|entry| string_of(entry))
            .transpose()?
            .map_or(Value::Null, |text| json!(text)),
        "GETSET" => {
            let name = key(args, 1);
            let previous = read(data, &name)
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
                    read(data, item.as_str().unwrap_or(""))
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
            let text = read(data, &key(args, 1))
                .map(|entry| string_of(entry))
                .transpose()?;
            json!(text.map_or(0, |text| text.len()))
        }
        "DEL" => {
            let mut removed = 0;
            for item in &args[1..] {
                let name = item.as_str().unwrap_or("");
                if data.remove(name).is_some() {
                    removed += 1;
                }
                forget(data, name);
            }
            json!(removed)
        }
        "EXISTS" => {
            let found = args[1..]
                .iter()
                .filter(|item| read(data, item.as_str().unwrap_or("")).is_some())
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
                // A non-numeric step is an error, not a silent zero increment.
                "INCRBY" => args
                    .get(2)
                    .and_then(as_int)
                    .ok_or("ERR value is not an integer")?,
                _ => -args
                    .get(2)
                    .and_then(as_int)
                    .ok_or("ERR value is not an integer")?,
            };
            let current = integer(read(data, &name).map(|entry| &*entry))?;
            let next = current
                .checked_add(delta)
                .ok_or("ERR increment or decrement would overflow")?;
            // `read` keeps the entry alive, so its expiry survives the rewrite.
            let expires = data.get(&name).and_then(|entry| entry.expires);
            data.insert(
                name,
                Entry {
                    value: json!(next),
                    expires,
                },
            );
            json!(next)
        }
        "EXPIRE" => {
            let name = key(args, 1);
            let seconds = args.get(2).and_then(as_uint).ok_or("ERR syntax error")?;
            let expires = deadline(Duration::from_secs(seconds))?;
            match read(data, &name) {
                Some(entry) => {
                    entry.expires = Some(expires);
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
                    data.map.remove(&name);
                    forget(data, &name);
                    json!(-2)
                }
            }
        }
        "PERSIST" => match read(data, &key(args, 1)) {
            Some(entry) => {
                let had = entry.expires.is_some();
                entry.expires = None;
                json!(i64::from(had))
            }
            None => json!(0),
        },
        "TYPE" => {
            let kind = match read(data, &key(args, 1)) {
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
            data.map.clear();
            data.meta.clear();
            data.recency.clear();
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
            for item in args.get(2..).unwrap_or_default() {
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
            let popped = read(data, &key)
                .and_then(|entry| entry.value.as_array_mut())
                .map(|list| {
                    let popped = if name == "LPOP" {
                        list.first().cloned()
                    } else {
                        list.pop()
                    };
                    if name == "LPOP" && popped.is_some() {
                        list.remove(0);
                    }
                    popped.unwrap_or(Value::Null)
                })
                .unwrap_or(Value::Null);
            drop_if_empty(data, &key);
            popped
        }
        "LLEN" => json!(read(data, &key(args, 1))
            .and_then(|entry| entry.value.as_array().map(Vec::len))
            .unwrap_or(0)),
        "LINDEX" => {
            let list = as_list(read(data, &key(args, 1)))?;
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
            let list = read(data, &key)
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
        "HGET" => as_hash(read(data, &key(args, 1)))
            .ok()
            .and_then(|hash| {
                hash.get(args.get(2).and_then(Value::as_str).unwrap_or(""))
                    .cloned()
            })
            .unwrap_or(Value::Null),
        "HMGET" => Value::Array(
            args.get(2..)
                .unwrap_or_default()
                .iter()
                .map(|field| {
                    as_hash(read(data, &key(args, 1)))
                        .ok()
                        .and_then(|hash| hash.get(field.as_str().unwrap_or("")).cloned())
                        .unwrap_or(Value::Null)
                })
                .collect(),
        ),
        "HGETALL" => as_hash(read(data, &key(args, 1))).map_or(Value::Object(Map::new()), |hash| {
            Value::Object(hash.clone())
        }),
        "HDEL" => {
            let fields: Vec<String> = args
                .get(2..)
                .unwrap_or_default()
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let key = key(args, 1);
            let Some(hash) = read(data, &key).and_then(|entry| entry.value.as_object_mut()) else {
                return Ok(json!(0));
            };
            let removed = fields
                .iter()
                .filter(|field| hash.remove(field.as_str()).is_some())
                .count();
            drop_if_empty(data, &key);
            json!(removed)
        }
        "HLEN" => json!(as_hash(read(data, &key(args, 1))).map_or(0, |hash| hash.len())),
        "HEXISTS" => {
            let field = args.get(2).and_then(Value::as_str).unwrap_or("").to_owned();
            let key = key(args, 1);
            as_hash(read(data, &key))
                .map_or(json!(0), |hash| json!(i64::from(hash.contains_key(&field))))
        }
        "SADD" => {
            let entry = data.entry(key(args, 1)).or_insert_with(|| Entry {
                value: json!([]),
                expires: None,
            });
            let set = entry.value.as_array_mut().ok_or("ERR value is not a set")?;
            let mut added = 0;
            for item in args.get(2..).unwrap_or_default() {
                if !set.contains(item) {
                    set.push(item.clone());
                    added += 1;
                }
            }
            json!(added)
        }
        "SREM" => {
            let members: Vec<String> = args
                .get(2..)
                .unwrap_or_default()
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let key = key(args, 1);
            let Some(set) = read(data, &key).and_then(|entry| entry.value.as_array_mut()) else {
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
            drop_if_empty(data, &key);
            json!(removed)
        }
        "SMEMBERS" => read(data, &key(args, 1))
            .and_then(|entry| entry.value.as_array().cloned())
            .map_or(Value::Array(vec![]), Value::Array),
        "SCARD" => json!(as_set(read(data, &key(args, 1))).map_or(0, |list| list.len())),
        "SISMEMBER" => {
            let member = arg(args, 2);
            let key = key(args, 1);
            match read(data, &key).and_then(|entry| entry.value.as_array()) {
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
        "ZSCORE" => as_hash(read(data, &key(args, 1)))
            .ok()
            .and_then(|scores| {
                scores
                    .get(args.get(2).and_then(Value::as_str).unwrap_or(""))
                    .cloned()
            })
            .unwrap_or(Value::Null),
        "ZREM" => {
            let members: Vec<String> = args
                .get(2..)
                .unwrap_or_default()
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect();
            let key = key(args, 1);
            let Some(scores) = read(data, &key).and_then(|entry| entry.value.as_object_mut())
            else {
                return Ok(json!(0));
            };
            let removed = members
                .iter()
                .filter(|member| scores.remove(member.as_str()).is_some())
                .count();
            drop_if_empty(data, &key);
            json!(removed)
        }
        "ZCARD" => json!(as_hash(read(data, &key(args, 1))).map_or(0, |hash| hash.len())),
        "ZRANGE" => {
            let key = key(args, 1);
            if read(data, &key).is_none() {
                return Ok(Value::Array(vec![]));
            }
            let with_scores = args.iter().any(|item| {
                item.as_str()
                    .is_some_and(|text| text.eq_ignore_ascii_case("WITHSCORES"))
            });
            let bounds = range_bounds(
                as_hash(read(data, &key)).map_or(0, |hash| hash.len()),
                arg(args, 2),
                arg(args, 3),
            );
            let scores = as_hash(read(data, &key))?;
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

fn run_batch(store: &Store, body: &Value, max_entries: usize) -> Value {
    let commands = body.as_array().cloned().unwrap_or_default();
    if commands.first().is_some_and(Value::is_array) {
        let entries = commands
            .iter()
            .map(|command| match command.as_array() {
                Some(args) => match dispatch(store, args, max_entries) {
                    Ok(result) => json!({ "result": result }),
                    Err(error) => json!({ "error": error }),
                },
                None => json!({ "error": "ERR invalid command" }),
            })
            .collect::<Vec<Value>>();
        json!({ "result": entries })
    } else {
        match dispatch(store, &commands, max_entries) {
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

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        304 => "Not Modified",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        412 => "Precondition Failed",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        431 => "Request Header Fields Too Large",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Unknown",
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let yoe = year - era * 400;
    let mp = if month > 2 { month - 3 } else { month + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + day as i64 - 1;
    era * 146_097 + (yoe * 365 + yoe / 4 - yoe / 100 + doy) - 719_468
}

fn http_date(secs: u64) -> String {
    const WEEK: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTH: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = (secs / 86_400) as i64;
    let clock = secs % 86_400;
    let (year, month, day) = civil_from_days(days);
    let week = WEEK[(days + 4).rem_euclid(7) as usize];
    format!(
        "{week}, {day:02} {} {year:04} {:02}:{:02}:{:02} GMT",
        MONTH[(month - 1) as usize],
        clock / 3_600,
        (clock % 3_600) / 60,
        clock % 60
    )
}

// RFC 9110 5.6.7: recipients accept IMF-fixdate, RFC 850 and asctime.
fn parse_http_date(text: &str) -> Option<i64> {
    const WEEK: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const WEEKDAY: [&str; 7] = [
        "Sunday",
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
    ];
    const MONTH: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    const MONTH_DAYS: [u32; 12] = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let digits = |text: &str, width: usize| {
        (text.len() == width && text.bytes().all(|byte| byte.is_ascii_digit()))
            .then(|| text.parse::<u64>().ok())
            .flatten()
    };
    let clock_seconds = |text: &str| {
        let mut parts = text.split(':');
        let hour = digits(parts.next()?, 2)?;
        let minute = digits(parts.next()?, 2)?;
        let second = digits(parts.next()?, 2)?;
        if parts.next().is_some() || hour > 23 || minute > 59 || second > 60 {
            return None;
        }
        Some(hour * 3_600 + minute * 60 + second)
    };
    let text = text.trim();
    let (weekday, day, month, year, seconds, long_weekday) =
        if let Some((weekday, rest)) = text.split_once(", ") {
            let fields: Vec<&str> = rest.split(' ').collect();
            match fields.as_slice() {
                // IMF-fixdate: 06 Nov 1994 08:49:37 GMT
                [day, month, year, clock, "GMT"] => (
                    weekday,
                    digits(day, 2)? as u32,
                    *month,
                    digits(year, 4)? as i64,
                    clock_seconds(clock)?,
                    false,
                ),
                // RFC 850: 06-Nov-94 08:49:37 GMT
                [date, clock, "GMT"] => {
                    let mut parts = date.split('-');
                    let day = digits(parts.next()?, 2)?;
                    let month = parts.next()?;
                    let short_year = digits(parts.next()?, 2)?;
                    if parts.next().is_some() {
                        return None;
                    }
                    let current_year = civil_from_days((now_secs() / 86_400) as i64).0;
                    let mut year = current_year / 100 * 100 + short_year as i64;
                    if year > current_year + 50 {
                        year -= 100;
                    }
                    (
                        weekday,
                        day as u32,
                        month,
                        year,
                        clock_seconds(clock)?,
                        true,
                    )
                }
                _ => return None,
            }
        } else {
            let fields: Vec<&str> = text.split(' ').collect();
            let (weekday, month, day, clock, year) = match fields.as_slice() {
                // asctime: Sun Nov 16 08:49:37 1994
                [weekday, month, day, clock, year] => (*weekday, *month, *day, *clock, *year),
                // asctime: Sun Nov  6 08:49:37 1994
                [weekday, month, "", day, clock, year] => (*weekday, *month, *day, *clock, *year),
                _ => return None,
            };
            (
                weekday,
                digits(day, 1 + usize::from(day.len() == 2))? as u32,
                month,
                digits(year, 4)? as i64,
                clock_seconds(clock)?,
                false,
            )
        };
    let month = MONTH.iter().position(|name| *name == month)? as u32 + 1;
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = if month == 2 && leap {
        29
    } else {
        MONTH_DAYS[month as usize - 1]
    };
    if year < 1900 || day == 0 || day > month_days {
        return None;
    }
    let days = days_from_civil(year, month, day);
    let expected = (days + 4).rem_euclid(7) as usize;
    if if long_weekday {
        WEEKDAY[expected]
    } else {
        WEEK[expected]
    } != weekday
    {
        return None;
    }
    days.checked_mul(86_400)?.checked_add(seconds as i64)
}

fn percent_encode(text: &str) -> String {
    let mut out = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let hex = bytes.get(index + 1..index + 3)?;
            let byte = u8::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok()?;
            out.push(byte);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

fn fnv(value: &Value, seed: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64 ^ seed;
    hash_value(value, &mut hash);
    hash
}

// Hashes the JSON tree directly so the ETag does not need a serialized copy.
fn hash_value(value: &Value, hash: &mut u64) {
    fn mix(bytes: &[u8], hash: &mut u64) {
        for byte in bytes {
            *hash ^= u64::from(*byte);
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    // Type tag plus length frames every scalar and element, so `1` and `"1"`,
    // `null` and `"null"`, `["a","b"]` and `["a,b"]` cannot share a digest.
    match value {
        Value::Null => {
            mix(b"N", hash);
        }
        Value::Bool(flag) => {
            mix(b"B", hash);
            mix(&[u8::from(*flag)], hash);
        }
        Value::Number(number) => {
            mix(b"D", hash);
            if let Some(n) = number.as_u64() {
                mix(b"U", hash);
                mix(&n.to_le_bytes(), hash);
            } else if let Some(n) = number.as_i64() {
                mix(b"I", hash);
                mix(&n.to_le_bytes(), hash);
            } else if let Some(n) = number.as_f64() {
                mix(b"F", hash);
                mix(&n.to_bits().to_le_bytes(), hash);
            } else {
                let text = number.to_string();
                mix(b"T", hash);
                mix(&(text.len() as u64).to_le_bytes(), hash);
                mix(text.as_bytes(), hash);
            }
        }
        Value::String(text) => {
            mix(b"S", hash);
            mix(&(text.len() as u64).to_le_bytes(), hash);
            mix(text.as_bytes(), hash);
        }
        Value::Array(items) => {
            mix(b"A", hash);
            mix(&(items.len() as u64).to_le_bytes(), hash);
            for item in items {
                hash_value(item, hash);
            }
        }
        Value::Object(fields) => {
            mix(b"O", hash);
            mix(&(fields.len() as u64).to_le_bytes(), hash);
            for (name, field) in fields {
                mix(&(name.len() as u64).to_le_bytes(), hash);
                mix(name.as_bytes(), hash);
                hash_value(field, hash);
            }
        }
    }
}

struct Request {
    method: String,
    path: String,
    query: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    keep_alive: bool,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(field, _)| *field == name)
            .map(|(_, value)| value.as_str())
    }

    fn param(&self, name: &str) -> Option<&str> {
        self.query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .find(|(field, _)| *field == name)
            .map(|(_, value)| value)
    }

    fn max_stale(&self) -> Option<u64> {
        for part in self.header("cache-control")?.split(',') {
            let part = part.trim();
            if part.eq_ignore_ascii_case("max-stale") {
                return Some(u64::MAX);
            }
            if let Some((name, value)) = part.split_once('=') {
                if name.trim().eq_ignore_ascii_case("max-stale") {
                    return value.trim().parse().ok();
                }
            }
        }
        None
    }
}

fn parse_request(head: &str, body: Vec<u8>) -> Option<Request> {
    // The caller folds CRLF to LF so a bare-LF request parses the same way.
    let mut lines = head.split('\n');
    let mut start = lines.next()?.split_whitespace();
    let method = start.next()?.to_owned();
    let mut target = start.next()?.to_owned();
    let version = start.next()?.to_owned();
    if start.next().is_some() {
        return None;
    }
    // RFC 9112 3.2.2: reduce absolute-form to origin-form before routing.
    if let Some(rest) = target
        .strip_prefix("http://")
        .or_else(|| target.strip_prefix("https://"))
    {
        let at = rest.find(['/', '?']).unwrap_or(rest.len());
        target = if at == rest.len() {
            "/".to_owned()
        } else {
            rest[at..].to_owned()
        };
    }
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (if path.is_empty() { "/" } else { path }, query),
        None => (target.as_str(), ""),
    };
    let mut headers: Vec<(String, String)> = Vec::new();
    for line in lines {
        // RFC 9112 5.2: a line starting with SP/HTAB is obs-fold, which must be
        // rejected rather than silently treated as a new field.
        if line.starts_with(' ') || line.starts_with('\t') {
            return None;
        }
        let (name, value) = line.split_once(':')?;
        let name = name.trim().to_ascii_lowercase();
        let value = value.trim();
        if name.is_empty() || name.bytes().any(|byte| byte.is_ascii_whitespace()) {
            return None;
        }
        // RFC 9110 5.2: list-based fields can be split across field lines;
        // combine them so every conditional/cache directive stays visible.
        if matches!(name.as_str(), "cache-control" | "if-match" | "if-none-match") {
            if let Some((_, previous)) = headers.iter_mut().find(|(field, _)| *field == name) {
                previous.push(',');
                previous.push_str(value);
                continue;
            }
        }
        headers.push((name, value.to_owned()));
    }
    let hosts = headers.iter().filter(|(name, _)| name == "host").count();
    // RFC 9112 3.2: HTTP/1.1 requires exactly one Host field.
    if hosts > 1 || (version.eq_ignore_ascii_case("HTTP/1.1") && hosts != 1) {
        return None;
    }
    // RFC 9110 7.6.1: Connection is a comma-separated token list.
    let connection: Vec<String> = headers
        .iter()
        .filter(|(name, _)| name == "connection")
        .flat_map(|(_, value)| value.split(','))
        .map(|token| token.trim().to_ascii_lowercase())
        .collect();
    let keep_alive = if connection.iter().any(|token| token == "close") {
        false
    } else if connection.iter().any(|token| token == "keep-alive") {
        true
    } else {
        !version.eq_ignore_ascii_case("HTTP/1.0")
    };
    Some(Request {
        method,
        path: path.to_owned(),
        query: query.to_owned(),
        headers,
        body,
        keep_alive,
    })
}

struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
    // Set for HEAD, where the body stays empty but Content-Length describes it.
    length: Option<usize>,
}

impl Response {
    fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
            length: None,
        }
    }

    fn json(status: u16, value: Value) -> Self {
        let mut response = Self::new(status);
        response.header("Content-Type", "application/json");
        response.body = value.to_string().into_bytes();
        response
    }

    fn header(&mut self, name: &str, value: &str) -> &mut Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }
}

fn render(response: &Response, keep_alive: bool) -> Vec<u8> {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\n",
        response.status,
        reason(response.status)
    );
    for (name, value) in &response.headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if !response
        .headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("date"))
    {
        head.push_str(&format!("Date: {}\r\n", http_date(now_secs())));
    }
    // RFC 9110 8.6: no Content-Length on 1xx or 204; on 304 it may only repeat the
    // selected representation's size, which this fixture never knows.
    if response.status >= 200 && !matches!(response.status, 204 | 304) {
        head.push_str(&format!(
            "Content-Length: {}\r\n",
            response.length.unwrap_or(response.body.len())
        ));
    }
    head.push_str(if keep_alive {
        "Connection: keep-alive\r\n"
    } else {
        "Connection: close\r\n"
    });
    head.push_str("\r\n");
    let mut bytes = head.into_bytes();
    bytes.extend_from_slice(&response.body);
    bytes
}

fn method_not_allowed(allowed: &str) -> Response {
    let mut response = Response::json(405, json!({ "error": "method not allowed" }));
    response.header("Allow", allowed);
    response
}

type Limiter = Arc<Mutex<HashMap<std::net::IpAddr, (Instant, u32)>>>;

// Length-independent comparison so a wrong token cannot be recovered byte by byte.
fn token_eq(given: &str, wanted: &str) -> bool {
    let (given, wanted) = (given.as_bytes(), wanted.as_bytes());
    if given.len() != wanted.len() {
        return false;
    }
    given
        .iter()
        .zip(wanted)
        .fold(0u8, |diff, (left, right)| diff | (left ^ right))
        == 0
}

fn limited(limiter: &Limiter, peer: Option<SocketAddr>, limit: u32) -> bool {
    if limit == 0 {
        return false;
    }
    let Some(peer) = peer else {
        return false;
    };
    let mut bucket = limiter.lock().unwrap_or_else(|poison| poison.into_inner());
    let now = Instant::now();
    let entry = bucket.entry(peer.ip()).or_insert((now, 0));
    if now.duration_since(entry.0) >= Duration::from_secs(1) {
        *entry = (now, 0);
    }
    entry.1 += 1;
    entry.1 > limit
}

fn touch(state: &mut State, name: &str) {
    state.tick += 1;
    let tick = state.tick;
    state.recency.insert(name.to_owned(), tick);
}

fn evict(state: &mut State, max_entries: usize) {
    if max_entries == 0 {
        return;
    }
    // Recency holds at most one tick per live key, so memory stays bounded no
    // matter how many hits arrive. One pass picks every victim at once instead
    // of rescanning the whole map per evicted key.
    if state.map.len() <= max_entries {
        return;
    }
    let excess = state.map.len() - max_entries;
    let mut victims: Vec<(u64, String)> = state
        .recency
        .iter()
        .filter(|(name, _)| state.map.contains_key(name.as_str()))
        .map(|(name, tick)| (*tick, name.clone()))
        .collect();
    let tracked = victims.len();
    if tracked < excess {
        // Keys written on the command face have no recency entry; any of them
        // is a valid victim once the tracked ones run out.
        victims.extend(
            state
                .map
                .keys()
                .filter(|name| !state.recency.contains_key(name.as_str()))
                .map(|name| (0, name.clone())),
        );
    }
    if victims.len() > excess {
        victims.select_nth_unstable_by_key(excess - 1, |(tick, _)| *tick);
        victims.truncate(excess);
    }
    for (_, victim) in &victims {
        state.map.remove(victim);
        state.meta.remove(victim);
        state.recency.remove(victim);
        state.metrics.evictions += 1;
    }
}

fn meta_for(state: &mut State, name: &str) -> Option<Meta> {
    // Cache hit: no clone of the value and no rehash, just the stored metadata.
    if let Some(meta) = state.meta.get(name) {
        return Some(Meta {
            etag: meta.etag.clone(),
            modified: meta.modified,
        });
    }
    let content = fnv(&state.map.get(name)?.value, 0);
    let meta = Meta {
        // Content-seeded only: identical bodies share a validator across reads.
        etag: format!("\"{:016x}\"", content),
        // 0 means "unknown": the command face never recorded a write time, so
        // Last-Modified and Age must be omitted rather than fabricated (RFC 9110 8.8.2.1).
        modified: 0,
    };
    state.meta.insert(
        name.to_owned(),
        Meta {
            etag: meta.etag.clone(),
            modified: meta.modified,
        },
    );
    Some(meta)
}

fn entity_tag(tag: &str) -> Option<(&str, bool)> {
    let (weak, opaque) = tag
        .strip_prefix("W/")
        .map_or((false, tag), |opaque| (true, opaque));
    let opaque = opaque.strip_prefix('"')?.strip_suffix('"')?;
    opaque
        .bytes()
        .all(|byte| byte == 0x21 || (0x23..=0x7e).contains(&byte) || byte >= 0x80)
        .then_some((opaque, weak))
}

fn etag_list_matches(list: &str, etag: &str, strong: bool) -> bool {
    let Some((ours, ours_weak)) = entity_tag(etag.trim()) else {
        return false;
    };
    if list.trim() == "*" {
        return true;
    }
    let matches = |member: &str| {
        entity_tag(member.trim())
            .is_some_and(|(opaque, weak)| opaque == ours && (!strong || (!weak && !ours_weak)))
    };
    let mut start = 0;
    let mut quoted = false;
    for (index, byte) in list.bytes().enumerate() {
        match byte {
            b'"' => quoted = !quoted,
            b',' if !quoted => {
                if matches(&list[start..index]) {
                    return true;
                }
                start = index + 1;
            }
            _ => {}
        }
    }
    !quoted && matches(&list[start..])
}

fn etag_matches(list: &str, etag: &str) -> bool {
    etag_list_matches(list, etag, false)
}

// RFC 9110 13.1.1: If-Match uses the strong comparison function, so a weak tag
// never matches and the write must fail instead of silently overwriting.
fn etag_strong_matches(list: &str, etag: &str) -> bool {
    etag_list_matches(list, etag, true)
}

fn command(store: &Store, request: &Request, config: &Config) -> Response {
    let Ok(body) = serde_json::from_slice::<Value>(&request.body) else {
        return Response::json(400, json!({ "error": "invalid json" }));
    };
    // Reject an oversized batch up front, before any command runs. A flat
    // command carries the same argument budget, so one huge argument list is
    // not a free pass around the cap.
    if let Some(commands) = body.as_array() {
        let batch = commands.first().is_some_and(Value::is_array);
        let arguments = if batch {
            commands.len()
        } else {
            commands.len().saturating_sub(1)
        };
        if arguments > MAX_BATCH_COMMANDS {
            return Response::json(400, json!({ "error": "ERR batch too large" }));
        }
    }
    let result = run_batch(store, &body, config.max_entries);
    Response::json(200, result)
}

fn metrics(store: &Store) -> Value {
    let state = store.lock().unwrap_or_else(|poison| poison.into_inner());
    let metrics = &state.metrics;
    let entries = state.map.values().filter(|entry| live(entry)).count();
    let ratio = |part: u64, whole: u64| {
        if whole == 0 {
            0.0
        } else {
            part as f64 / whole as f64
        }
    };
    json!({
        "hits": metrics.hits,
        "misses": metrics.misses,
        "stale": metrics.stale,
        "not_modified": metrics.not_modified,
        "evictions": metrics.evictions,
        "rate_limited": metrics.rate_limited,
        "entries": entries,
        "hit_ratio": ratio(metrics.hits, metrics.hits + metrics.misses),
    })
}

// RFC 9110 13.1.4: If-Unmodified-Since guards state-changing methods. An entry
// without a modification date is ignored rather than failed, because the
// precondition cannot be evaluated.
fn unmodified_ok(request: &Request, modified: u64) -> bool {
    match request
        .header("if-unmodified-since")
        .and_then(parse_http_date)
    {
        Some(at) => modified == 0 || i64::try_from(modified).is_ok_and(|modified| modified <= at),
        None => true,
    }
}

fn precondition_failed() -> Response {
    Response::json(412, json!({ "error": "precondition failed" }))
}

fn put(store: &Store, name: &str, request: &Request, config: &Config) -> Response {
    if let Some(kind) = request.header("content-type") {
        if !kind.to_ascii_lowercase().contains("application/json") {
            return Response::json(415, json!({ "error": "unsupported media type" }));
        }
    }
    let Ok(body) = serde_json::from_slice::<Value>(&request.body) else {
        return Response::json(400, json!({ "error": "invalid json" }));
    };
    let Some(value) = body.get("value").cloned() else {
        return Response::json(400, json!({ "error": "missing value" }));
    };
    let ttl_ms = match body.get("ttl_ms") {
        Some(raw) => match raw.as_u64() {
            Some(ms) => Some(ms),
            None => return Response::json(400, json!({ "error": "invalid ttl_ms" })),
        },
        None => None,
    };
    let mut state = store.lock().unwrap_or_else(|poison| poison.into_inner());
    let existing = state.map.get(name).is_some_and(live);
    if let Some(list) = request.header("if-match") {
        let current = meta_for(&mut state, name).filter(|_| existing);
        if !current.is_some_and(|meta| etag_strong_matches(list, &meta.etag)) {
            return precondition_failed();
        }
    }
    if let Some(list) = request.header("if-none-match") {
        let current = meta_for(&mut state, name).filter(|_| existing);
        if current.is_some_and(|meta| etag_matches(list, &meta.etag)) {
            return precondition_failed();
        }
    }
    // If-Match takes precedence over the date, so the date is only consulted alone.
    if request.header("if-match").is_none() && request.header("if-unmodified-since").is_some() {
        if let Some(meta) = meta_for(&mut state, name).filter(|_| existing) {
            if !unmodified_ok(request, meta.modified) {
                return precondition_failed();
            }
        }
    }
    let expires = match ttl_ms {
        Some(ms) => match deadline(Duration::from_millis(ms)) {
            Ok(at) => Some(at),
            Err(_) => return Response::json(400, json!({ "error": "invalid ttl_ms" })),
        },
        None => None,
    };
    // Content-seeded only: the same body always yields the same validator, so
    // If-None-Match revalidation stays correct across writes and reads.
    let content = fnv(&value, 0);
    let etag = format!("\"{:016x}\"", content);
    let modified = now_secs();
    state.map.insert(name.to_owned(), Entry { value, expires });
    state.meta.insert(
        name.to_owned(),
        Meta {
            etag: etag.clone(),
            modified,
        },
    );
    touch(&mut state, name);
    evict(&mut state, config.max_entries);
    drop(state);
    let max_age = ttl_ms.map_or(0, |ms| ms / 1000);
    let status = if existing { 200 } else { 201 };
    let mut response = Response::json(status, json!({ "ok": true }));
    if !existing {
        response.header("Location", &format!("/k/{}", percent_encode(name)));
    }
    response
        .header("ETag", &etag)
        .header("Last-Modified", &http_date(modified))
        .header("Cache-Control", &format!("max-age={max_age}"))
        .header("X-Cache", "MISS");
    response
}

fn read_rest(store: &Store, name: &str, request: &Request, config: &Config) -> Response {
    let now = Instant::now();
    let mut state = store.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some((value, expires)) = state
        .map
        .get(name)
        .map(|entry| (entry.value.clone(), entry.expires))
    else {
        state.metrics.misses += 1;
        let mut response = Response::json(404, json!({ "error": "not found" }));
        response
            .header("Cache-Control", "no-store")
            .header("X-Cache", "MISS");
        return response;
    };
    let fresh = expires.map_or(true, |at| at > now);
    if !fresh {
        // RFC 9111 5.2.1.2: max-stale is a whole number of seconds, so compare
        // durations rather than truncated seconds.
        let stale_for = expires.map(|at| now.duration_since(at));
        let stale_ok = expires.is_some_and(|at| {
            at.checked_add(config.stale_window)
                .is_some_and(|end| end > now)
        }) && config.stale_window > Duration::ZERO
            && request.max_stale().is_some_and(|max| {
                stale_for.is_some_and(|elapsed| elapsed <= Duration::from_secs(max))
            });
        if !stale_ok {
            state.map.remove(name);
            state.meta.remove(name);
            state.recency.remove(name);
            state.metrics.misses += 1;
            let mut response = Response::json(404, json!({ "error": "not found" }));
            response
                .header("Cache-Control", "no-store")
                .header("X-Cache", "MISS");
            return response;
        }
    }
    touch(&mut state, name);
    let Some(meta) = meta_for(&mut state, name) else {
        state.metrics.misses += 1;
        return Response::json(404, json!({ "error": "not found" }));
    };
    // RFC 9110 13.1.1: a false strong If-Match fails the request on any method.
    if let Some(list) = request.header("if-match") {
        if !etag_strong_matches(list, &meta.etag) {
            return precondition_failed();
        }
    } else if request.header("if-unmodified-since").is_some()
        && !unmodified_ok(request, meta.modified)
    {
        return precondition_failed();
    }
    let max_age = if fresh {
        expires.map_or(0, |at| {
            let rem = at.saturating_duration_since(now);
            rem.as_secs()
        })
    } else {
        0
    };
    let age = now_secs().saturating_sub(meta.modified);
    // If-None-Match takes precedence; a date is only consulted without it, and
    // only when the fixture actually knows when the entry was written.
    let conditional = match request.header("if-none-match") {
        Some(list) => etag_matches(list, &meta.etag),
        None => request
            .header("if-modified-since")
            .and_then(parse_http_date)
            .is_some_and(|at| {
                meta.modified != 0
                    && i64::try_from(meta.modified).is_ok_and(|modified| modified <= at)
            }),
    };
    if fresh {
        state.metrics.hits += 1;
    } else {
        state.metrics.stale += 1;
    }
    if conditional {
        state.metrics.not_modified += 1;
        let mut response = Response::new(304);
        response
            .header("ETag", &meta.etag)
            .header("Cache-Control", &format!("max-age={max_age}"))
            .header("X-Cache", "HIT");
        if meta.modified != 0 {
            response
                .header("Last-Modified", &http_date(meta.modified))
                .header("Age", &age.to_string());
        }
        return response;
    }
    let mut response = Response::new(200);
    response
        .header("ETag", &meta.etag)
        .header("Cache-Control", &format!("max-age={max_age}"))
        .header("X-Cache", if fresh { "HIT" } else { "STALE" });
    if meta.modified != 0 {
        response
            .header("Last-Modified", &http_date(meta.modified))
            .header("Age", &age.to_string());
    }
    drop(state);
    let text = value.to_string();
    response.header("Content-Type", "application/json");
    if request.method == "HEAD" {
        response.length = Some(text.len());
    } else {
        response.body = text.into_bytes();
    }
    response
}

fn delete(store: &Store, name: &str, request: &Request) -> Response {
    let mut state = store.lock().unwrap_or_else(|poison| poison.into_inner());
    // RFC 9110 13.2: preconditions apply to DELETE as well, so a stale client
    // cannot silently remove a newer write.
    let existing = state.map.get(name).is_some_and(live);
    // RFC 9110 13.2.1: an absent or expired key already yields 404, so every
    // precondition must be ignored before the method is applied.
    if existing {
        if let Some(list) = request.header("if-match") {
            let current = meta_for(&mut state, name);
            if !current.is_some_and(|meta| etag_strong_matches(list, &meta.etag)) {
                return precondition_failed();
            }
        } else if request.header("if-unmodified-since").is_some() {
            let current = meta_for(&mut state, name);
            if !current.is_some_and(|meta| unmodified_ok(request, meta.modified)) {
                return precondition_failed();
            }
        }
        // If-None-Match is false when the tag does not match, so any match means
        // the client is working from the current representation (RFC 9110 13.1.2).
        if let Some(list) = request.header("if-none-match") {
            let current = meta_for(&mut state, name);
            if current.is_some_and(|meta| etag_matches(list, &meta.etag)) {
                return precondition_failed();
            }
        }
    }
    let present = state.map.remove(name).is_some();
    state.meta.remove(name);
    state.recency.remove(name);
    let removed = existing && present;
    if removed {
        let mut response = Response::new(204);
        response.header("Cache-Control", "no-store");
        response
    } else {
        let mut response = Response::json(404, json!({ "error": "not found" }));
        response.header("Cache-Control", "no-store");
        response
    }
}

fn list_keys(store: &Store, request: &Request) -> Response {
    let prefix = request
        .param("prefix")
        .and_then(percent_decode)
        .unwrap_or_default();
    let limit = request
        .param("limit")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(100)
        .min(1_000);
    let state = store.lock().unwrap_or_else(|poison| poison.into_inner());
    let mut keys: Vec<&str> = state
        .map
        .iter()
        .filter(|(name, entry)| live(entry) && name.starts_with(&prefix))
        .map(|(name, _)| name.as_str())
        .collect();
    keys.sort_unstable();
    keys.truncate(limit);
    let mut response = Response::json(200, json!({ "keys": keys, "count": keys.len() }));
    response.header("Cache-Control", "no-store");
    response
}

fn health(store: &Store) -> Response {
    let state = store.lock().unwrap_or_else(|poison| poison.into_inner());
    let entries = state.map.values().filter(|entry| live(entry)).count();
    drop(state);
    let mut response = Response::json(200, json!({ "status": "ok", "entries": entries }));
    response.header("Cache-Control", "no-store");
    response
}

fn events(request: &Request) -> Response {
    let count = request
        .param("count")
        .and_then(|value| value.parse::<u32>().ok())
        .unwrap_or(1)
        .min(1_000);
    // EventSource reconnects with Last-Event-ID; resume after it instead of replaying.
    let start = request
        .header("last-event-id")
        .and_then(|value| value.trim().parse::<u32>().ok())
        .map_or(0, |last| last.saturating_add(1));
    let mut body = String::new();
    for index in start..count {
        body.push_str(&format!("id: {index}\ndata: {{\"n\":{index}}}\n\n"));
    }
    let mut response = Response::new(200);
    response
        .header("Content-Type", "text/event-stream")
        .header("Cache-Control", "no-store");
    response.body = body.into_bytes();
    response
}

fn error_route(code: u16) -> Response {
    const ALLOWED: [u16; 9] = [400, 401, 403, 404, 429, 500, 502, 503, 504];
    if !ALLOWED.contains(&code) {
        return Response::json(404, json!({ "error": "not found" }));
    }
    let mut response = Response::json(code, json!({ "error": reason(code) }));
    response.header("X-Cache", "MISS");
    response
}

fn unauthorized(config: &Config, request: &Request) -> bool {
    let bearer = |wanted: &str| {
        request.header("authorization").is_some_and(|value| {
            value.split_once(' ').is_some_and(|(scheme, given)| {
                scheme.eq_ignore_ascii_case("Bearer")
                    && token_eq(given.trim_start_matches(' '), wanted)
            })
        })
    };
    // The admin surface and the public metrics route share one payload, so the
    // admin token guards both whenever it is configured; without one the normal
    // token path keeps /metrics reachable.
    if request.path == "/admin/metrics" || request.path == "/metrics" {
        if let Some(admin) = &config.admin_token {
            return !bearer(admin);
        }
    }
    config.token.as_ref().is_some_and(|token| !bearer(token))
}

fn handle(store: &Store, config: &Config, request: &Request) -> Response {
    let path = request.path.as_str();
    if path == "/" || path == "/pipeline" {
        return if request.method == "POST" {
            command(store, request, config)
        } else {
            method_not_allowed("POST")
        };
    }
    if let Some(code) = path.strip_prefix("/error/") {
        return if matches!(request.method.as_str(), "GET" | "HEAD") {
            match code.parse() {
                Ok(code) => error_route(code),
                Err(_) => Response::json(404, json!({ "error": "not found" })),
            }
        } else {
            method_not_allowed("GET, HEAD")
        };
    }
    let metrics_call = path == "/metrics" || path == "/admin/metrics";
    if metrics_call {
        if !matches!(request.method.as_str(), "GET" | "HEAD") {
            return method_not_allowed("GET, HEAD");
        }
        let mut response = Response::json(200, metrics(store));
        response.header("Cache-Control", "no-store");
        return response;
    }
    if path == "/keys" {
        return if matches!(request.method.as_str(), "GET" | "HEAD") {
            list_keys(store, request)
        } else {
            method_not_allowed("GET, HEAD")
        };
    }
    if path == "/health" {
        return if matches!(request.method.as_str(), "GET" | "HEAD") {
            health(store)
        } else {
            method_not_allowed("GET, HEAD")
        };
    }
    if path == "/events" {
        return if matches!(request.method.as_str(), "GET" | "HEAD") {
            events(request)
        } else {
            method_not_allowed("GET, HEAD")
        };
    }
    if let Some(raw) = path.strip_prefix("/k/") {
        let Some(name) = percent_decode(raw) else {
            return Response::json(400, json!({ "error": "invalid key" }));
        };
        if name.is_empty() || name.len() > MAX_KEY || name == "." || name == ".." {
            return Response::json(400, json!({ "error": "invalid key" }));
        }
        return match request.method.as_str() {
            "GET" | "HEAD" => read_rest(store, &name, request, config),
            "PUT" => put(store, &name, request, config),
            "DELETE" => delete(store, &name, request),
            _ => method_not_allowed("GET, HEAD, PUT, DELETE"),
        };
    }
    Response::json(404, json!({ "error": "not found" }))
}

async fn read_into(stream: &mut TcpStream, buffer: &mut Vec<u8>, idle: Duration) -> bool {
    let mut chunk = [0u8; 4096];
    match tokio::time::timeout(idle, stream.read(&mut chunk)).await {
        Ok(Ok(count)) if count > 0 => {
            buffer.extend_from_slice(&chunk[..count]);
            true
        }
        _ => false,
    }
}

async fn reject(stream: &mut TcpStream, response: &Response) {
    let response = render(response, false);
    let _ = stream.write_all(&response).await;
}

enum Chunked {
    Done { consumed: usize, body: Vec<u8> },
    NeedMore,
    TooLarge,
    Bad,
}

// RFC 9112 7.1: decode a chunked body that starts at `buffer`. The decoder keeps
// its cursor and body across reads, so an 8 MB upload is linear, not quadratic.
struct ChunkedDecoder {
    pos: usize,
    body: Vec<u8>,
}

impl ChunkedDecoder {
    fn new() -> Self {
        Self {
            pos: 0,
            body: Vec::new(),
        }
    }

    fn feed(&mut self, buffer: &[u8]) -> Chunked {
        loop {
            let Some(line_end) = find(&buffer[self.pos..], b"\r\n") else {
                return if buffer.len() - self.pos > MAX_HEAD {
                    Chunked::Bad
                } else {
                    Chunked::NeedMore
                };
            };
            let line = &buffer[self.pos..self.pos + line_end];
            let size_part = line
                .iter()
                .position(|&byte| byte == b';')
                .map_or(line, |index| &line[..index]);
            let size = match parse_chunk_size(size_part) {
                Some(size) => size,
                None => return Chunked::Bad,
            };
            if size == 0 {
                // Trailer section: fields until an empty line, ignored.
                self.pos += line_end + 2;
                loop {
                    let Some(trailer_end) = find(&buffer[self.pos..], b"\r\n") else {
                        return if buffer.len() - self.pos > MAX_HEAD {
                            Chunked::Bad
                        } else {
                            Chunked::NeedMore
                        };
                    };
                    self.pos += trailer_end + 2;
                    if trailer_end == 0 {
                        return Chunked::Done {
                            consumed: self.pos,
                            body: std::mem::take(&mut self.body),
                        };
                    }
                }
            }
            if self.body.len().saturating_add(size) > MAX_BODY {
                return Chunked::TooLarge;
            }
            let data_start = self.pos + line_end + 2;
            let end = data_start + size;
            if buffer.len() < end + 2 {
                return Chunked::NeedMore;
            }
            self.body.extend_from_slice(&buffer[data_start..end]);
            if &buffer[end..end + 2] != b"\r\n" {
                return Chunked::Bad;
            }
            self.pos = end + 2;
        }
    }
}

fn parse_chunk_size(digits: &[u8]) -> Option<usize> {
    if digits.is_empty() {
        return None;
    }
    let mut size: usize = 0;
    for &byte in digits {
        let digit = match byte {
            b'0'..=b'9' => usize::from(byte - b'0'),
            b'a'..=b'f' => usize::from(byte - b'a') + 10,
            b'A'..=b'F' => usize::from(byte - b'A') + 10,
            _ => return None,
        };
        size = size.checked_mul(16)?.checked_add(digit)?;
    }
    Some(size)
}

async fn serve(mut stream: TcpStream, store: Store, config: Arc<Config>, limiter: Limiter) {
    let peer = stream.peer_addr().ok();
    let mut buffer: Vec<u8> = Vec::new();
    loop {
        let head_end = loop {
            if let Some(index) = find(&buffer, b"\r\n\r\n") {
                break (index, 4);
            }
            // RFC 9112 2.2: accept a bare LF as the line terminator for robustness.
            if let Some(index) = find(&buffer, b"\n\n") {
                break (index, 2);
            }
            if buffer.len() > MAX_HEAD {
                let mut response =
                    Response::json(431, json!({ "error": "request header fields too large" }));
                response.header("Cache-Control", "no-store");
                return reject(&mut stream, &response).await;
            }
            if !read_into(&mut stream, &mut buffer, Duration::from_secs(30)).await {
                return;
            }
        };
        let (head_end, terminator) = head_end;
        let head = String::from_utf8_lossy(&buffer[..head_end]).replace("\r\n", "\n");
        let mut length = 0usize;
        let mut declared = 0usize;
        let mut invalid = false;
        let mut too_large = false;
        let mut transfer: Vec<String> = Vec::new();
        let mut has_transfer = false;
        for line in head.split('\n').skip(1) {
            // RFC 9112 5.2: obs-fold is rejected instead of folded into a field.
            if line.starts_with(' ') || line.starts_with('\t') {
                invalid = true;
                continue;
            }
            let Some((name, value)) = line.split_once(':') else {
                invalid = true;
                continue;
            };
            let name = name.trim();
            if name.eq_ignore_ascii_case("transfer-encoding") {
                has_transfer = true;
                // RFC 9112 6.1: Transfer-Encoding is a comma-separated token list.
                transfer.extend(
                    value
                        .split(',')
                        .map(|token| token.trim().to_ascii_lowercase()),
                );
            }
            if name.eq_ignore_ascii_case("content-length") {
                declared += 1;
                match value.trim().parse::<usize>() {
                    Ok(parsed) if parsed <= MAX_BODY => length = parsed,
                    Ok(_) => too_large = true,
                    Err(_) => invalid = true,
                }
            }
        }
        // RFC 9112 6.3: Transfer-Encoding beside Content-Length is ambiguous, and
        // only a lone `chunked` coding is understood; every other framing is
        // rejected with the connection closed instead of guessed.
        let chunked = has_transfer && transfer.len() == 1 && transfer[0] == "chunked";
        if invalid || declared > 1 || (has_transfer && (declared > 0 || !chunked)) {
            let mut response = Response::json(400, json!({ "error": "bad request" }));
            response.header("Cache-Control", "no-store");
            return reject(&mut stream, &response).await;
        }
        if too_large {
            let mut response = Response::json(413, json!({ "error": "payload too large" }));
            response.header("Cache-Control", "no-store");
            return reject(&mut stream, &response).await;
        }
        // Validate the head before the body so a rejected request never buffers
        // up to the body cap (RFC 9110 15.5.2).
        let Some(early) = parse_request(&head, Vec::new()) else {
            let mut response = Response::json(400, json!({ "error": "bad request" }));
            response.header("Cache-Control", "no-store");
            return reject(&mut stream, &response).await;
        };
        // Rate limiting and auth run before the body is read, so they cannot be
        // bypassed by an unauthenticated or throttled caller.
        if limited(&limiter, peer, config.rate_limit) {
            store
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .metrics
                .rate_limited += 1;
            let mut response = Response::json(429, json!({ "error": "too many requests" }));
            response.header("Retry-After", "1");
            return reject(&mut stream, &response).await;
        }
        if unauthorized(&config, &early) {
            let mut response = Response::json(401, json!({ "error": "unauthorized" }));
            response.header("WWW-Authenticate", "Bearer");
            return reject(&mut stream, &response).await;
        }
        let body_start = head_end + terminator;
        let body = if chunked {
            let mut decoder = ChunkedDecoder::new();
            loop {
                match decoder.feed(&buffer[body_start..]) {
                    Chunked::Done { consumed, body } => {
                        buffer.drain(..body_start + consumed);
                        break body;
                    }
                    Chunked::NeedMore => {
                        // Nothing valid can grow past the cap plus one head's worth
                        // of framing; stop buffering instead of trusting the peer.
                        if buffer.len() - body_start > MAX_BODY + MAX_HEAD {
                            let mut response =
                                Response::json(400, json!({ "error": "bad request" }));
                            response.header("Cache-Control", "no-store");
                            return reject(&mut stream, &response).await;
                        }
                        if !read_into(&mut stream, &mut buffer, Duration::from_secs(30)).await {
                            // Premature EOF is a framing error, not a silent drop.
                            let mut response =
                                Response::json(400, json!({ "error": "bad request" }));
                            response.header("Cache-Control", "no-store");
                            return reject(&mut stream, &response).await;
                        }
                    }
                    Chunked::TooLarge => {
                        let mut response =
                            Response::json(413, json!({ "error": "payload too large" }));
                        response.header("Cache-Control", "no-store");
                        return reject(&mut stream, &response).await;
                    }
                    Chunked::Bad => {
                        let mut response = Response::json(400, json!({ "error": "bad request" }));
                        response.header("Cache-Control", "no-store");
                        return reject(&mut stream, &response).await;
                    }
                }
            }
        } else {
            while buffer.len() < body_start + length {
                if !read_into(&mut stream, &mut buffer, Duration::from_secs(30)).await {
                    let mut response = Response::json(400, json!({ "error": "bad request" }));
                    response.header("Cache-Control", "no-store");
                    return reject(&mut stream, &response).await;
                }
            }
            let body = buffer[body_start..body_start + length].to_vec();
            buffer.drain(..body_start + length);
            body
        };
        let Some(request) = parse_request(&head, body) else {
            let mut response = Response::json(400, json!({ "error": "bad request" }));
            response.header("Cache-Control", "no-store");
            return reject(&mut stream, &response).await;
        };
        let mut response = handle(&store, &config, &request);
        // RFC 9110 9.3.2: a HEAD response carries no content but keeps the length
        // the same request as GET would have produced.
        if request.method == "HEAD" {
            response.length = Some(response.length.unwrap_or(response.body.len()));
            response.body.clear();
        }
        if response.status >= 400
            && !response
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("cache-control"))
        {
            response.header("Cache-Control", "no-store");
        }
        let keep_alive = request.keep_alive;
        if stream
            .write_all(&render(&response, keep_alive))
            .await
            .is_err()
        {
            return;
        }
        if !keep_alive {
            return;
        }
    }
}

#[cfg(not(test))]
#[tokio::main]
async fn main() -> std::io::Result<()> {
    let addr = std::env::var("WALSY_ADDR").unwrap_or_else(|_| DEFAULT_ADDR.to_owned());
    let listener = TcpListener::bind(&addr).await?;
    println!("walsy cache server on {}", listener.local_addr()?);
    let store: Store = Arc::new(Mutex::new(State::default()));
    let config = Arc::new(Config::from_env());
    let limiter: Limiter = Arc::new(Mutex::new(HashMap::new()));
    loop {
        let (stream, _) = listener.accept().await?;
        tokio::spawn(serve(
            stream,
            store.clone(),
            config.clone(),
            limiter.clone(),
        ));
    }
}

#[cfg(test)]
mod harness {
    #![allow(dead_code)]
    // Shared fixture for the standalone suites that include this source.
    use super::*;

    pub struct Fixture {
        pub addr: SocketAddr,
    }

    impl Fixture {
        pub async fn start(config: Config) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let store: Store = Arc::new(Mutex::new(State::default()));
            let config = Arc::new(config);
            let limiter: Limiter = Arc::new(Mutex::new(HashMap::new()));
            tokio::spawn(async move {
                while let Ok((stream, _)) = listener.accept().await {
                    tokio::spawn(serve(
                        stream,
                        store.clone(),
                        config.clone(),
                        limiter.clone(),
                    ));
                }
            });
            Self { addr }
        }

        pub async fn plain() -> Self {
            Self::start(Config::tests()).await
        }

        pub async fn send(&self, raw: &str) -> String {
            let mut stream = TcpStream::connect(self.addr).await.unwrap();
            // A server that rejects an oversized head closes early; a broken pipe here
            // still leaves the response to read.
            let _ = stream.write_all(raw.as_bytes()).await;
            let mut out = Vec::new();
            let _ = stream.read_to_end(&mut out).await;
            String::from_utf8_lossy(&out).into_owned()
        }

        pub async fn get(&self, path: &str) -> String {
            self.send(&request("GET", path, &[], "")).await
        }

        pub async fn put(&self, path: &str, body: &str) -> String {
            self.send(&request("PUT", path, &[], body)).await
        }
    }

    impl Config {
        pub fn tests() -> Self {
            Self {
                token: None,
                admin_token: None,
                rate_limit: 0,
                stale_window: Duration::ZERO,
                max_entries: 0,
            }
        }
    }

    pub fn request(method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> String {
        let mut head = format!("{method} {path} HTTP/1.1\r\nHost: fixture\r\n");
        for (name, value) in headers {
            head.push_str(&format!("{name}: {value}\r\n"));
        }
        if !body.is_empty() {
            head.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        head.push_str("Connection: close\r\n\r\n");
        head.push_str(body);
        head
    }

    pub fn status(raw: &str) -> u16 {
        raw.split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap_or(0)
    }

    pub fn header<'a>(raw: &'a str, name: &str) -> Option<&'a str> {
        let head = raw.split("\r\n\r\n").next().unwrap_or(raw);
        head.split("\r\n")
            .filter_map(|line| line.split_once(':'))
            .find(|(field, _)| field.trim().eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
    }

    pub fn body(raw: &str) -> &str {
        raw.split("\r\n\r\n").nth(1).unwrap_or("")
    }

    pub fn json_body(raw: &str) -> Value {
        serde_json::from_str(body(raw)).unwrap_or(Value::Null)
    }
}

#[cfg(test)]
#[path = "tests_cache.rs"]
mod tests_cache;

#[cfg(test)]
#[path = "tests_wire.rs"]
mod tests_wire;

#[cfg(test)]
#[path = "tests_ops.rs"]
mod tests_ops;

#[cfg(test)]
#[path = "tests_concurrency.rs"]
mod tests_concurrency;

#[cfg(test)]
#[path = "tests_e2e_rest.rs"]
mod tests_e2e_rest;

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
    fn parse_http_date_accepts_all_three_formats() {
        let fixed = parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT").unwrap();
        assert_eq!(
            parse_http_date("Sunday, 06-Nov-94 08:49:37 GMT"),
            Some(fixed)
        );
        assert_eq!(parse_http_date("Sun Nov  6 08:49:37 1994"), Some(fixed));
        assert_eq!(parse_http_date("Thu, 01 Jan 1970 00:00:00 GMT"), Some(0));
        assert_eq!(
            parse_http_date("Mon, 01 Jan 1900 00:00:00 GMT"),
            Some(-2_208_988_800)
        );
        for invalid in [
            "Mon, 06 Nov 1994 08:49:37 GMT",
            "Sun, 31 Feb 1994 08:49:37 GMT",
            "Sun, 06 nov 1994 08:49:37 GMT",
            "Sun, 6 Nov 1994 08:49:37 GMT",
            "Sun, +6 Nov 1994 08:49:37 GMT",
        ] {
            assert_eq!(parse_http_date(invalid), None, "{invalid}");
        }
        assert_eq!(parse_http_date("not a date"), None);
    }

    #[test]
    fn entity_tag_lists_require_valid_quoted_tags() {
        let ours = "\"abc\"";
        assert!(etag_matches(ours, ours));
        assert!(etag_matches("W/\"abc\"", ours));
        assert!(etag_matches("\"x\", \"a,b\", \"abc\"", ours));
        assert!(etag_matches("\"x\", \"a,b\"", "\"a,b\""));
        assert!(etag_strong_matches("\"x\", \"abc\"", ours));
        assert!(!etag_strong_matches("W/\"abc\"", ours));
        assert!(!etag_matches("abc", ours));
        assert!(!etag_matches("W/abc", ours));
        assert!(!etag_matches("\"x\", *", "\"y\""));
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
