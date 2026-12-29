use crate::state::AppState;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, RwLock};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "value")]
pub enum RedisValue {
    String(String),
    List(VecDeque<String>),
    Hash(BTreeMap<String, String>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Entry {
    value: RedisValue,
    expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RedisKeyInfo {
    pub key: String,
    pub kind: String,
    pub ttl: i64,
    pub preview: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Option<String>),
    Array(Vec<RespValue>),
}

impl RespValue {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            RespValue::SimpleString(s) => format!("+{s}\r\n").into_bytes(),
            RespValue::Error(e) => format!("-{e}\r\n").into_bytes(),
            RespValue::Integer(n) => format!(":{n}\r\n").into_bytes(),
            RespValue::BulkString(None) => b"$-1\r\n".to_vec(),
            RespValue::BulkString(Some(s)) => format!("${}\r\n{}\r\n", s.len(), s).into_bytes(),
            RespValue::Array(items) => {
                let mut out = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    out.extend_from_slice(&item.encode());
                }
                out
            }
        }
    }
}

#[derive(Debug)]
pub struct RedisStore {
    snapshot_path: Option<PathBuf>,
    data: RwLock<BTreeMap<String, Entry>>,
}

impl RedisStore {
    pub fn new(snapshot_path: Option<PathBuf>) -> anyhow::Result<Self> {
        let mut initial = BTreeMap::new();
        if let Some(ref p) = snapshot_path {
            if p.exists() {
                if let Ok(raw) = fs::read_to_string(p) {
                    if let Ok(loaded) = serde_json::from_str::<BTreeMap<String, Entry>>(&raw) {
                        let now = Utc::now();
                        for (k, v) in loaded {
                            if v.expires_at.map(|e| e > now).unwrap_or(true) {
                                initial.insert(k, v);
                            }
                        }
                    }
                }
            }
        }
        Ok(Self {
            snapshot_path,
            data: RwLock::new(initial),
        })
    }

    pub async fn persist_snapshot(&self) -> anyhow::Result<()> {
        let Some(ref path) = self.snapshot_path else {
            return Ok(());
        };
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let guard = self.data.read().await;
        let json = serde_json::to_string_pretty(&*guard)?;
        fs::write(path, json)?;
        Ok(())
    }

    pub async fn sweep_expired(&self) {
        let now = Utc::now();
        let mut guard = self.data.write().await;
        guard.retain(|_, v| v.expires_at.map(|e| e > now).unwrap_or(true));
    }

    pub async fn list_keys_info(&self, pattern: &str) -> Vec<RedisKeyInfo> {
        let now = Utc::now();
        let guard = self.data.read().await;
        guard
            .iter()
            .filter(|(k, v)| {
                v.expires_at.map(|e| e > now).unwrap_or(true) && glob_match(pattern, k)
            })
            .map(|(k, v)| {
                let ttl = match v.expires_at {
                    None => -1,
                    Some(exp) => (exp - now).num_seconds().max(0),
                };
                let (kind, preview) = match &v.value {
                    RedisValue::String(s) => ("string".to_string(), s.chars().take(120).collect()),
                    RedisValue::List(l) => (
                        "list".to_string(),
                        format!(
                            "[{} items] {}",
                            l.len(),
                            l.iter().take(4).cloned().collect::<Vec<_>>().join(", ")
                        ),
                    ),
                    RedisValue::Hash(h) => (
                        "hash".to_string(),
                        format!(
                            "{{{} fields}} {}",
                            h.len(),
                            h.iter()
                                .take(3)
                                .map(|(fk, fv)| format!("{fk}={fv}"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        ),
                    ),
                };
                RedisKeyInfo {
                    key: k.clone(),
                    kind,
                    ttl,
                    preview,
                }
            })
            .collect()
    }

    pub async fn execute(&self, args: &[String]) -> (RespValue, bool) {
        if args.is_empty() {
            return (RespValue::Error("ERR empty command".into()), false);
        }
        let cmd = args[0].to_ascii_uppercase();
        let now = Utc::now();

        match cmd.as_str() {
            "PING" => {
                if args.len() >= 2 {
                    (RespValue::BulkString(Some(args[1].clone())), false)
                } else {
                    (RespValue::SimpleString("PONG".into()), false)
                }
            }
            "ECHO" => {
                if args.len() < 2 {
                    (
                        RespValue::Error("ERR wrong number of arguments for 'echo'".into()),
                        false,
                    )
                } else {
                    (RespValue::BulkString(Some(args[1].clone())), false)
                }
            }
            "QUIT" => (RespValue::SimpleString("OK".into()), true),
            "SELECT" => (RespValue::SimpleString("OK".into()), false),
            "INFO" => {
                let count = self.data.read().await.len();
                let info = format!(
                    "# Server\r\nredis_version:7.0.0-tinystack\r\n# Keyspace\r\ndb0:keys={count},expires=0\r\n"
                );
                (RespValue::BulkString(Some(info)), false)
            }
            "GET" => {
                if args.len() < 2 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'get'".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                if is_expired(guard.get(&args[1]), now) {
                    guard.remove(&args[1]);
                    return (RespValue::BulkString(None), false);
                }
                match guard.get(&args[1]).map(|e| &e.value) {
                    None => (RespValue::BulkString(None), false),
                    Some(RedisValue::String(s)) => (RespValue::BulkString(Some(s.clone())), false),
                    Some(_) => (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    ),
                }
            }
            "SET" => {
                if args.len() < 3 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'set'".into()),
                        false,
                    );
                }
                let key = &args[1];
                let val = &args[2];
                let mut expires_at: Option<DateTime<Utc>> = None;
                let mut nx = false;
                let mut xx = false;
                let mut i = 3;
                while i < args.len() {
                    match args[i].to_ascii_uppercase().as_str() {
                        "EX" => {
                            let Some(sec_s) = args.get(i + 1) else {
                                return (RespValue::Error("ERR syntax error".into()), false);
                            };
                            let Ok(secs) = sec_s.parse::<i64>() else {
                                return (
                                    RespValue::Error("ERR value is not an integer".into()),
                                    false,
                                );
                            };
                            expires_at = Some(now + Duration::seconds(secs));
                            i += 2;
                        }
                        "PX" => {
                            let Some(ms_s) = args.get(i + 1) else {
                                return (RespValue::Error("ERR syntax error".into()), false);
                            };
                            let Ok(ms) = ms_s.parse::<i64>() else {
                                return (
                                    RespValue::Error("ERR value is not an integer".into()),
                                    false,
                                );
                            };
                            expires_at = Some(now + Duration::milliseconds(ms));
                            i += 2;
                        }
                        "NX" => {
                            nx = true;
                            i += 1;
                        }
                        "XX" => {
                            xx = true;
                            i += 1;
                        }
                        _ => i += 1,
                    }
                }
                let mut guard = self.data.write().await;
                if is_expired(guard.get(key), now) {
                    guard.remove(key);
                }
                let exists = guard.contains_key(key);
                if (nx && exists) || (xx && !exists) {
                    return (RespValue::BulkString(None), false);
                }
                guard.insert(
                    key.clone(),
                    Entry {
                        value: RedisValue::String(val.clone()),
                        expires_at,
                    },
                );
                (RespValue::SimpleString("OK".into()), false)
            }
            "DEL" => {
                let mut guard = self.data.write().await;
                let mut removed = 0_i64;
                for k in args.iter().skip(1) {
                    if guard.remove(k).is_some() {
                        removed += 1;
                    }
                }
                (RespValue::Integer(removed), false)
            }
            "EXISTS" => {
                let mut guard = self.data.write().await;
                let mut found = 0_i64;
                for k in args.iter().skip(1) {
                    if is_expired(guard.get(k), now) {
                        guard.remove(k);
                    }
                    if guard.contains_key(k) {
                        found += 1;
                    }
                }
                (RespValue::Integer(found), false)
            }
            "EXPIRE" => {
                if args.len() < 3 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'expire'".into()),
                        false,
                    );
                }
                let Ok(secs) = args[2].parse::<i64>() else {
                    return (
                        RespValue::Error("ERR value is not an integer".into()),
                        false,
                    );
                };
                let mut guard = self.data.write().await;
                if let Some(entry) = guard.get_mut(&args[1]) {
                    entry.expires_at = Some(now + Duration::seconds(secs));
                    (RespValue::Integer(1), false)
                } else {
                    (RespValue::Integer(0), false)
                }
            }
            "TTL" => {
                if args.len() < 2 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'ttl'".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                if is_expired(guard.get(&args[1]), now) {
                    guard.remove(&args[1]);
                    return (RespValue::Integer(-2), false);
                }
                match guard.get(&args[1]) {
                    None => (RespValue::Integer(-2), false),
                    Some(e) => match e.expires_at {
                        None => (RespValue::Integer(-1), false),
                        Some(exp) => (RespValue::Integer((exp - now).num_seconds().max(0)), false),
                    },
                }
            }
            "INCR" | "DECR" => {
                if args.len() < 2 {
                    return (
                        RespValue::Error("ERR wrong number of arguments".into()),
                        false,
                    );
                }
                let delta: i64 = if cmd == "INCR" { 1 } else { -1 };
                let mut guard = self.data.write().await;
                if is_expired(guard.get(&args[1]), now) {
                    guard.remove(&args[1]);
                }
                let current =
                    match guard.get(&args[1]) {
                        None => 0_i64,
                        Some(Entry {
                            value: RedisValue::String(s),
                            ..
                        }) => match s.parse::<i64>() {
                            Ok(n) => n,
                            Err(_) => {
                                return (
                                    RespValue::Error(
                                        "ERR value is not an integer or out of range".into(),
                                    ),
                                    false,
                                )
                            }
                        },
                        Some(_) => return (
                            RespValue::Error(
                                "WRONGTYPE Operation against a key holding the wrong kind of value"
                                    .into(),
                            ),
                            false,
                        ),
                    };
                let next = current + delta;
                let exp = guard.get(&args[1]).and_then(|e| e.expires_at);
                guard.insert(
                    args[1].clone(),
                    Entry {
                        value: RedisValue::String(next.to_string()),
                        expires_at: exp,
                    },
                );
                (RespValue::Integer(next), false)
            }
            "MGET" => {
                let mut guard = self.data.write().await;
                let mut out = Vec::new();
                for k in args.iter().skip(1) {
                    if is_expired(guard.get(k), now) {
                        guard.remove(k);
                    }
                    match guard.get(k).map(|e| &e.value) {
                        Some(RedisValue::String(s)) => {
                            out.push(RespValue::BulkString(Some(s.clone())))
                        }
                        _ => out.push(RespValue::BulkString(None)),
                    }
                }
                (RespValue::Array(out), false)
            }
            "MSET" => {
                if args.len() < 3 || (args.len() - 1) % 2 != 0 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'mset'".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                for pair in args[1..].chunks(2) {
                    guard.insert(
                        pair[0].clone(),
                        Entry {
                            value: RedisValue::String(pair[1].clone()),
                            expires_at: None,
                        },
                    );
                }
                (RespValue::SimpleString("OK".into()), false)
            }
            "KEYS" => {
                let pat = args.get(1).map(String::as_str).unwrap_or("*");
                let guard = self.data.read().await;
                let matches = guard
                    .iter()
                    .filter(|(k, v)| {
                        v.expires_at.map(|e| e > now).unwrap_or(true) && glob_match(pat, k)
                    })
                    .map(|(k, _)| RespValue::BulkString(Some(k.clone())))
                    .collect();
                (RespValue::Array(matches), false)
            }
            "FLUSHDB" | "FLUSHALL" => {
                self.data.write().await.clear();
                (RespValue::SimpleString("OK".into()), false)
            }
            "LPUSH" | "RPUSH" => {
                if args.len() < 3 {
                    return (
                        RespValue::Error("ERR wrong number of arguments".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                if is_expired(guard.get(&args[1]), now) {
                    guard.remove(&args[1]);
                }
                let entry = guard.entry(args[1].clone()).or_insert_with(|| Entry {
                    value: RedisValue::List(VecDeque::new()),
                    expires_at: None,
                });
                let RedisValue::List(ref mut list) = entry.value else {
                    return (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    );
                };
                for v in &args[2..] {
                    if cmd == "LPUSH" {
                        list.push_front(v.clone());
                    } else {
                        list.push_back(v.clone());
                    }
                }
                (RespValue::Integer(list.len() as i64), false)
            }
            "LPOP" | "RPOP" => {
                if args.len() < 2 {
                    return (
                        RespValue::Error("ERR wrong number of arguments".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                if is_expired(guard.get(&args[1]), now) {
                    guard.remove(&args[1]);
                    return (RespValue::BulkString(None), false);
                }
                let Some(entry) = guard.get_mut(&args[1]) else {
                    return (RespValue::BulkString(None), false);
                };
                let RedisValue::List(ref mut list) = entry.value else {
                    return (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    );
                };
                let popped = if cmd == "LPOP" {
                    list.pop_front()
                } else {
                    list.pop_back()
                };
                (RespValue::BulkString(popped), false)
            }
            "LRANGE" => {
                if args.len() < 4 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'lrange'".into()),
                        false,
                    );
                }
                let Ok(start_raw) = args[2].parse::<i64>() else {
                    return (
                        RespValue::Error("ERR value is not an integer".into()),
                        false,
                    );
                };
                let Ok(stop_raw) = args[3].parse::<i64>() else {
                    return (
                        RespValue::Error("ERR value is not an integer".into()),
                        false,
                    );
                };
                let guard = self.data.read().await;
                let Some(entry) = guard.get(&args[1]) else {
                    return (RespValue::Array(vec![]), false);
                };
                let RedisValue::List(ref list) = entry.value else {
                    return (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    );
                };
                let len = list.len() as i64;
                if len == 0 {
                    return (RespValue::Array(vec![]), false);
                }
                let start = if start_raw < 0 {
                    (len + start_raw).max(0)
                } else {
                    start_raw
                };
                let stop = if stop_raw < 0 {
                    len + stop_raw
                } else {
                    stop_raw.min(len - 1)
                };
                if start > stop || start >= len {
                    return (RespValue::Array(vec![]), false);
                }
                let out = (start as usize..=stop as usize)
                    .filter_map(|i| list.get(i).cloned())
                    .map(|s| RespValue::BulkString(Some(s)))
                    .collect();
                (RespValue::Array(out), false)
            }
            "LLEN" => {
                if args.len() < 2 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'llen'".into()),
                        false,
                    );
                }
                let guard = self.data.read().await;
                match guard.get(&args[1]).map(|e| &e.value) {
                    None => (RespValue::Integer(0), false),
                    Some(RedisValue::List(l)) => (RespValue::Integer(l.len() as i64), false),
                    Some(_) => (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    ),
                }
            }
            "HSET" => {
                if args.len() < 4 || (args.len() - 2) % 2 != 0 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'hset'".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                if is_expired(guard.get(&args[1]), now) {
                    guard.remove(&args[1]);
                }
                let entry = guard.entry(args[1].clone()).or_insert_with(|| Entry {
                    value: RedisValue::Hash(BTreeMap::new()),
                    expires_at: None,
                });
                let RedisValue::Hash(ref mut map) = entry.value else {
                    return (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    );
                };
                let mut added = 0_i64;
                for pair in args[2..].chunks(2) {
                    if map.insert(pair[0].clone(), pair[1].clone()).is_none() {
                        added += 1;
                    }
                }
                (RespValue::Integer(added), false)
            }
            "HGET" => {
                if args.len() < 3 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'hget'".into()),
                        false,
                    );
                }
                let guard = self.data.read().await;
                match guard.get(&args[1]).map(|e| &e.value) {
                    None => (RespValue::BulkString(None), false),
                    Some(RedisValue::Hash(h)) => {
                        (RespValue::BulkString(h.get(&args[2]).cloned()), false)
                    }
                    Some(_) => (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    ),
                }
            }
            "HGETALL" => {
                if args.len() < 2 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'hgetall'".into()),
                        false,
                    );
                }
                let guard = self.data.read().await;
                match guard.get(&args[1]).map(|e| &e.value) {
                    None => (RespValue::Array(vec![]), false),
                    Some(RedisValue::Hash(h)) => {
                        let mut out = Vec::with_capacity(h.len() * 2);
                        for (k, v) in h {
                            out.push(RespValue::BulkString(Some(k.clone())));
                            out.push(RespValue::BulkString(Some(v.clone())));
                        }
                        (RespValue::Array(out), false)
                    }
                    Some(_) => (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    ),
                }
            }
            "HDEL" => {
                if args.len() < 3 {
                    return (
                        RespValue::Error("ERR wrong number of arguments for 'hdel'".into()),
                        false,
                    );
                }
                let mut guard = self.data.write().await;
                match guard.get_mut(&args[1]).map(|e| &mut e.value) {
                    None => (RespValue::Integer(0), false),
                    Some(RedisValue::Hash(h)) => {
                        let mut removed = 0_i64;
                        for f in &args[2..] {
                            if h.remove(f).is_some() {
                                removed += 1;
                            }
                        }
                        (RespValue::Integer(removed), false)
                    }
                    Some(_) => (
                        RespValue::Error(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .into(),
                        ),
                        false,
                    ),
                }
            }
            _ => (
                RespValue::Error(format!("ERR unknown command '{cmd}'")),
                false,
            ),
        }
    }
}

fn is_expired(entry: Option<&Entry>, now: DateTime<Utc>) -> bool {
    entry
        .and_then(|e| e.expires_at)
        .map(|exp| exp <= now)
        .unwrap_or(false)
}

fn glob_match(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let (mut star_idx, mut match_idx) = (None, 0);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(si) = star_idx {
            pi = si + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

async fn read_command<R: AsyncBufReadExt + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<Vec<String>>> {
    let mut first = String::new();
    let n = reader.read_line(&mut first).await?;
    if n == 0 {
        return Ok(None);
    }
    let line = first.trim_end_matches(['\r', '\n']);
    if line.is_empty() {
        return Ok(Some(vec![]));
    }
    if let Some(rest) = line.strip_prefix('*') {
        let count: usize = rest.parse().unwrap_or(0);
        let mut args = Vec::with_capacity(count);
        for _ in 0..count {
            let mut len_line = String::new();
            if reader.read_line(&mut len_line).await? == 0 {
                return Ok(None);
            }
            let len_str = len_line.trim_end_matches(['\r', '\n']);
            let Some(byte_len_s) = len_str.strip_prefix('$') else {
                return Ok(None);
            };
            let byte_len: usize = byte_len_s.parse().unwrap_or(0);
            let mut buf = vec![0u8; byte_len];
            reader.read_exact(&mut buf).await?;
            // Consume trailing \r\n
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).await?;
            args.push(String::from_utf8_lossy(&buf).to_string());
        }
        return Ok(Some(args));
    }

    // Inline command fallback (e.g. `PING\r\n`)
    let inline = line.split_whitespace().map(String::from).collect();
    Ok(Some(inline))
}

pub async fn serve(
    listener: TcpListener,
    state: Arc<AppState>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                let _ = state.redis.persist_snapshot().await;
                break;
            }
            res = listener.accept() => {
                let Ok((stream, _)) = res else { break; };
                let st = state.clone();
                tokio::spawn(async move {
                    let _ = handle_client(stream, st).await;
                });
            }
        }
    }
}

async fn handle_client(stream: TcpStream, state: Arc<AppState>) -> std::io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    while let Some(args) = read_command(&mut reader).await? {
        if args.is_empty() {
            continue;
        }
        state.inc_redis();
        let (resp, should_quit) = state.redis.execute(&args).await;
        write_half.write_all(&resp.encode()).await?;
        write_half.flush().await?;
        if should_quit {
            break;
        }
    }
    Ok(())
}
