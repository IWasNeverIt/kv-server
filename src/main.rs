mod cluster;
mod resp;

use std::collections::HashMap;
use std::io::{BufRead, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc};

use cluster::{ClusterHandle, Command, StateMachine};
use resp::{RespParser, RespValue};

const AOF_PATH: &str = "kv.aof";

// ── Data model ────────────────────────────────────────────────────────────────

struct Entry {
    value: String,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at.map(|t| Instant::now() >= t).unwrap_or(false)
    }
}

pub struct Store {
    data: HashMap<String, Entry>,
    channels: HashMap<String, broadcast::Sender<String>>,
}

// ── StateMachine implementation ───────────────────────────────────────────────
//
// In cluster mode committed log entries arrive here via the applier task.
// This is the single write path — process_command never mutates data directly
// for SET/DEL when a ClusterHandle is present.

impl StateMachine for Store {
    fn apply(&mut self, cmd: Command) {
        match cmd {
            Command::Set { key, value } => {
                self.data.insert(key, Entry { value, expires_at: None });
            }
            Command::Del { key } => {
                self.data.remove(&key);
            }
            Command::Noop => {}
        }
    }
}

type Db = Arc<Mutex<Store>>;

// ── Helpers ───────────────────────────────────────────────────────────────────

fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

// ── Persistence (standalone mode only) ───────────────────────────────────────

fn load_aof() -> HashMap<String, Entry> {
    let mut data: HashMap<String, Entry> = HashMap::new();
    let Ok(file) = std::fs::File::open(AOF_PATH) else { return data };
    for line in std::io::BufReader::new(file).lines().flatten() {
        let parts: Vec<&str> = line.splitn(3, '\t').collect();
        match parts.as_slice() {
            ["SET", key, value] => {
                data.insert(key.to_string(), Entry { value: value.to_string(), expires_at: None });
            }
            ["DEL", key] => { data.remove(*key); }
            ["EXPIRE", key, deadline_str] => {
                if let Ok(deadline) = deadline_str.parse::<u64>() {
                    let now = unix_now_secs();
                    if deadline <= now {
                        data.remove(*key);
                    } else if let Some(entry) = data.get_mut(*key) {
                        entry.expires_at =
                            Some(Instant::now() + Duration::from_secs(deadline - now));
                    }
                }
            }
            ["INCR", key] => {
                let e = data.entry(key.to_string()).or_insert_with(|| Entry {
                    value: "0".to_string(), expires_at: None,
                });
                if let Ok(n) = e.value.parse::<i64>() { e.value = (n + 1).to_string(); }
            }
            ["APPEND", key, suffix] => {
                let e = data.entry(key.to_string()).or_insert_with(|| Entry {
                    value: String::new(), expires_at: None,
                });
                e.value.push_str(suffix);
            }
            _ => {}
        }
    }
    data
}

fn append_aof(line: &str) {
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(AOF_PATH) {
        let _ = writeln!(f, "{}", line);
    }
}

// ── Entry point ───────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    let password = std::env::var("KV_PASSWORD").ok();

    let db: Db = Arc::new(Mutex::new(Store {
        data: load_aof(),
        channels: HashMap::new(),
    }));

    // ── Cluster mode (optional) ───────────────────────────────────────────────
    //
    // Set RAFT_NODE_ID to activate. Example for a 3-node cluster:
    //
    //   Node 1:
    //     RAFT_NODE_ID=1 RAFT_ADDR=127.0.0.1:7001 RAFT_CLIENT_PORT=6379
    //     RAFT_PEERS=2,127.0.0.1:7002;3,127.0.0.1:7003
    //
    //   Node 2:
    //     RAFT_NODE_ID=2 RAFT_ADDR=127.0.0.1:7002 RAFT_CLIENT_PORT=6380
    //     RAFT_PEERS=1,127.0.0.1:7001;3,127.0.0.1:7003
    //
    //   Node 3:
    //     RAFT_NODE_ID=3 RAFT_ADDR=127.0.0.1:7003 RAFT_CLIENT_PORT=6381
    //     RAFT_PEERS=1,127.0.0.1:7001;2,127.0.0.1:7002

    let cluster: Option<Arc<ClusterHandle>> =
        if std::env::var("RAFT_NODE_ID").is_ok() {
            let cfg = cluster::ClusterConfig::from_env()
                .expect("invalid cluster config — check RAFT_NODE_ID / RAFT_ADDR / RAFT_PEERS");
            println!("[cluster] starting node {} (raft port {})", cfg.node_id, cfg.raft_addr);
            Some(Arc::new(cluster::start_cluster(cfg, Arc::clone(&db)).await))
        } else {
            None
        };

    // ── Background TTL sweep (both modes) ────────────────────────────────────
    let db_sweep = Arc::clone(&db);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            db_sweep.lock().unwrap().data.retain(|_, e| !e.is_expired());
        }
    });

    let bind_addr = cluster
        .as_ref()
        .and_then(|_| {
            cluster::ClusterConfig::from_env()
                .map(|c| c.client_addr.to_string())
        })
        .unwrap_or_else(|| "127.0.0.1:6379".to_string());

    let listener = TcpListener::bind(&bind_addr).await.unwrap();
    println!("Listening on {}", bind_addr);

    loop {
        let (socket, addr) = listener.accept().await.unwrap();
        println!("New connection from {}", addr);
        let db = Arc::clone(&db);
        let pw = password.clone();
        let ch = cluster.clone();
        tokio::spawn(async move {
            handle_connection(socket, db, pw, ch).await;
        });
    }
}

// ── Per-connection handler ────────────────────────────────────────────────────

async fn handle_connection(
    socket: tokio::net::TcpStream,
    db: Db,
    password: Option<String>,
    cluster: Option<Arc<ClusterHandle>>,
) {
    let (reader, mut writer) = socket.into_split();
    let mut parser = RespParser::new(reader);
    let mut authenticated = password.is_none();

    let (sub_tx, mut sub_rx) = mpsc::unbounded_channel::<(String, String)>();
    let mut subscribed: Vec<String> = Vec::new();

    loop {
        if subscribed.is_empty() {
            let Some(value) = parser.read_value().await else { break };
            let responses = process_command(
                value, &db, &mut authenticated, &password,
                &sub_tx, &mut subscribed, cluster.as_deref(),
            ).await;
            for r in responses {
                if writer.write_all(&r.serialize()).await.is_err() { return; }
            }
        } else {
            tokio::select! {
                msg = sub_rx.recv() => {
                    let Some((channel, message)) = msg else { break };
                    let push = RespValue::Array(vec![
                        RespValue::BulkString("message".to_string()),
                        RespValue::BulkString(channel),
                        RespValue::BulkString(message),
                    ]);
                    if writer.write_all(&push.serialize()).await.is_err() { return; }
                }
                cmd = parser.read_value() => {
                    let Some(value) = cmd else { break };
                    let responses = process_command(
                        value, &db, &mut authenticated, &password,
                        &sub_tx, &mut subscribed, cluster.as_deref(),
                    ).await;
                    for r in responses {
                        if writer.write_all(&r.serialize()).await.is_err() { return; }
                    }
                }
            }
        }
    }
}

// ── Command dispatch ──────────────────────────────────────────────────────────
//
// In cluster mode, SET and DEL are submitted to Raft via ClusterHandle::propose
// and only applied to the store once committed by a quorum. All other commands
// (reads, EXPIRE, pub-sub) continue to operate against the local store.
//
// Followers reject writes with ERR MOVED — the client must reconnect to the
// leader. (A production implementation would proxy the write instead.)

async fn process_command(
    value: RespValue,
    db: &Db,
    authenticated: &mut bool,
    password: &Option<String>,
    sub_tx: &mpsc::UnboundedSender<(String, String)>,
    subscribed: &mut Vec<String>,
    cluster: Option<&ClusterHandle>,
) -> Vec<RespValue> {
    let args = match value {
        RespValue::Array(items) => items,
        _ => return vec![RespValue::Error("ERR expected array".to_string())],
    };

    let mut parts: Vec<String> = args
        .into_iter()
        .filter_map(|v| match v { RespValue::BulkString(s) => Some(s), _ => None })
        .collect();

    if parts.is_empty() {
        return vec![RespValue::Error("ERR empty command".to_string())];
    }

    parts[0] = parts[0].to_uppercase();
    let cmd = parts[0].as_str();

    if cmd == "AUTH" { return vec![cmd_auth(&parts, authenticated, password)]; }
    if !*authenticated {
        return vec![RespValue::Error("NOAUTH Authentication required".to_string())];
    }

    match cmd {
        // ── Writes: go through Raft in cluster mode ────────────────────────────
        "SET" if parts.len() >= 3 => {
            if let Some(ch) = cluster {
                if !ch.is_leader() {
                    return vec![RespValue::Error("ERR MOVED — connect to the leader".to_string())];
                }
                return match ch.propose(Command::Set {
                    key: parts[1].clone(), value: parts[2].clone(),
                }).await {
                    Ok(()) => vec![RespValue::SimpleString("OK".to_string())],
                    Err(e) => vec![RespValue::Error(format!("ERR {}", e))],
                };
            }
            // Standalone mode.
            db.lock().unwrap().data.insert(
                parts[1].clone(),
                Entry { value: parts[2].clone(), expires_at: None },
            );
            append_aof(&format!("SET\t{}\t{}", parts[1], parts[2]));
            vec![RespValue::SimpleString("OK".to_string())]
        }
        "DEL" if parts.len() >= 2 => {
            if let Some(ch) = cluster {
                if !ch.is_leader() {
                    return vec![RespValue::Error("ERR MOVED — connect to the leader".to_string())];
                }
                let mut count = 0i64;
                for key in &parts[1..] {
                    match ch.propose(Command::Del { key: key.clone() }).await {
                        Ok(()) => count += 1,
                        Err(e) => return vec![RespValue::Error(format!("ERR {}", e))],
                    }
                }
                return vec![RespValue::Integer(count)];
            }
            // Standalone mode.
            let count = {
                let mut store = db.lock().unwrap();
                parts[1..].iter().filter(|k| store.data.remove(k.as_str()).is_some()).count()
            };
            for k in &parts[1..] { append_aof(&format!("DEL\t{}", k)); }
            vec![RespValue::Integer(count as i64)]
        }

        // ── Reads and TTL: always local ───────────────────────────────────────
        "GET" if parts.len() >= 2 => {
            let mut store = db.lock().unwrap();
            let expired = store.data.get(&parts[1]).map(|e| e.is_expired()).unwrap_or(false);
            if expired { store.data.remove(&parts[1]); return vec![RespValue::Null]; }
            match store.data.get(&parts[1]) {
                Some(e) => vec![RespValue::BulkString(e.value.clone())],
                None    => vec![RespValue::Null],
            }
        }
        "INCR" if parts.len() >= 2 => {
            let result = {
                let mut store = db.lock().unwrap();
                let e = store.data.entry(parts[1].clone()).or_insert_with(|| Entry {
                    value: "0".to_string(), expires_at: None,
                });
                match e.value.parse::<i64>() {
                    Ok(n) => { e.value = (n + 1).to_string(); Ok(n + 1) }
                    Err(_) => Err(()),
                }
            };
            match result {
                Ok(n)  => { append_aof(&format!("INCR\t{}", parts[1])); vec![RespValue::Integer(n)] }
                Err(()) => vec![RespValue::Error("ERR value is not an integer or out of range".to_string())],
            }
        }
        "APPEND" if parts.len() >= 3 => {
            let new_len = {
                let mut store = db.lock().unwrap();
                let e = store.data.entry(parts[1].clone()).or_insert_with(|| Entry {
                    value: String::new(), expires_at: None,
                });
                e.value.push_str(&parts[2]);
                e.value.len()
            };
            append_aof(&format!("APPEND\t{}\t{}", parts[1], parts[2]));
            vec![RespValue::Integer(new_len as i64)]
        }
        "EXPIRE" if parts.len() >= 3 => {
            let Ok(secs) = parts[2].parse::<u64>() else {
                return vec![RespValue::Error("ERR value is not an integer".to_string())];
            };
            let result = {
                let mut store = db.lock().unwrap();
                match store.data.get_mut(&parts[1]) {
                    Some(entry) if !entry.is_expired() => {
                        let deadline = unix_now_secs() + secs;
                        entry.expires_at = Some(Instant::now() + Duration::from_secs(secs));
                        Ok(deadline)
                    }
                    _ => Err(()),
                }
            };
            match result {
                Ok(deadline) => {
                    append_aof(&format!("EXPIRE\t{}\t{}", parts[1], deadline));
                    vec![RespValue::Integer(1)]
                }
                Err(()) => vec![RespValue::Integer(0)],
            }
        }
        "TTL" if parts.len() >= 2 => {
            let store = db.lock().unwrap();
            match store.data.get(&parts[1]) {
                None => vec![RespValue::Integer(-2)],
                Some(entry) => {
                    if entry.is_expired() {
                        vec![RespValue::Integer(-2)]
                    } else if let Some(t) = entry.expires_at {
                        let rem = t.saturating_duration_since(Instant::now());
                        vec![RespValue::Integer(rem.as_secs() as i64)]
                    } else {
                        vec![RespValue::Integer(-1)]
                    }
                }
            }
        }
        "KEYS" if parts.len() >= 2 => {
            let store = db.lock().unwrap();
            let keys: Vec<RespValue> = store.data.iter()
                .filter(|(k, v)| !v.is_expired() && glob_match(&parts[1], k))
                .map(|(k, _)| RespValue::BulkString(k.clone()))
                .collect();
            vec![RespValue::Array(keys)]
        }
        "SCAN" if parts.len() >= 2 => {
            let cursor = parts[1].parse::<usize>().unwrap_or(0);
            let mut pattern = String::from("*");
            let mut count = 10usize;
            let mut i = 2;
            while i + 1 < parts.len() {
                match parts[i].to_uppercase().as_str() {
                    "MATCH" => pattern = parts[i + 1].clone(),
                    "COUNT" => count = parts[i + 1].parse().unwrap_or(10),
                    _ => {}
                }
                i += 2;
            }
            let mut all_keys: Vec<String> = {
                let store = db.lock().unwrap();
                store.data.iter()
                    .filter(|(k, v)| !v.is_expired() && glob_match(&pattern, k))
                    .map(|(k, _)| k.clone())
                    .collect()
            };
            all_keys.sort();
            let start = cursor.min(all_keys.len());
            let end   = (start + count).min(all_keys.len());
            let next  = if end >= all_keys.len() { 0 } else { end };
            let batch = all_keys[start..end].iter()
                .map(|k| RespValue::BulkString(k.clone()))
                .collect();
            vec![RespValue::Array(vec![
                RespValue::BulkString(next.to_string()),
                RespValue::Array(batch),
            ])]
        }

        // ── Pub-sub ───────────────────────────────────────────────────────────
        "PUBLISH" if parts.len() >= 3 => {
            let store = db.lock().unwrap();
            let n = store.channels.get(&parts[1])
                .map(|s| s.send(parts[2].clone()).unwrap_or(0))
                .unwrap_or(0);
            vec![RespValue::Integer(n as i64)]
        }
        "SUBSCRIBE" if parts.len() >= 2 => {
            let prev = subscribed.len();
            let mut receivers = Vec::new();
            {
                let mut store = db.lock().unwrap();
                for channel in &parts[1..] {
                    if subscribed.contains(channel) { continue; }
                    let sender = store.channels.entry(channel.clone())
                        .or_insert_with(|| broadcast::channel(256).0);
                    receivers.push((channel.clone(), sender.subscribe()));
                    subscribed.push(channel.clone());
                }
            }
            let mut responses = Vec::new();
            for (i, (channel, mut rx)) in receivers.into_iter().enumerate() {
                let tx = sub_tx.clone();
                let ch = channel.clone();
                tokio::spawn(async move {
                    while let Ok(msg) = rx.recv().await {
                        if tx.send((ch.clone(), msg)).is_err() { break; }
                    }
                });
                responses.push(RespValue::Array(vec![
                    RespValue::BulkString("subscribe".to_string()),
                    RespValue::BulkString(channel),
                    RespValue::Integer((prev + i + 1) as i64),
                ]));
            }
            responses
        }
        "UNSUBSCRIBE" => {
            let targets: Vec<String> = if parts.len() > 1 {
                parts[1..].to_vec()
            } else {
                subscribed.clone()
            };
            let mut responses = Vec::new();
            for channel in targets {
                subscribed.retain(|c| c != &channel);
                responses.push(RespValue::Array(vec![
                    RespValue::BulkString("unsubscribe".to_string()),
                    RespValue::BulkString(channel),
                    RespValue::Integer(subscribed.len() as i64),
                ]));
            }
            responses
        }

        // ── Misc ──────────────────────────────────────────────────────────────
        "PING"    => vec![RespValue::SimpleString("PONG".to_string())],
        "COMMAND" => vec![RespValue::SimpleString("OK".to_string())],
        _ => vec![RespValue::Error(format!("ERR unknown command '{}'", parts[0]))],
    }
}

fn cmd_auth(parts: &[String], authenticated: &mut bool, password: &Option<String>) -> RespValue {
    match (parts.get(1).map(|s| s.as_str()), password.as_deref()) {
        (Some(given), Some(required)) if given == required => {
            *authenticated = true;
            RespValue::SimpleString("OK".to_string())
        }
        (Some(_), Some(_)) =>
            RespValue::Error("WRONGPASS invalid username-password pair".to_string()),
        (_, None) =>
            RespValue::SimpleString("OK".to_string()),
        (None, _) =>
            RespValue::Error("ERR wrong number of arguments for 'auth' command".to_string()),
    }
}

fn glob_match(pattern: &str, text: &str) -> bool {
    fn inner(p: &[char], t: &[char]) -> bool {
        match (p, t) {
            ([], []) => true,
            ([], _)  => false,
            (['*', rest @ ..], t) => (0..=t.len()).any(|i| inner(rest, &t[i..])),
            (['?', rp @ ..], [_, rt @ ..]) => inner(rp, rt),
            ([c, rp @ ..], [d, rt @ ..]) if c == d => inner(rp, rt),
            _ => false,
        }
    }
    inner(&pattern.chars().collect::<Vec<_>>(), &text.chars().collect::<Vec<_>>())
}
