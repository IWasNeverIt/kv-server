mod resp;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use resp::{RespParser, RespValue};

struct Entry {
    value: String,
    expires_at: Option<Instant>,
}

impl Entry {
    fn is_expired(&self) -> bool {
        self.expires_at.map(|t| Instant::now() >= t).unwrap_or(false)
    }
}

type Db = Arc<Mutex<HashMap<String, Entry>>>;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    println!("Listening on port 6379");

    let db: Db = Arc::new(Mutex::new(HashMap::new()));

    // Background task: sweep expired keys every second
    let db_sweep = Arc::clone(&db);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            db_sweep
                .lock()
                .unwrap()
                .retain(|_, entry| !entry.is_expired());
        }
    });

    loop {
        let (socket, addr) = listener.accept().await.unwrap();
        println!("New connection from {}", addr);

        let db = Arc::clone(&db);
        tokio::spawn(async move {
            handle_connection(socket, db).await;
        });
    }
}

async fn handle_connection(socket: tokio::net::TcpStream, db: Db) {
    let (reader, mut writer) = socket.into_split();
    let mut parser = RespParser::new(reader);

    while let Some(value) = parser.read_value().await {
        let response = process_command(value, &db);
        let _ = writer.write_all(&response.serialize()).await;
    }
}

fn process_command(value: RespValue, db: &Db) -> RespValue {
    let args = match value {
        RespValue::Array(items) => items,
        _ => return RespValue::Error("ERR expected array".to_string()),
    };

    // Only the first arg (command name) is uppercased; keys and values are case-sensitive
    let mut parts: Vec<String> = args
        .into_iter()
        .filter_map(|v| match v {
            RespValue::BulkString(s) => Some(s),
            _ => None,
        })
        .collect();

    if parts.is_empty() {
        return RespValue::Error("ERR empty command".to_string());
    }

    parts[0] = parts[0].to_uppercase();

    match parts.iter().map(|s| s.as_str()).collect::<Vec<_>>().as_slice() {
        ["SET", key, value] => {
            db.lock().unwrap().insert(
                key.to_string(),
                Entry { value: value.to_string(), expires_at: None },
            );
            RespValue::SimpleString("OK".to_string())
        }
        ["GET", key] => {
            let key = key.to_string();
            let mut map = db.lock().unwrap();
            let expired = map.get(&key).map(|e| e.is_expired()).unwrap_or(false);
            if expired {
                map.remove(&key);
                return RespValue::Null;
            }
            match map.get(&key) {
                Some(entry) => RespValue::BulkString(entry.value.clone()),
                None => RespValue::Null,
            }
        }
        ["DEL", key] => {
            let removed = db.lock().unwrap().remove(*key).is_some();
            RespValue::Integer(if removed { 1 } else { 0 })
        }
        ["EXPIRE", key, secs] => {
            let Ok(secs) = secs.parse::<u64>() else {
                return RespValue::Error("ERR value is not an integer".to_string());
            };
            let mut map = db.lock().unwrap();
            match map.get_mut(*key) {
                Some(entry) if !entry.is_expired() => {
                    entry.expires_at = Some(Instant::now() + Duration::from_secs(secs));
                    RespValue::Integer(1)
                }
                _ => RespValue::Integer(0),
            }
        }
        ["TTL", key] => {
            let map = db.lock().unwrap();
            match map.get(*key) {
                None => RespValue::Integer(-2),
                Some(entry) => {
                    if entry.is_expired() {
                        RespValue::Integer(-2)
                    } else if let Some(t) = entry.expires_at {
                        let remaining = t.saturating_duration_since(Instant::now());
                        RespValue::Integer(remaining.as_secs() as i64)
                    } else {
                        RespValue::Integer(-1)
                    }
                }
            }
        }
        ["PING"] => RespValue::SimpleString("PONG".to_string()),
        ["COMMAND", ..] => RespValue::SimpleString("OK".to_string()),
        _ => RespValue::Error(format!(
            "ERR unknown command '{}'",
            parts.first().map(|s| s.as_str()).unwrap_or("")
        )),
    }
}
