use std::future::Future;
use std::pin::Pin;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::net::tcp::OwnedReadHalf;

#[derive(Debug)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(String),
    Null,
    Array(Vec<RespValue>),
}

impl RespValue {
    /// Serialize a RespValue into bytes to send back to the client.
    pub fn serialize(&self) -> Vec<u8> {
        match self {
            RespValue::SimpleString(s) => format!("+{}\r\n", s).into_bytes(),
            RespValue::Error(e) => format!("-{}\r\n", e).into_bytes(),
            RespValue::Integer(n) => format!(":{}\r\n", n).into_bytes(),
            RespValue::BulkString(s) => {
                format!("${}\r\n{}\r\n", s.len(), s).into_bytes()
            }
            RespValue::Null => b"$-1\r\n".to_vec(),
            RespValue::Array(items) => {
                let mut out = format!("*{}\r\n", items.len()).into_bytes();
                for item in items {
                    out.extend(item.serialize());
                }
                out
            }
        }
    }
}

pub struct RespParser {
    reader: BufReader<OwnedReadHalf>,
}

impl RespParser {
    pub fn new(reader: OwnedReadHalf) -> Self {
        Self {
            reader: BufReader::new(reader),
        }
    }

    /// Read and parse one complete RESP value from the stream.
    /// Returns None when the connection is closed.
    ///
    /// Returns a boxed future because this function is recursive (arrays call
    /// read_value for each element). Rust cannot size a recursive async future
    /// at compile time, so we heap-allocate it with Box::pin.
    pub fn read_value(&mut self) -> Pin<Box<dyn Future<Output = Option<RespValue>> + Send + '_>> {
        Box::pin(async move { self.read_value_inner().await })
    }

    async fn read_value_inner(&mut self) -> Option<RespValue> {
        let mut line = String::new();
        let bytes_read = self.reader.read_line(&mut line).await.ok()?;
        if bytes_read == 0 {
            return None; // connection closed
        }

        let line = line.trim_end_matches(|c| c == '\r' || c == '\n');

        match line.chars().next()? {
            '+' => Some(RespValue::SimpleString(line[1..].to_string())),
            '-' => Some(RespValue::Error(line[1..].to_string())),
            ':' => {
                let n = line[1..].parse::<i64>().ok()?;
                Some(RespValue::Integer(n))
            }
            '$' => {
                let len = line[1..].parse::<i64>().ok()?;
                if len == -1 {
                    return Some(RespValue::Null);
                }
                let len = len as usize;
                let mut buf = vec![0u8; len + 2]; // +2 for \r\n
                self.reader.read_exact(&mut buf).await.ok()?;
                let s = String::from_utf8(buf[..len].to_vec()).ok()?;
                Some(RespValue::BulkString(s))
            }
            '*' => {
                let count = line[1..].parse::<usize>().ok()?;
                let mut items = Vec::with_capacity(count);
                for _ in 0..count {
                    items.push(self.read_value().await?);
                }
                Some(RespValue::Array(items))
            }
            _ => Some(RespValue::Error(format!("unknown type byte: {}", line))),
        }
    }
}
