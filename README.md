# kv-server

A Redis-compatible key-value store written in Rust. Accepts connections from any Redis client (`redis-cli`, any Redis library) over TCP on port 6379.

Built to understand how networked systems work at the protocol level — not as a wrapper around an existing library, but from scratch.

---

## Running it

```bash
cargo run
```

Then connect with the Redis CLI:

```bash
redis-cli -p 6379
```

---

## Supported commands

| Command | Example | Description |
|---|---|---|
| `SET key value` | `SET name Alice` | Store a string value |
| `GET key` | `GET name` | Retrieve a value, or nil if missing/expired |
| `DEL key` | `DEL name` | Delete a key, returns 1 if it existed |
| `EXPIRE key seconds` | `EXPIRE name 60` | Set a TTL on an existing key |
| `TTL key` | `TTL name` | Seconds remaining; -1 = no expiry, -2 = missing |
| `PING` | `PING` | Returns PONG |

---

## How it works

### TCP server

The entry point binds a TCP listener on `127.0.0.1:6379`. For each incoming connection, it spawns a `tokio` task — a lightweight async unit of work, not a thread. This means thousands of concurrent clients are handled with a small, fixed thread pool rather than one thread per connection.

### RESP protocol

Redis clients don't send plain text. They use RESP (REdis Serialization Protocol), a simple binary-safe wire format. A command like `SET name Alice` arrives over the wire as:

```
*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$5\r\nAlice\r\n
```

Breaking that down:
- `*3` — array of 3 elements
- `$3\r\nSET` — bulk string, 3 bytes, value "SET"
- `$4\r\nname` — bulk string, 4 bytes, value "name"
- `$5\r\nAlice` — bulk string, 5 bytes, value "Alice"

`src/resp.rs` parses this format from the TCP stream and serializes responses back into it. Implementing this from scratch (instead of using a Redis client library) is what makes any Redis client in any language able to connect.

### Shared state

All connections share a single `HashMap` wrapped in `Arc<Mutex<...>>`:

- `Arc` — atomic reference counting, lets multiple tasks hold a reference to the same data without copying it
- `Mutex` — ensures only one task reads or writes at a time

This is the standard Rust pattern for shared mutable state across threads. The tradeoff is that every command locks the whole map — fine for this scope, but a production system would use sharding or a lock-free structure.

### TTL expiration

Two-layered approach, the same strategy Redis itself uses:

1. **Lazy expiry** — on every `GET` or `TTL`, check if the key has passed its deadline and treat it as gone if so. Zero overhead for keys that are never accessed after expiry.

2. **Active sweep** — a background `tokio` task wakes every second and calls `retain()` to drop all expired entries. This reclaims memory even for keys nobody requests.

The expiry deadline is stored as a `std::time::Instant` (monotonic clock) rather than wall-clock time, so clock adjustments on the host machine don't affect expiry behaviour.

---

## What's not here (yet)

- Persistence — data is lost on restart
- `SUBSCRIBE`/`PUBLISH` pub-sub
- `KEYS`, `SCAN`, `INCR`, `APPEND`
- Multi-key `DEL`
- AUTH / access control
