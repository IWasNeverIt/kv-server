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

To require a password:

```bash
KV_PASSWORD=secret cargo run
```

```bash
redis-cli -p 6379 -a secret
```

---

## Supported commands

| Command | Example | Description |
|---|---|---|
| `SET key value` | `SET name Alice` | Store a string value |
| `GET key` | `GET name` | Retrieve a value, or nil if missing/expired |
| `DEL key [key ...]` | `DEL name age` | Delete one or more keys, returns count removed |
| `EXPIRE key seconds` | `EXPIRE name 60` | Set a TTL on an existing key |
| `TTL key` | `TTL name` | Seconds remaining; -1 = no expiry, -2 = missing |
| `INCR key` | `INCR counter` | Increment an integer value by 1 (creates at 0 if missing) |
| `APPEND key value` | `APPEND log " world"` | Append to a string, returns new length |
| `KEYS pattern` | `KEYS user:*` | List all keys matching a glob pattern |
| `SCAN cursor [MATCH pattern] [COUNT n]` | `SCAN 0 MATCH user:* COUNT 5` | Cursor-based key iteration |
| `PUBLISH channel message` | `PUBLISH events "hello"` | Send a message to all subscribers on a channel |
| `SUBSCRIBE channel [...]` | `SUBSCRIBE events` | Subscribe to one or more channels |
| `UNSUBSCRIBE [channel ...]` | `UNSUBSCRIBE events` | Unsubscribe from channels (or all if none given) |
| `AUTH password` | `AUTH secret` | Authenticate when server has KV_PASSWORD set |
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
- `$3\r\nSET` — bulk string, 3 bytes
- `$4\r\nname` — bulk string, 4 bytes
- `$5\r\nAlice` — bulk string, 5 bytes

`src/resp.rs` parses this format from the TCP stream and serializes responses back into it. Implementing this from scratch is what makes any Redis client in any language able to connect.

### Shared state

All connections share a single `Store` struct wrapped in `Arc<Mutex<...>>`:

- `Arc` — atomic reference counting, lets multiple tasks hold a reference to the same data without copying it
- `Mutex` — ensures only one task reads or writes at a time

The tradeoff is that every command locks the whole map — fine for this scope, but a production system would shard the HashMap across multiple locks to reduce contention.

### TTL expiration

Two-layered approach, the same strategy Redis uses:

1. **Lazy expiry** — on every `GET`, check if the key has passed its deadline and treat it as gone if so. Zero overhead for keys that are never accessed after expiry.
2. **Active sweep** — a background `tokio` task wakes every second and calls `retain()` to drop all expired entries. This reclaims memory even for keys nobody requests.

Expiry deadlines are stored as `std::time::Instant` (monotonic clock), so clock adjustments on the host machine don't affect expiry behaviour.

### Persistence (append-only file)

Every write command (`SET`, `DEL`, `EXPIRE`, `INCR`, `APPEND`) is appended to `kv.aof` as a tab-separated line before the response is sent. On startup, the file is replayed line by line to restore state.

`EXPIRE` records the absolute UNIX deadline rather than relative seconds, so a key that was set to expire in 60 seconds and replayed 30 seconds later will still expire at the right time — not 60 seconds from the replay.

### Pub-sub

`PUBLISH` and `SUBSCRIBE` are implemented using `tokio::sync::broadcast` channels:

- Each named channel has one `broadcast::Sender<String>` stored in the `Store`.
- When a client sends `SUBSCRIBE`, it calls `sender.subscribe()` to get a `Receiver`, then a dedicated task is spawned to forward arriving messages into a per-connection `mpsc` channel.
- The connection handler uses `tokio::select!` to race between incoming pub-sub messages and new commands from the client, which is how a subscriber can still send `UNSUBSCRIBE` while waiting for messages.

### AUTH

Optional password set via the `KV_PASSWORD` environment variable. Each connection tracks an `authenticated` flag. If a password is configured, all commands except `AUTH` are rejected until the client authenticates. If no password is configured, `AUTH` is accepted as a no-op (matches Redis behaviour).

### Glob pattern matching

`KEYS` and `SCAN MATCH` support glob patterns with `*` (match any sequence) and `?` (match any single character). Implemented as a recursive descent over character slices.
