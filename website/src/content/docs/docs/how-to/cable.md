---
title: Realtime channels with Cable
description: Publish from anywhere and stream to WebSocket or SSE clients with loco_rs::cable, backed by in-memory, Postgres, SQLite, Redis or pgmq pub/sub.
sidebar:
  order: 18
---

Goal: push messages from controllers, workers or tasks to connected WebSocket / SSE clients, on one node or many.

`loco_rs::cable` is a small pub/sub primitive (a topic and some bytes) plus WebSocket and SSE transports that bridge it to clients, in the spirit of Rails' Solid Cable. For socket.io-style rooms see [Add websockets](/docs/how-to/websockets); for pushing HTML to open pages see [Live page updates](/docs/how-to/live-updates).

## Enable it

Cable is opt-in. The `cable` feature compiles the module, `AppContext::cable`, `Hooks::register_channels` and Axum's `ws` support, with the in-memory backend. Each persistent backend has its own feature, and implies `cable`:

| Backend | Feature | When to use it |
|---|---|---|
| `kind: InMem` | `cable` | Single process, dev and tests. |
| `kind: Postgres` | `cable_pg` | Multi-node without Redis. Polls a `loco_cable_messages` table. |
| `kind: Sqlite` | `cable_sqlt` | One host that wants persistence. Polls the same table. |
| `kind: Redis` | `cable_redis` | Native `PUBSUB`: lowest latency, no polling, multi-node. |
| `kind: PgMQ` | `cable_pgmq` | Postgres with the `pgmq` extension; one queue per subscriber. |

```toml
loco-rs = { version = "1", features = ["cable_redis"] }
```

A Redis cable on a `rediss://` URL also needs the `redis_tls` feature, the same one the Redis queue and cache use. Cable brings no TLS crypto provider of its own, so it never conflicts with the ring provider the rest of Loco uses.

## Configure

```yaml
# config/development.yaml
cable:
  kind: InMem
```

```yaml
# config/production.yaml: Postgres polling
cable:
  kind: Postgres
  uri: {{ get_env(name="DATABASE_URL") }}
  polling_interval_ms: 100
  retention_minutes: 60
```

```yaml
# config/production.yaml: Redis
cable:
  kind: Redis
  uri: {{ get_env(name="REDIS_URL", default="redis://127.0.0.1:6379") }}
```

`PgMQ` takes `uri`, `visibility_timeout_sec`, `batch_size` and `polling_interval_ms`. Without a `cable` section `AppContext::cable` is `None`. A backend named in config but not compiled in fails at boot.

## Add a channel

```sh
cargo loco generate channel chat
```

generates `src/channels/chat.rs`:

```rust
use loco_rs::prelude::*;

#[derive(Default)]
pub struct Chat;

#[async_trait]
impl Channel for Chat {
    type Params = serde_json::Value;

    async fn subscribed(&self, _ctx: &AppContext, _params: Self::Params) -> Result<Vec<String>> {
        Ok(vec!["chat".to_string()])
    }
}
```

- `subscribed` returns the topics a connection receives, usually derived from its params (`format!("chat:{}", params.room)`).
- `received` handles a frame from the client (WebSocket only) and defaults to dropping it.
- `unsubscribed` runs when the connection closes.

Register it and mount the transports:

```rust
// src/app.rs
async fn register_channels(_ctx: &AppContext, registry: &mut ChannelRegistry) -> Result<()> {
    registry.register("chat", channels::chat::Chat::default());
    Ok(())
}

// src/controllers/cable.rs
use loco_rs::cable::transport;

pub fn routes() -> Routes {
    Routes::new()
        .add("/cable/chat", get(transport::ws_handler::<Chat>))
        .add("/cable/chat/sse", get(transport::sse_handler::<Chat>))
}
```

Connection params travel as JSON in the `params` query string: `ws://localhost:5150/cable/chat?params=%7B%22room%22%3A%22rust%22%7D`.

## Publish from anywhere

```rust
if let Some(cable) = &ctx.cable {
    cable.publish_json("chat", &serde_json::json!({ "msg": "hello" })).await?;
}
```

`cable.publish(topic, bytes)` sends raw bytes, and `cable.subscribe(topic)` returns a `Subscription` you can drain yourself. A subscription releases its backend resources (slot, polling task, queue) when dropped, and the polling backends stop their background tasks when the app shuts down.

## Trade-offs

- **InMem** does not survive a restart or reach other processes.
- **Postgres / SQLite** deliver within one `polling_interval_ms` and write a row per publish; `retention_minutes` bounds the table.
- **Redis** is the fastest and writes nothing, but delivers only to connected subscribers.
- **pgmq** gives at-least-once delivery per subscriber at the cost of a queue per live connection, so it suits thousands of connections per node, not massive fan-out.

## Test it

`tests/cable` boots a real server, connects a client and publishes through `ctx.cable`:

```sh
cargo test --test mod cable --features cable_pg,cable_sqlt,cable_redis
```

The Postgres and Redis tests read `LOCO_TEST_PG_URL` and `LOCO_TEST_REDIS_URL`, and skip when the service is unreachable. Set `LOCO_TEST_REQUIRE_SERVICES=1` to make that a failure instead.
