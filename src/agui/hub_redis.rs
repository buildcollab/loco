//! # Redis run hub — the event stream kept out of the database
//!
//! [`RedisRunHub`] is a multi-node [`RunHub`] that keeps each run's event log
//! in a Redis Stream. Streaming a run then costs the database nothing: no row
//! per event, and no polling by subscribers or by the node running it.
//!
//! What stays in the database is the run's [task record](crate::agui::task) —
//! a handful of writes per run — and the conversation's messages, which are
//! what a finished run is read from. The Redis log is a live buffer: it lets a
//! client follow a run and reconnect to it, and it expires
//! ([`RETENTION`]) once the run is over. If Redis loses it mid-run, clients
//! following that run stop receiving events, and the run itself still
//! completes and its result is still recorded.
//!
//! ## Layout
//!
//! For a run `R` (all keys expire [`RETENTION`] after their last write):
//!
//! | Key                    | What                                              |
//! |------------------------|---------------------------------------------------|
//! | `agui:run:R:events`    | the stream; an entry's id is `{seq}-0`            |
//! | `agui:run:R:seq`       | the last sequence number assigned                 |
//! | `agui:run:R:cancel`    | set when a cancel has been requested              |
//! | `agui:run:R:ended`     | set when the stream is finished                   |
//!
//! (`agui` is the default prefix; see [`RedisRunHub::with_prefix`].)
//!
//! Sequence numbers come from `INCR`, in the same script that appends the
//! entry, so they are gapless and survive a run being picked up by another
//! node. A subscriber reads with a blocking `XREAD` from the sequence it has,
//! which is both the replay and the live tail.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use redis::aio::{ConnectionManager, MultiplexedConnection};
use redis::streams::{StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, AsyncConnectionConfig, Client};
use sea_orm::DatabaseConnection;
use serde_json::Value;
use tokio::sync::OnceCell;
use tokio_util::sync::CancellationToken;

use super::hub::{channel_stream, HubEvent, HubEventStream, RunHandle, RunHub};
use super::protocol::AgentEvent;
use super::task;
use crate::{Error, Result};

/// How long a run's stream is kept after its last event.
pub const RETENTION: Duration = Duration::from_secs(60 * 60);

/// Most events kept per run (older ones are trimmed).
pub const MAX_EVENTS: usize = 20_000;

/// How long a subscriber's read blocks before it checks whether its client is
/// still there and whether the run is still alive.
const BLOCK: Duration = Duration::from_secs(5);

/// How often the node running a run checks Redis for a cancel request.
const CANCEL_CHECK: Duration = Duration::from_millis(500);

/// How often, and how far apart, a command is retried after its connection
/// was lost.
const RETRIES: u32 = 5;
const RETRY_PAUSE: Duration = Duration::from_millis(200);

/// The stream entry that marks the end of a run's events.
const END: &str = "__end__";

/// Append an entry with the next sequence number as its id, and refresh the
/// keys' expiry. KEYS: seq, events. ARGV: max length, ttl seconds, name, data.
const APPEND: &str = r"
local seq = redis.call('INCR', KEYS[1])
redis.call('XADD', KEYS[2], 'MAXLEN', '~', ARGV[1], seq .. '-0', 'name', ARGV[3], 'data', ARGV[4])
redis.call('EXPIRE', KEYS[1], ARGV[2])
redis.call('EXPIRE', KEYS[2], ARGV[2])
return seq
";

/// The default key namespace.
pub const DEFAULT_PREFIX: &str = "agui";

fn wrap(err: redis::RedisError) -> Error {
    Error::wrap(err)
}

/// See the [module docs](self).
pub struct RedisRunHub {
    client: Client,
    /// For commands. Reconnects by itself after a dropped connection.
    commands: OnceCell<ConnectionManager>,
    db: DatabaseConnection,
    prefix: String,
}

impl RedisRunHub {
    /// A hub on the Redis at `uri` (`redis://` or `rediss://`), recording task
    /// state in `db`. Connects on first use.
    ///
    /// # Errors
    /// If `uri` is not a valid Redis URL.
    pub fn new(db: DatabaseConnection, uri: &str) -> Result<Self> {
        crate::redis_tls::ensure_crypto_provider();
        Ok(Self {
            client: Client::open(uri).map_err(wrap)?,
            commands: OnceCell::new(),
            db,
            prefix: DEFAULT_PREFIX.to_string(),
        })
    }

    /// Namespace this hub's keys under `prefix` instead of
    /// [`DEFAULT_PREFIX`] — for apps (or environments) sharing one Redis.
    #[must_use]
    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = prefix.into();
        self
    }

    fn key(&self, run_id: &str, part: &str) -> String {
        format!("{}:run:{run_id}:{part}", self.prefix)
    }

    async fn commands(&self) -> Result<ConnectionManager> {
        self.commands
            .get_or_try_init(|| async { self.client.get_connection_manager().await.map_err(wrap) })
            .await
            .cloned()
    }

    /// Run a command, trying again when the connection was lost under it (a
    /// Redis restart or failover): the connection manager reconnects, and the
    /// command that found the connection dead was not carried out.
    async fn command<T: redis::FromRedisValue>(&self, cmd: &redis::Cmd) -> Result<T> {
        let mut conn = self.commands().await?;
        let mut attempt = 0;
        loop {
            match cmd.query_async(&mut conn).await {
                Ok(value) => return Ok(value),
                Err(err)
                    if attempt < RETRIES && (err.is_io_error() || err.is_connection_dropped()) =>
                {
                    attempt += 1;
                    tokio::time::sleep(RETRY_PAUSE).await;
                }
                Err(err) => return Err(wrap(err)),
            }
        }
    }

    async fn append(&self, run_id: &str, name: &str, data: &Value) -> Result<i64> {
        let mut cmd = redis::cmd("EVAL");
        cmd.arg(APPEND)
            .arg(2)
            .arg(self.key(run_id, "seq"))
            .arg(self.key(run_id, "events"))
            .arg(MAX_EVENTS)
            .arg(RETENTION.as_secs())
            .arg(name)
            .arg(data.to_string());
        self.command(&cmd).await
    }

    async fn flag(&self, run_id: &str, part: &str) -> Result<()> {
        let mut cmd = redis::cmd("SET");
        cmd.arg(self.key(run_id, part))
            .arg(1)
            .arg("EX")
            .arg(RETENTION.as_secs());
        self.command(&cmd).await
    }
}

/// A connection for one subscriber's blocking reads. Its response timeout is
/// lifted above [`BLOCK`]; the client's default would cut the read short.
async fn reader(client: &Client) -> Result<MultiplexedConnection> {
    let config = AsyncConnectionConfig::new()
        .set_response_timeout(Some(BLOCK + Duration::from_secs(5)))
        .set_connection_timeout(Some(Duration::from_secs(5)));
    client
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .map_err(wrap)
}

fn field(map: &std::collections::HashMap<String, redis::Value>, name: &str) -> Option<String> {
    redis::from_redis_value_ref(map.get(name)?).ok()
}

#[async_trait]
impl RunHub for RedisRunHub {
    async fn start(&self, run_id: &str) -> Result<RunHandle> {
        // Watch Redis for a cancel requested on any node and flip the local
        // token. Stops when the run's stream is finished, or after the keys
        // would have expired anyway.
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let mut conn = self.commands().await?;
        let keys = [self.key(run_id, "cancel"), self.key(run_id, "ended")];
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + RETENTION;
            while !token.is_cancelled() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(CANCEL_CHECK).await;
                let seen: Vec<Option<String>> = match conn.mget(&keys).await {
                    Ok(seen) => seen,
                    // Redis unreachable: keep trying; the manager reconnects.
                    Err(_) => continue,
                };
                if seen.first().is_some_and(Option::is_some) {
                    token.cancel();
                }
                if seen.get(1).is_some_and(Option::is_some) {
                    break;
                }
            }
        });
        Ok(RunHandle {
            run_id: run_id.to_string(),
            cancel,
        })
    }

    async fn publish(&self, run_id: &str, ev: &AgentEvent) -> Result<()> {
        let he = HubEvent::from_event(0, ev);
        self.append(run_id, &he.name, &he.data).await?;
        Ok(())
    }

    async fn subscribe(&self, run_id: &str, since: u64) -> Result<HubEventStream> {
        let (tx, rx) = tokio::sync::mpsc::channel::<HubEvent>(256);
        let client = self.client.clone();
        let db = self.db.clone();
        let run_id = run_id.to_string();
        let events = self.key(&run_id, "events");
        tokio::spawn(async move {
            let mut last = since;
            let options = StreamReadOptions::default()
                .count(500)
                .block(usize::try_from(BLOCK.as_millis()).unwrap_or(5000));
            'connect: loop {
                if tx.is_closed() {
                    return;
                }
                let Ok(mut conn) = reader(&client).await else {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                };
                loop {
                    let read: redis::RedisResult<Option<StreamReadReply>> = conn
                        .xread_options(&[&events], &[format!("{last}-0")], &options)
                        .await;
                    let reply = match read {
                        Ok(reply) => reply,
                        // Connection lost (a restart, a failover): reconnect
                        // and carry on from the sequence already delivered.
                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            continue 'connect;
                        }
                    };
                    let entries: Vec<_> = reply
                        .into_iter()
                        .flat_map(|r| r.keys)
                        .flat_map(|k| k.ids)
                        .collect();
                    if entries.is_empty() {
                        // Quiet. Stop if the client left, or if the run is over
                        // without having said so here (its node died, or Redis
                        // lost the stream): the task record knows.
                        if tx.is_closed() {
                            return;
                        }
                        let over = match task::get(&db, &run_id).await {
                            Ok(Some(task)) => task.state.is_settled(),
                            // No task record: over unless the stream exists.
                            Ok(None) => !conn.exists(&events).await.unwrap_or(true),
                            Err(_) => false,
                        };
                        if over {
                            // One last look, for anything written meanwhile.
                            let tail: Option<StreamReadReply> = conn
                                .xread(&[&events], &[format!("{last}-0")])
                                .await
                                .unwrap_or(None);
                            for id in tail.into_iter().flat_map(|r| r.keys).flat_map(|k| k.ids) {
                                let Some(he) = decode(&id.id, &id.map) else {
                                    continue;
                                };
                                if he.name != END {
                                    let _ = tx.send(he).await;
                                }
                            }
                            return;
                        }
                        continue;
                    }
                    for id in entries {
                        let Some(he) = decode(&id.id, &id.map) else {
                            continue;
                        };
                        last = he.seq;
                        if he.name == END {
                            return;
                        }
                        if tx.send(he).await.is_err() {
                            return; // client gone
                        }
                    }
                }
            }
        });
        Ok(channel_stream(rx))
    }

    async fn cancel(&self, run_id: &str) -> Result<bool> {
        let mut requested = task::request_cancel(&self.db, run_id).await?;
        if !requested {
            // A run driven through the hub alone has no task record: it is
            // cancellable while it has a stream that has not ended.
            let mut cmd = redis::cmd("MGET");
            cmd.arg(self.key(run_id, "seq"))
                .arg(self.key(run_id, "ended"));
            let live: Vec<Option<String>> = self.command(&cmd).await?;
            let has_record = task::get(&self.db, run_id).await?.is_some();
            requested = !has_record && live[0].is_some() && live[1].is_none();
        }
        if requested {
            self.flag(run_id, "cancel").await?;
        }
        Ok(requested)
    }

    async fn finish(&self, run_id: &str) -> Result<()> {
        // Close a run whose driver never reported an outcome.
        task::close_unsettled(&self.db, run_id).await?;
        self.append(run_id, END, &Value::Null).await?;
        self.flag(run_id, "ended").await
    }
}

/// A stream entry as a hub event; its sequence number is the entry id.
fn decode(id: &str, map: &std::collections::HashMap<String, redis::Value>) -> Option<HubEvent> {
    let seq = id.split('-').next()?.parse().ok()?;
    let name = field(map, "name")?;
    let data = field(map, "data")
        .and_then(|d| serde_json::from_str(&d).ok())
        .unwrap_or(Value::Null);
    Some(HubEvent { seq, name, data })
}

/// Build the hub as a trait object.
///
/// # Errors
/// If `uri` is not a valid Redis URL.
pub fn redis_hub(db: DatabaseConnection, uri: &str) -> Result<Arc<dyn RunHub>> {
    Ok(Arc::new(RedisRunHub::new(db, uri)?))
}

#[cfg(all(test, feature = "agui", feature = "with-db"))]
pub(crate) mod tests {
    use futures_util::StreamExt;

    use super::*;
    use crate::agui::event::RunOutcome;
    use crate::agui::task::tests::db_with_run_tables;
    use crate::agui::task::{NewTask, TaskState};

    /// These tests need a real Redis: they run when `AGUI_TEST_REDIS_URL` is
    /// set (e.g. `redis://127.0.0.1:6379`) and are skipped otherwise.
    pub(crate) fn redis_url() -> Option<String> {
        std::env::var("AGUI_TEST_REDIS_URL").ok()
    }

    /// A hub in its own key namespace, so tests do not see each other's runs.
    pub(crate) fn test_hub(db: DatabaseConnection, url: &str) -> RedisRunHub {
        RedisRunHub::new(db, url)
            .unwrap()
            .with_prefix(format!("agui-test-{}", uuid::Uuid::new_v4().simple()))
    }

    /// Another "node": same Redis, same namespace, its own connections.
    fn peer(hub: &RedisRunHub, url: &str) -> RedisRunHub {
        RedisRunHub::new(hub.db.clone(), url)
            .unwrap()
            .with_prefix(hub.prefix.clone())
    }

    fn text(delta: &str) -> AgentEvent {
        AgentEvent::TextMessageContent {
            message_id: "m".into(),
            delta: delta.into(),
        }
    }

    async fn next(stream: &mut HubEventStream) -> Option<HubEvent> {
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("delivered promptly")
    }

    #[tokio::test]
    async fn a_run_is_replayed_then_followed_live_to_its_end() {
        let Some(url) = redis_url() else { return };
        let producer = test_hub(db_with_run_tables().await, &url);
        let server = peer(&producer, &url);
        producer.start("r").await.unwrap();
        producer.publish("r", &text("one")).await.unwrap();
        producer.publish("r", &text("two")).await.unwrap();

        let mut stream = server.subscribe("r", 0).await.unwrap();
        assert_eq!(next(&mut stream).await.unwrap().seq, 1);
        assert_eq!(next(&mut stream).await.unwrap().data["delta"], "two");
        // Live: published while the subscriber is blocked waiting.
        tokio::time::sleep(Duration::from_millis(200)).await;
        producer.publish("r", &text("three")).await.unwrap();
        let live = next(&mut stream).await.unwrap();
        assert_eq!((live.seq, live.name.as_str()), (3, "TEXT_MESSAGE_CONTENT"));
        assert!(matches!(
            live.to_event(),
            Some(AgentEvent::TextMessageContent { .. })
        ));

        producer.finish("r").await.unwrap();
        assert!(
            next(&mut stream).await.is_none(),
            "stream ends at the end marker"
        );

        // A late subscriber resumes from the sequence it has, and ends too.
        let rest: Vec<u64> = server
            .subscribe("r", 2)
            .await
            .unwrap()
            .map(|e| e.seq)
            .collect()
            .await;
        assert_eq!(rest, [3]);
    }

    #[tokio::test]
    async fn sequence_numbers_continue_on_whichever_node_publishes() {
        let Some(url) = redis_url() else { return };
        let first = test_hub(db_with_run_tables().await, &url);
        first.start("r").await.unwrap();
        first.publish("r", &text("a")).await.unwrap();
        // The run is picked up by another node (a retried job).
        let second = peer(&first, &url);
        second.start("r").await.unwrap();
        second.publish("r", &text("b")).await.unwrap();
        first.publish("r", &text("c")).await.unwrap();
        second.finish("r").await.unwrap();
        let seqs: Vec<u64> = first
            .subscribe("r", 0)
            .await
            .unwrap()
            .map(|e| e.seq)
            .collect()
            .await;
        assert_eq!(seqs, [1, 2, 3]);
    }

    #[tokio::test]
    async fn a_cancel_on_one_node_stops_the_run_on_another() {
        let Some(url) = redis_url() else { return };
        let db = db_with_run_tables().await;
        let owner = test_hub(db.clone(), &url);
        let web = peer(&owner, &url);

        // A run with a task record: the cancel is recorded and signalled.
        task::submit(
            &db,
            NewTask {
                run_id: "r".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        task::claim(&db, "r").await.unwrap();
        let handle = owner.start("r").await.unwrap();
        assert!(web.cancel("r").await.unwrap());
        tokio::time::timeout(Duration::from_secs(3), handle.cancel.cancelled())
            .await
            .expect("the owner hears the cancel");
        assert!(task::get(&db, "r").await.unwrap().unwrap().cancel_requested);
        // Finishing settles it as canceled, and a second cancel finds nothing.
        owner.finish("r").await.unwrap();
        let settled = task::get(&db, "r").await.unwrap().unwrap();
        assert_eq!(settled.state, TaskState::Canceled);
        assert!(!web.cancel("r").await.unwrap());

        // A run nobody ever started is not cancellable.
        assert!(!web.cancel("never-started").await.unwrap());
    }

    #[tokio::test]
    async fn a_subscriber_reconnects_after_its_connection_is_cut() {
        let Some(url) = redis_url() else { return };
        let hub = test_hub(db_with_run_tables().await, &url);
        hub.start("r").await.unwrap();
        hub.publish("r", &text("before")).await.unwrap();
        let mut stream = hub.subscribe("r", 0).await.unwrap();
        assert_eq!(next(&mut stream).await.unwrap().seq, 1);
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Cut every client connection, as a restart or failover would.
        let mut admin = redis::Client::open(url.as_str())
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let _: redis::RedisResult<i64> = redis::cmd("CLIENT")
            .arg("KILL")
            .arg("TYPE")
            .arg("normal")
            .arg("SKIPME")
            .arg("yes")
            .query_async(&mut admin)
            .await;

        // The producer's connection is dead too; its publish reconnects.
        hub.publish("r", &text("after")).await.unwrap();
        // The subscriber picks up from the sequence it had: nothing lost.
        let after = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("the subscriber reconnects")
            .unwrap();
        assert_eq!(
            (after.seq, after.data["delta"].as_str()),
            (2, Some("after"))
        );
    }

    #[tokio::test]
    async fn a_run_that_dies_without_finishing_does_not_hold_its_subscribers() {
        let Some(url) = redis_url() else { return };
        let db = db_with_run_tables().await;
        let hub = test_hub(db.clone(), &url);
        task::submit(
            &db,
            NewTask {
                run_id: "r".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        hub.start("r").await.unwrap();
        hub.publish("r", &text("partial")).await.unwrap();
        // Its node dies: no end marker. The record is settled some other way
        // (here directly; in production by the lease expiring).
        let failed = AgentEvent::RunFinished {
            thread_id: "t".into(),
            run_id: "r".into(),
            outcome: RunOutcome::Cancelled,
            interrupt: None,
        };
        task::record(&db, "r", &failed, "").await.unwrap();

        let events: Vec<HubEvent> = tokio::time::timeout(
            BLOCK + Duration::from_secs(5),
            hub.subscribe("r", 0).await.unwrap().collect(),
        )
        .await
        .expect("the stream ends once the record shows the run is over");
        assert_eq!(events.len(), 1);
    }
}
