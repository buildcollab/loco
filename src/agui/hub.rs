//! # Run hub — resumable + cancellable streaming
//!
//! The [`RunHub`] is the backbone that **decouples a run from the HTTP
//! connection** so streams survive network glitches and a run can be explicitly
//! cancelled. It replaces the "structural cancellation via channel drop" model:
//!
//! - The run task writes events into the hub through a [`HubSink`] (never fails
//!   on client disconnect — the run keeps producing).
//! - An HTTP handler [`subscribe`](RunHub::subscribe)s from a sequence number,
//!   replaying buffered events then tailing live ones — so a reconnecting client
//!   resumes exactly where it left off (`GET .../stream?since=N`).
//! - Every event carries a monotonic per-run `seq` (surfaced as the SSE `id:`)
//!   so the client knows what to resume from.
//! - A [`RunHandle::cancel`] token, flipped by [`cancel`](RunHub::cancel)
//!   (`POST .../cancel`), lets a "stop" request halt the run cooperatively.
//!
//! ## Backends
//!
//! - [`InMemoryRunHub`] (here) — a per-process buffer + broadcast. Single node.
//! - [`DbRunHub`] (here, behind `with-db`) — a multi-node backend that persists
//!   events to `agent_events` and coordinates cancellation via `agent_runs`,
//!   over the framework-owned [`entities`](super::entities). [`run_hub`] picks
//!   between them from the `agui.hub` config.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures_util::{Stream, StreamExt};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

use crate::agui::protocol::AgentEvent;
use crate::agui::transport::EventSink;
use crate::Result;

/// Default number of events retained per run for replay-on-reconnect.
pub const DEFAULT_BUFFER_CAP: usize = 1024;

/// A pre-serialized protocol event with its per-run sequence number. Using a
/// serialized form (name + JSON) lets every backend — in-memory or DB — carry
/// events uniformly; [`HubEvent::to_event`] decodes one back when a consumer
/// needs the typed [`AgentEvent`].
#[derive(Debug, Clone)]
pub struct HubEvent {
    /// Monotonic per-run sequence number (starts at 1). The SSE `id:`.
    pub seq: u64,
    /// The AG-UI event name (SSE `event:`), e.g. `TEXT_MESSAGE_CONTENT`.
    pub name: String,
    /// The event payload as JSON (SSE `data:`).
    pub data: Value,
}

impl HubEvent {
    /// Serialize an [`AgentEvent`] into a numbered hub event.
    #[must_use]
    pub fn from_event(seq: u64, ev: &AgentEvent) -> Self {
        Self {
            seq,
            name: ev.event_name().to_string(),
            data: serde_json::to_value(ev).unwrap_or(Value::Null),
        }
    }

    /// Decode the logged payload back into an [`AgentEvent`], so a consumer of
    /// the event log (a replay, another protocol's projection) can work with
    /// typed events. `None` if the payload is not a known event.
    #[must_use]
    pub fn to_event(&self) -> Option<AgentEvent> {
        serde_json::from_value(self.data.clone()).ok()
    }
}

/// A handle to a started run: its id and a cooperative cancellation token the
/// run-loop polls.
#[derive(Debug, Clone)]
pub struct RunHandle {
    /// The run id.
    pub run_id: String,
    /// Cancellation token — flipped by [`RunHub::cancel`] / a stop request.
    pub cancel: CancellationToken,
}

/// A stream of numbered events for a run (replay-then-tail).
pub type HubEventStream = Pin<Box<dyn Stream<Item = HubEvent> + Send>>;

/// The seam that decouples a run from its client connection. Object-safe so it
/// can be held as `Arc<dyn RunHub>`.
#[async_trait]
pub trait RunHub: Send + Sync {
    /// Begin a run: allocate its buffer + cancellation token. Returns the handle
    /// whose token the run-loop must poll.
    ///
    /// # Errors
    /// Backend errors (e.g. persisting the run record) propagate.
    async fn start(&self, run_id: &str) -> Result<RunHandle>;

    /// Publish an event to a run (assigns the next `seq`, buffers, fans out).
    ///
    /// # Errors
    /// Backend errors propagate.
    async fn publish(&self, run_id: &str, ev: &AgentEvent) -> Result<()>;

    /// Subscribe to a run from just after `since` (0 = from the start): replay
    /// buffered events with `seq > since`, then tail live ones.
    ///
    /// # Errors
    /// Backend errors propagate.
    async fn subscribe(&self, run_id: &str, since: u64) -> Result<HubEventStream>;

    /// Request cancellation of a run. Returns whether a matching active run was
    /// found. The run-loop notices via its [`RunHandle::cancel`] token.
    ///
    /// # Errors
    /// Backend errors propagate.
    async fn cancel(&self, run_id: &str) -> Result<bool>;

    /// Mark a run finished. Backends may retain the buffer briefly so
    /// late reconnects can still replay the final events, then GC it.
    ///
    /// # Errors
    /// Backend errors propagate.
    async fn finish(&self, run_id: &str) -> Result<()>;
}

/// Forwarding impl so `Arc<dyn RunHub>` is itself a [`RunHub`].
#[async_trait]
impl<T: ?Sized + RunHub> RunHub for Arc<T> {
    async fn start(&self, run_id: &str) -> Result<RunHandle> {
        (**self).start(run_id).await
    }
    async fn publish(&self, run_id: &str, ev: &AgentEvent) -> Result<()> {
        (**self).publish(run_id, ev).await
    }
    async fn subscribe(&self, run_id: &str, since: u64) -> Result<HubEventStream> {
        (**self).subscribe(run_id, since).await
    }
    async fn cancel(&self, run_id: &str) -> Result<bool> {
        (**self).cancel(run_id).await
    }
    async fn finish(&self, run_id: &str) -> Result<()> {
        (**self).finish(run_id).await
    }
}

/// An [`EventSink`] that writes run events into a [`RunHub`].
///
/// Unlike [`MpscSink`](crate::agui::transport::MpscSink), **`emit` never fails
/// on client disconnect** — that is the whole point: the run is decoupled from
/// the connection and only stops via its cancellation token or normal
/// completion.
pub struct HubSink {
    hub: Arc<dyn RunHub>,
    run_id: String,
}

impl HubSink {
    /// Build a sink that publishes to `run_id` on `hub`.
    #[must_use]
    pub fn new(hub: Arc<dyn RunHub>, run_id: impl Into<String>) -> Self {
        Self {
            hub,
            run_id: run_id.into(),
        }
    }
}

#[async_trait]
impl EventSink for HubSink {
    async fn emit(&self, ev: AgentEvent) -> Result<()> {
        // Publish failures (e.g. a transient DB error) are logged but do not
        // abort the run — losing one buffered frame must not kill generation.
        if let Err(e) = self.hub.publish(&self.run_id, &ev).await {
            tracing::warn!(target: "loco_rs::agui", error = %e, "run hub publish failed");
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// In-memory backend
// ---------------------------------------------------------------------------

struct RunState {
    /// Last assigned seq (next is `seq + 1`).
    seq: u64,
    /// Bounded replay buffer (drop-oldest when full).
    buffer: Vec<HubEvent>,
    /// Live fan-out to current subscribers.
    tx: broadcast::Sender<HubEvent>,
    /// Cancellation token for this run.
    cancel: CancellationToken,
}

/// A process-local [`RunHub`]: a bounded per-run buffer plus a broadcast for
/// live tailing. Single-node only (no cross-process visibility).
#[derive(Clone)]
pub struct InMemoryRunHub {
    inner: Arc<Inner>,
}

struct Inner {
    runs: Mutex<HashMap<String, RunState>>,
    buffer_cap: usize,
    /// Live-broadcast channel capacity.
    channel_cap: usize,
}

impl Default for InMemoryRunHub {
    fn default() -> Self {
        Self::new(DEFAULT_BUFFER_CAP)
    }
}

impl InMemoryRunHub {
    /// Create a hub retaining up to `buffer_cap` events per run for replay.
    #[must_use]
    pub fn new(buffer_cap: usize) -> Self {
        Self {
            inner: Arc::new(Inner {
                runs: Mutex::new(HashMap::new()),
                buffer_cap: buffer_cap.max(1),
                channel_cap: 256,
            }),
        }
    }
}

#[async_trait]
impl RunHub for InMemoryRunHub {
    async fn start(&self, run_id: &str) -> Result<RunHandle> {
        let (tx, _rx) = broadcast::channel(self.inner.channel_cap);
        let cancel = CancellationToken::new();
        let mut runs = self.inner.runs.lock().expect("run hub mutex");
        runs.insert(
            run_id.to_string(),
            RunState {
                seq: 0,
                buffer: Vec::new(),
                tx,
                cancel: cancel.clone(),
            },
        );
        Ok(RunHandle {
            run_id: run_id.to_string(),
            cancel,
        })
    }

    async fn publish(&self, run_id: &str, ev: &AgentEvent) -> Result<()> {
        let mut runs = self.inner.runs.lock().expect("run hub mutex");
        let Some(state) = runs.get_mut(run_id) else {
            // Run not registered (already finished/GC'd) — drop silently.
            return Ok(());
        };
        state.seq += 1;
        let he = HubEvent::from_event(state.seq, ev);
        state.buffer.push(he.clone());
        let overflow = state.buffer.len().saturating_sub(self.inner.buffer_cap);
        if overflow > 0 {
            state.buffer.drain(0..overflow);
        }
        // Ignore send errors — no live subscribers is fine (replay covers them).
        let _ = state.tx.send(he);
        Ok(())
    }

    async fn subscribe(&self, run_id: &str, since: u64) -> Result<HubEventStream> {
        let (replay, rx) = {
            let runs = self.inner.runs.lock().expect("run hub mutex");
            match runs.get(run_id) {
                Some(state) => {
                    // Subscribe under the lock so no event can slip between the
                    // buffer snapshot and the live subscription.
                    let rx = state.tx.subscribe();
                    let replay: Vec<HubEvent> = state
                        .buffer
                        .iter()
                        .filter(|e| e.seq > since)
                        .cloned()
                        .collect();
                    (replay, Some(rx))
                }
                None => (Vec::new(), None),
            }
        };

        let replay_stream = futures_util::stream::iter(replay);
        let Some(rx) = rx else {
            // Unknown run: just yield whatever (nothing) — caller handles 204.
            return Ok(Box::pin(replay_stream));
        };

        // Live tail: buffer events already covered by `replay` (seq <= snapshot)
        // cannot appear here because publish holds the same lock; still guard
        // with `seq > since` for safety. Lagged receivers skip missed frames.
        let live = futures_util::stream::unfold(rx, |mut rx| async move {
            loop {
                match rx.recv().await {
                    Ok(ev) => return Some((ev, rx)),
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        })
        .filter(move |e| futures_util::future::ready(e.seq > since));

        Ok(Box::pin(replay_stream.chain(live)))
    }

    async fn cancel(&self, run_id: &str) -> Result<bool> {
        let runs = self.inner.runs.lock().expect("run hub mutex");
        match runs.get(run_id) {
            Some(state) => {
                state.cancel.cancel();
                Ok(true)
            }
            None => Ok(false),
        }
    }

    async fn finish(&self, run_id: &str) -> Result<()> {
        // Retain the buffer for a short grace period so a client mid-reconnect
        // can still replay the terminal events, then GC.
        let inner = self.inner.clone();
        let run_id = run_id.to_string();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            inner.runs.lock().expect("run hub mutex").remove(&run_id);
        });
        Ok(())
    }
}

/// Wrap an mpsc receiver of [`HubEvent`]s as a [`HubEventStream`]. The DB-backed
/// [`DbRunHub`] polls its event table into a channel and uses this to expose it
/// as a stream — keeping the stream-combinator glue in one place.
#[must_use]
pub fn channel_stream(rx: tokio::sync::mpsc::Receiver<HubEvent>) -> HubEventStream {
    Box::pin(futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|ev| (ev, rx))
    }))
}

/// Build the framework's in-memory hub as a trait object. For multi-node
/// deploys, [`run_hub`] returns a [`DbRunHub`] instead based on `agui.hub`; this
/// helper only covers the single-process backend.
#[must_use]
pub fn in_memory() -> Arc<dyn RunHub> {
    Arc::new(InMemoryRunHub::default())
}

// ---------------------------------------------------------------------------
// DB-backed backend (multi-node) + hub selection
// ---------------------------------------------------------------------------

#[cfg(feature = "with-db")]
mod db {
    use std::collections::HashMap;
    use std::sync::{Arc, OnceLock};
    use std::time::Duration;

    use async_trait::async_trait;
    use sea_orm::sea_query::Expr;
    use sea_orm::{
        ActiveModelTrait, ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter, QueryOrder,
        Set,
    };
    use serde_json::Value;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::{channel_stream, HubEvent, HubEventStream, RunHandle, RunHub};
    use crate::agui::entities::{agent_events, agent_runs};
    use crate::agui::protocol::AgentEvent;
    use crate::agui::task::{self, TaskState};
    use crate::app::AppContext;
    use crate::cable::{Cable, Subscription};
    use crate::config::HubConfig;
    use crate::Result;

    /// Process-wide run hub, selected once from `agui.hub` config.
    static HUB: OnceLock<Arc<dyn RunHub>> = OnceLock::new();

    /// The process-wide run hub. In-memory for single-node; DB-backed
    /// (multi-node) when `agui.hub` is `redis` or `postgres`.
    ///
    /// This is the single construction point the framework controller and the
    /// durable worker both use, so a given process streams and produces through
    /// the same backend.
    #[must_use]
    pub fn run_hub(ctx: &AppContext) -> Arc<dyn RunHub> {
        // An app can supply its own hub: `ctx.shared_store.insert(hub)` with an
        // `Arc<dyn RunHub>` (in an initializer), and it is used instead of the
        // configured one.
        if let Some(hub) = ctx.shared_store.get::<Arc<dyn RunHub>>() {
            return hub;
        }
        HUB.get_or_init(|| {
            let kind = ctx
                .config
                .agui
                .as_ref()
                .map(|a| a.hub.clone())
                .unwrap_or_default();
            match kind {
                HubConfig::InMem => super::in_memory(),
                HubConfig::Postgres => Arc::new(DbRunHub::new(ctx.db.clone())),
                HubConfig::Redis(cfg) => redis_or_db(ctx, cfg.uri.as_deref()),
                HubConfig::Cable => {
                    if ctx.cable.is_none() {
                        tracing::warn!(
                            target: "loco_rs::agui",
                            "agui.hub.kind=cable but no `cable:` is configured; polling"
                        );
                    }
                    Arc::new(DbRunHub::new(ctx.db.clone()).with_cable(ctx.cable.clone()))
                }
            }
        })
        .clone()
    }

    /// The Redis hub for `agui.hub.kind: redis`, or the database hub when no
    /// Redis URL is configured or Redis support is not compiled in.
    #[allow(unused_variables)]
    fn redis_or_db(ctx: &AppContext, uri: Option<&str>) -> Arc<dyn RunHub> {
        #[cfg(any(feature = "cable_redis", feature = "bg_redis"))]
        {
            let from_cable = match &ctx.config.cable {
                Some(crate::config::CableConfig::Redis(cable)) => Some(cable.uri.as_str()),
                _ => None,
            };
            match uri.filter(|u| !u.trim().is_empty()).or(from_cable) {
                Some(uri) => match crate::agui::hub_redis::redis_hub(ctx.db.clone(), uri) {
                    Ok(hub) => return hub,
                    Err(err) => tracing::error!(
                        target: "loco_rs::agui",
                        error = %err, "agui.hub.kind=redis: invalid Redis URL; using the database hub"
                    ),
                },
                None => tracing::warn!(
                    target: "loco_rs::agui",
                    "agui.hub.kind=redis but no Redis URL (agui.hub.uri, or a Redis cable); \
                     using the database hub"
                ),
            }
        }
        Arc::new(DbRunHub::new(ctx.db.clone()))
    }

    /// A multi-node [`RunHub`]: events persist to `agent_events` (replayed on
    /// resume), and cancellation rides on `agent_runs.cancel_requested`, which
    /// the node that owns the run watches to flip its local token. Any node can
    /// therefore serve a reconnect, and a [worker](crate::agui::worker) on one
    /// node can drive a run that a web node streams.
    ///
    /// **Live delivery.** With a [cable](crate::cable) (`agui.hub.kind: cable`; see
    /// [`with_cable`](DbRunHub::with_cable)) each event, cancel and
    /// finish is announced on it, and subscribers and owners wait for those
    /// announcements. Without one they poll the tables. The log is the source
    /// of truth in both cases — the cable is a wake-up, with the event attached
    /// so an up-to-date subscriber need not read the log at all.
    ///
    /// The `agent_runs` row is the run's [task record](crate::agui::task). Its
    /// state is written by whoever drives the run (the
    /// [`TaskSink`](crate::agui::task::TaskSink)); this hub only reads it to
    /// know when a stream has ended, and closes a run nobody settled in
    /// [`finish`](RunHub::finish).
    pub struct DbRunHub {
        db: DatabaseConnection,
        /// Last sequence number this node assigned, per run it is producing.
        /// Seeded from the event log on a run's first publish here, so a run
        /// picked up again (a retried job, another node) continues the log
        /// instead of restarting at 1.
        seqs: tokio::sync::Mutex<HashMap<String, i64>>,
        /// Wakes subscribers and carries cancels between nodes, when set.
        cable: Option<Cable>,
    }

    /// The highest sequence number logged for `run_id` (0 when none).
    async fn last_logged_seq(db: &DatabaseConnection, run_id: &str) -> Result<i64> {
        Ok(agent_events::Entity::find()
            .filter(agent_events::Column::RunId.eq(run_id))
            .order_by_desc(agent_events::Column::Seq)
            .one(db)
            .await?
            .map_or(0, |e| e.seq))
    }

    async fn find_run(db: &DatabaseConnection, run_id: &str) -> Option<agent_runs::Model> {
        agent_runs::Entity::find()
            .filter(agent_runs::Column::RunId.eq(run_id))
            .order_by_desc(agent_runs::Column::Id)
            .one(db)
            .await
            .ok()
            .flatten()
    }

    /// Whether the run's stream has ended: its task settled, or there is no run.
    fn stream_ended(row: Option<&agent_runs::Model>) -> bool {
        row.is_none_or(|r| TaskState::from_stored(&r.status).is_settled())
    }

    /// What nodes tell each other about a run over the [cable](crate::cable).
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    #[serde(tag = "k", rename_all = "snake_case")]
    enum Signal {
        /// An event was logged. Carries the event, so a subscriber that is up
        /// to date can forward it without reading the log.
        Event { seq: u64, name: String, data: Value },
        /// The run's stream is finished.
        Ended,
        /// A cancel was requested.
        Cancel,
    }

    fn topic(run_id: &str) -> String {
        format!("agui:run:{run_id}")
    }

    /// How often a subscriber re-reads the log when nothing wakes it: the whole
    /// mechanism without a cable, a safety net for a missed signal with one.
    const POLL: Duration = Duration::from_millis(250);
    const POLL_WITH_CABLE: Duration = Duration::from_secs(2);
    /// Likewise for the owning node's check for a cancel request.
    const CANCEL_POLL: Duration = Duration::from_secs(1);
    const CANCEL_POLL_WITH_CABLE: Duration = Duration::from_secs(5);

    impl DbRunHub {
        /// Build a DB-backed hub over `db`. Subscribers follow a run by polling
        /// its event log; add [`with_cable`](Self::with_cable) to have them
        /// woken instead.
        #[must_use]
        pub fn new(db: DatabaseConnection) -> Self {
            Self {
                db,
                seqs: tokio::sync::Mutex::new(HashMap::new()),
                cable: None,
            }
        }

        /// Announce each event, cancel and finish over `cable`, and have
        /// subscribers wait on those announcements rather than poll.
        ///
        /// The event log stays the source of truth: a subscription replays from
        /// it, and falls back to it whenever an announcement is missed or out
        /// of order, so the cable only has to be fast, not reliable.
        #[must_use]
        pub fn with_cable(mut self, cable: Option<Cable>) -> Self {
            self.cable = cable;
            self
        }

        /// Tell the other nodes; a failure is logged, never raised — the log
        /// and the polling fallback cover a signal that does not arrive.
        async fn signal(&self, run_id: &str, signal: &Signal) {
            if let Some(cable) = &self.cable {
                if let Err(err) = cable.publish_json(&topic(run_id), signal).await {
                    tracing::warn!(target: "loco_rs::agui", error = %err, run_id, "run hub signal failed");
                }
            }
        }

        async fn listen(&self, run_id: &str) -> Option<Subscription> {
            let cable = self.cable.as_ref()?;
            match cable.subscribe(&topic(run_id)).await {
                Ok(sub) => Some(sub),
                Err(err) => {
                    tracing::warn!(target: "loco_rs::agui", error = %err, run_id, "run hub cable subscribe failed; polling");
                    None
                }
            }
        }
    }

    fn decode(bytes: &[u8]) -> Option<Signal> {
        serde_json::from_slice(bytes).ok()
    }

    #[async_trait]
    impl RunHub for DbRunHub {
        async fn start(&self, run_id: &str) -> Result<RunHandle> {
            // A run normally already has its task row (`task::submit`); a caller
            // using the hub on its own gets a bare one.
            if find_run(&self.db, run_id).await.is_none() {
                agent_runs::ActiveModel {
                    pid: Set(Uuid::new_v4()),
                    run_id: Set(run_id.to_string()),
                    status: Set(TaskState::Submitted.as_stored().to_string()),
                    cancel_requested: Set(false),
                    last_seq: Set(0),
                    created_at: Set(task::now()),
                    status_at: Set(Some(task::now())),
                    task_id: Set(Some(run_id.to_string())),
                    ..Default::default()
                }
                .insert(&self.db)
                .await?;
            }
            // Forget any sequence left from an earlier attempt on this node; the
            // next publish re-seeds from the log.
            self.seqs.lock().await.remove(run_id);

            // Watch for a cancel requested on another node and flip the local
            // token: told over the cable when there is one, and by checking the
            // task record either way.
            let cancel = CancellationToken::new();
            let token = cancel.clone();
            let db = self.db.clone();
            let rid = run_id.to_string();
            let mut signals = self.listen(run_id).await;
            tokio::spawn(async move {
                loop {
                    if token.is_cancelled() {
                        break;
                    }
                    match &mut signals {
                        None => tokio::time::sleep(CANCEL_POLL).await,
                        Some(sub) => {
                            match tokio::time::timeout(CANCEL_POLL_WITH_CABLE, sub.recv()).await {
                                // An event is no reason to look at the record.
                                Ok(Some(bytes))
                                    if matches!(decode(&bytes), Some(Signal::Event { .. })) =>
                                {
                                    continue
                                }
                                // The cable went away: keep watching by polling.
                                Ok(None) => signals = None,
                                _ => {}
                            }
                        }
                    }
                    let row = find_run(&db, &rid).await;
                    if row.as_ref().is_some_and(|r| r.cancel_requested) {
                        token.cancel();
                        break;
                    }
                    // The run settled (possibly on another node). Stop watching
                    // so a node that only registered the run — e.g. a web node
                    // in worker mode — doesn't leak this task.
                    if row.is_some() && stream_ended(row.as_ref()) {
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
            let seq = {
                let mut seqs = self.seqs.lock().await;
                let last = match seqs.get(run_id) {
                    Some(last) => *last,
                    None => last_logged_seq(&self.db, run_id).await?,
                };
                seqs.insert(run_id.to_string(), last + 1);
                last + 1
            };
            let he = HubEvent::from_event(seq as u64, ev);
            // Log first: a subscriber told of an event must be able to find it.
            agent_events::ActiveModel {
                pid: Set(Uuid::new_v4()),
                run_id: Set(run_id.to_string()),
                seq: Set(seq),
                name: Set(he.name.clone()),
                payload: Set(Some(he.data.clone())),
                ..Default::default()
            }
            .insert(&self.db)
            .await?;
            self.signal(
                run_id,
                &Signal::Event {
                    seq: he.seq,
                    name: he.name,
                    data: he.data,
                },
            )
            .await;
            Ok(())
        }

        async fn subscribe(&self, run_id: &str, since: u64) -> Result<HubEventStream> {
            let (tx, rx) = tokio::sync::mpsc::channel::<HubEvent>(256);
            let db = self.db.clone();
            let rid = run_id.to_string();
            // Listen before reading the log, so nothing published in between is
            // missed: it is either in the read or in the subscription.
            let mut signals = self.listen(run_id).await;
            tokio::spawn(async move {
                let mut last = i64::try_from(since).unwrap_or(0);
                loop {
                    // Catch up from the log. Read the run's state *before* the
                    // events: if it has already settled, every event it produced
                    // is in this read.
                    let ended = stream_ended(find_run(&db, &rid).await.as_ref());
                    let events = agent_events::Entity::find()
                        .filter(agent_events::Column::RunId.eq(&rid))
                        .filter(agent_events::Column::Seq.gt(last))
                        .order_by_asc(agent_events::Column::Seq)
                        .all(&db)
                        .await
                        .unwrap_or_default();
                    for e in events {
                        last = e.seq;
                        let he = HubEvent {
                            seq: e.seq as u64,
                            name: e.name,
                            data: e.payload.unwrap_or(Value::Null),
                        };
                        if tx.send(he).await.is_err() {
                            return; // client gone
                        }
                    }
                    // Also stop when the client went away during a quiet spell.
                    if ended || tx.is_closed() {
                        return;
                    }

                    // Wait for news. Without a cable, that is just the next poll.
                    let Some(sub) = &mut signals else {
                        tokio::time::sleep(POLL).await;
                        continue;
                    };
                    // With one: forward events as they are announced, for as
                    // long as they arrive in order, and go back to the log for
                    // anything else — a gap, the end, a quiet spell.
                    loop {
                        let news = tokio::select! {
                            news = sub.recv() => news,
                            () = tokio::time::sleep(POLL_WITH_CABLE) => break,
                            () = tx.closed() => return,
                        };
                        let Some(bytes) = news else {
                            // The cable went away: poll from here on.
                            signals = None;
                            break;
                        };
                        match decode(&bytes) {
                            Some(Signal::Event { seq, name, data }) => {
                                let seq_i = i64::try_from(seq).unwrap_or(i64::MAX);
                                if seq_i <= last {
                                    continue; // already delivered from the log
                                }
                                if seq_i != last + 1 {
                                    break; // missed one: read the log
                                }
                                last = seq_i;
                                if tx.send(HubEvent { seq, name, data }).await.is_err() {
                                    return;
                                }
                            }
                            Some(Signal::Cancel) => {}
                            Some(Signal::Ended) | None => break,
                        }
                    }
                }
            });
            Ok(channel_stream(rx))
        }

        async fn cancel(&self, run_id: &str) -> Result<bool> {
            let requested = task::request_cancel(&self.db, run_id).await?;
            if requested {
                self.signal(run_id, &Signal::Cancel).await;
            }
            Ok(requested)
        }

        async fn finish(&self, run_id: &str) -> Result<()> {
            let produced = self.seqs.lock().await.remove(run_id);
            if let Some(seq) = produced {
                agent_runs::Entity::update_many()
                    .col_expr(agent_runs::Column::LastSeq, Expr::value(seq))
                    .filter(agent_runs::Column::RunId.eq(run_id))
                    .exec(&self.db)
                    .await?;
            }
            // Close a run whose driver never reported an outcome, so its
            // subscribers stop tailing.
            task::close_unsettled(&self.db, run_id).await?;
            // After the record says so: a subscriber told the run has ended
            // checks the record.
            self.signal(run_id, &Signal::Ended).await;
            Ok(())
        }
    }
}

#[cfg(feature = "with-db")]
pub use db::{run_hub, DbRunHub};

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;
    use crate::agui::protocol::{AgentEvent, RunOutcome};

    fn text(delta: &str) -> AgentEvent {
        AgentEvent::TextMessageContent {
            message_id: "m1".into(),
            delta: delta.into(),
        }
    }

    #[tokio::test]
    async fn replays_buffered_then_tails_live() {
        let hub = InMemoryRunHub::default();
        hub.start("r1").await.unwrap();
        hub.publish("r1", &text("a")).await.unwrap();
        hub.publish("r1", &text("b")).await.unwrap();

        // Resume from seq 1 -> should see seq 2 (b) on replay, then live seq 3.
        let mut stream = hub.subscribe("r1", 1).await.unwrap();
        hub.publish("r1", &text("c")).await.unwrap();

        let first = stream.next().await.unwrap();
        assert_eq!(first.seq, 2);
        assert_eq!(first.data["delta"], "b");
        let second = stream.next().await.unwrap();
        assert_eq!(second.seq, 3);
        assert_eq!(second.data["delta"], "c");
    }

    #[tokio::test]
    async fn subscribe_from_zero_replays_all() {
        let hub = InMemoryRunHub::default();
        hub.start("r1").await.unwrap();
        hub.publish("r1", &text("a")).await.unwrap();
        hub.publish("r1", &text("b")).await.unwrap();
        let mut stream = hub.subscribe("r1", 0).await.unwrap();
        assert_eq!(stream.next().await.unwrap().seq, 1);
        assert_eq!(stream.next().await.unwrap().seq, 2);
    }

    #[tokio::test]
    async fn cancel_flips_token() {
        let hub = InMemoryRunHub::default();
        let handle = hub.start("r1").await.unwrap();
        assert!(!handle.cancel.is_cancelled());
        assert!(hub.cancel("r1").await.unwrap());
        assert!(handle.cancel.is_cancelled());
        // Unknown run.
        assert!(!hub.cancel("nope").await.unwrap());
    }

    #[tokio::test]
    async fn hub_sink_publishes() {
        let hub: Arc<dyn RunHub> = Arc::new(InMemoryRunHub::default());
        hub.start("r1").await.unwrap();
        let sink = HubSink::new(hub.clone(), "r1");
        sink.emit(AgentEvent::RunFinished {
            thread_id: "t".into(),
            run_id: "r1".into(),
            outcome: RunOutcome::Success,
            interrupt: None,
        })
        .await
        .unwrap();
        let mut stream = hub.subscribe("r1", 0).await.unwrap();
        assert_eq!(stream.next().await.unwrap().name, "RUN_FINISHED");
    }

    #[cfg(feature = "with-db")]
    mod db {
        use std::time::Duration;

        use futures_util::StreamExt;

        use super::text;
        use crate::agui::hub::{DbRunHub, HubEvent, RunHub};
        use crate::agui::protocol::{AgentEvent, RunOutcome};
        use crate::agui::task::{self, tests::db_with_run_tables, NewTask, TaskSink, TaskState};
        use crate::agui::transport::EventSink;
        use crate::agui::HubSink;

        async fn collect(hub: &DbRunHub, run_id: &str, since: u64) -> Vec<HubEvent> {
            let stream = hub.subscribe(run_id, since).await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), stream.collect::<Vec<_>>())
                .await
                .expect("stream ends once the run settles")
        }

        #[tokio::test]
        async fn a_run_picked_up_again_continues_the_sequence() {
            let db = db_with_run_tables().await;
            // First attempt publishes two events and dies without finishing.
            let first = DbRunHub::new(db.clone());
            first.start("r").await.unwrap();
            first.publish("r", &text("a")).await.unwrap();
            first.publish("r", &text("b")).await.unwrap();

            // The retry — on another node, or after `start` on the same one.
            for hub in [DbRunHub::new(db.clone()), first] {
                hub.start("r").await.unwrap();
                hub.publish("r", &text("c")).await.unwrap();
            }
            let retry = DbRunHub::new(db);
            retry.finish("r").await.unwrap();

            let seqs: Vec<u64> = collect(&retry, "r", 0)
                .await
                .iter()
                .map(|e| e.seq)
                .collect();
            assert_eq!(seqs, [1, 2, 3, 4]);
        }

        /// The cable shared by a test's "nodes": in-memory, or — when the suite
        /// runs on Postgres — loco's Postgres cable on that database.
        async fn cable() -> crate::cable::Cable {
            #[cfg(feature = "cable_pg")]
            if let Ok(uri) = std::env::var("AGUI_TEST_DATABASE_URL") {
                let cfg = crate::config::PostgresCableConfig {
                    uri,
                    polling_interval_ms: 100,
                    retention_minutes: 60,
                    dangerously_flush: false,
                };
                return crate::cable::Cable::from_arc(
                    crate::cable::pg::create_provider(&cfg)
                        .await
                        .expect("postgres cable"),
                );
            }
            crate::cable::Cable::new(crate::cable::inmem::InMemPubSub::default())
        }

        /// The next event of `stream`, which must come well inside the
        /// with-cable fallback poll — i.e. it was delivered by the cable.
        async fn promptly(stream: &mut crate::agui::hub::HubEventStream) -> HubEvent {
            tokio::time::timeout(Duration::from_millis(1000), stream.next())
                .await
                .expect("event arrives over the cable, not on the fallback poll")
                .expect("stream is open")
        }

        #[test]
        fn cable_delivery_is_its_own_hub_kind() {
            use crate::config::HubConfig;
            let kind = |k: &str| {
                serde_json::from_value::<HubConfig>(serde_json::json!({ "kind": k })).unwrap()
            };
            assert!(matches!(kind("cable"), HubConfig::Cable));
            // A config that always writes `uri` (from an env var that may be
            // empty) still parses for the kinds that do not use it.
            for k in ["postgres", "in_mem", "cable", "redis"] {
                serde_json::from_value::<HubConfig>(serde_json::json!({ "kind": k, "uri": "" }))
                    .unwrap_or_else(|e| panic!("{k}: {e}"));
            }
            let yaml: HubConfig = serde_yaml::from_str("kind: postgres\nuri: \"\"\n").unwrap();
            assert!(matches!(yaml, HubConfig::Postgres));
            // The existing kinds keep their meaning (and keep polling).
            assert!(matches!(kind("postgres"), HubConfig::Postgres));
            assert!(matches!(kind("redis"), HubConfig::Redis(_)));
            let with_uri: HubConfig = serde_json::from_value(
                serde_json::json!({ "kind": "redis", "uri": "redis://cache:6379" }),
            )
            .unwrap();
            assert!(
                matches!(with_uri, HubConfig::Redis(c) if c.uri.as_deref() == Some("redis://cache:6379"))
            );
        }

        #[tokio::test]
        async fn with_a_cable_subscribers_are_told_not_polling() {
            let db = db_with_run_tables().await;
            let shared = cable().await;
            // Two nodes: one producing the run, one serving a subscriber.
            let producer = DbRunHub::new(db.clone()).with_cable(Some(shared.clone()));
            let server = DbRunHub::new(db.clone()).with_cable(Some(shared));
            producer.start("r").await.unwrap();
            producer.publish("r", &text("before")).await.unwrap();

            // What was logged before subscribing is replayed.
            let mut stream = server.subscribe("r", 0).await.unwrap();
            assert_eq!(promptly(&mut stream).await.seq, 1);
            // Give the subscriber time to finish catching up and start waiting,
            // so what follows can only reach it as an announcement.
            tokio::time::sleep(Duration::from_millis(300)).await;
            producer.publish("r", &text("live one")).await.unwrap();
            producer.publish("r", &text("live two")).await.unwrap();
            let one = promptly(&mut stream).await;
            let two = promptly(&mut stream).await;
            assert_eq!((one.seq, two.seq), (2, 3));
            assert_eq!(two.data["delta"], "live two");

            // The end is announced too.
            producer.finish("r").await.unwrap();
            let rest = tokio::time::timeout(Duration::from_millis(1000), stream.next())
                .await
                .expect("stream ends promptly");
            assert!(rest.is_none());
        }

        #[tokio::test]
        async fn a_missed_announcement_is_recovered_from_the_log() {
            use sea_orm::{ActiveModelTrait, Set};

            use crate::agui::entities::agent_events;

            let db = db_with_run_tables().await;
            let shared = cable().await;
            let producer = DbRunHub::new(db.clone()).with_cable(Some(shared.clone()));
            let server = DbRunHub::new(db.clone()).with_cable(Some(shared.clone()));
            producer.start("r").await.unwrap();
            producer.publish("r", &text("one")).await.unwrap();
            let mut stream = server.subscribe("r", 0).await.unwrap();
            assert_eq!(promptly(&mut stream).await.seq, 1);
            tokio::time::sleep(Duration::from_millis(300)).await;

            // Event 2 reaches the log but its announcement is lost...
            let he = HubEvent::from_event(2, &text("two"));
            agent_events::ActiveModel {
                pid: Set(uuid::Uuid::new_v4()),
                run_id: Set("r".to_string()),
                seq: Set(2),
                name: Set(he.name),
                payload: Set(Some(he.data)),
                ..Default::default()
            }
            .insert(&db)
            .await
            .unwrap();
            // ...and a producer that restarted (so re-seeds its sequence from
            // the log) announces event 3. The subscriber sees the gap and reads
            // the log: both arrive, in order, exactly once.
            let restarted = DbRunHub::new(db.clone()).with_cable(Some(shared));
            restarted.publish("r", &text("three")).await.unwrap();
            let two = promptly(&mut stream).await;
            let three = promptly(&mut stream).await;
            assert_eq!((two.seq, three.seq), (2, 3));
            assert_eq!(two.data["delta"], "two");
            assert_eq!(three.data["delta"], "three");
        }

        #[tokio::test]
        async fn a_cancel_reaches_the_owning_node_over_the_cable() {
            let db = db_with_run_tables().await;
            let shared = cable().await;
            let owner = DbRunHub::new(db.clone()).with_cable(Some(shared.clone()));
            let web = DbRunHub::new(db).with_cable(Some(shared));
            let handle = owner.start("r").await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;

            assert!(web.cancel("r").await.unwrap());
            // Well inside the owner's fallback check of the record.
            tokio::time::timeout(Duration::from_millis(1000), handle.cancel.cancelled())
                .await
                .expect("the owner hears the cancel over the cable");
        }

        #[tokio::test]
        async fn finish_closes_a_run_nobody_settled() {
            let db = db_with_run_tables().await;
            let hub = DbRunHub::new(db.clone());
            hub.start("plain").await.unwrap();
            hub.publish("plain", &text("x")).await.unwrap();
            hub.finish("plain").await.unwrap();
            let task = task::get(&db, "plain").await.unwrap().unwrap();
            assert_eq!(task.state, TaskState::Completed);

            hub.start("stopped").await.unwrap();
            assert!(hub.cancel("stopped").await.unwrap());
            hub.finish("stopped").await.unwrap();
            let task = task::get(&db, "stopped").await.unwrap().unwrap();
            assert_eq!(task.state, TaskState::Canceled);
            // A cancel after the fact changes nothing.
            assert!(!hub.cancel("stopped").await.unwrap());
        }

        #[tokio::test]
        async fn stream_ends_when_the_run_pauses_for_input() {
            let db = db_with_run_tables().await;
            task::submit(
                &db,
                NewTask {
                    run_id: "ask".into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let hub = std::sync::Arc::new(DbRunHub::new(db.clone()));
            hub.start("ask").await.unwrap();
            let sink = TaskSink::new(HubSink::new(hub.clone(), "ask"), db.clone(), "ask");
            sink.emit(text("need approval")).await.unwrap();
            sink.emit(AgentEvent::RunFinished {
                thread_id: "t".into(),
                run_id: "ask".into(),
                outcome: RunOutcome::Interrupt,
                interrupt: None,
            })
            .await
            .unwrap();
            hub.finish("ask").await.unwrap();

            let events = collect(&hub, "ask", 0).await;
            assert_eq!(events.last().unwrap().name, "RUN_FINISHED");
            assert!(matches!(
                events.last().unwrap().to_event(),
                Some(AgentEvent::RunFinished { .. })
            ));
            // `finish` leaves the paused state alone.
            let task = task::get(&db, "ask").await.unwrap().unwrap();
            assert_eq!(task.state, TaskState::InputRequired);
            assert_eq!(task.result.as_deref(), Some("need approval"));
        }
    }
}
