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
//! - [`SharedRunHub`] (here, behind `with-db`) — multi-node: live events over
//!   the app's [cable](crate::cable), plus a compact snapshot of the run on its
//!   task record that late or reconnecting subscribers are resynced from.
//!   [`run_hub`] picks between them from the `agui.hub` config.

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

    /// Stop the hub's background work and end every open subscription stream,
    /// so SSE responses close and graceful shutdown can finish. Runs
    /// themselves are not cancelled: a run still in flight is recovered by its
    /// task record's lease (see [`task::LEASE`](crate::agui::task::LEASE)) or
    /// retried by the queue. Called by [`agui::shutdown`](crate::agui::shutdown).
    /// Idempotent; the default does nothing.
    fn shutdown(&self) {}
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
    fn shutdown(&self) {
        (**self).shutdown();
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

    fn shutdown(&self) {
        // Dropping the runs drops their broadcast senders, which ends every
        // live subscription stream.
        self.inner.runs.lock().expect("run hub mutex").clear();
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

// ---------------------------------------------------------------------------
// Shared (multi-node) backend + hub selection
// ---------------------------------------------------------------------------

/// Name of the [`AgentEvent::Custom`] event a hub sends when what follows
/// **replaces** what the subscriber has of the run so far, instead of adding
/// to it. A client drops its picture of the run in progress and rebuilds it
/// from the events after this one.
pub const STREAM_RESET: &str = "stream_reset";

/// A run's events so far, compacted: consecutive deltas of the same text
/// message, thinking block or tool-call argument stream are merged into one
/// event. Replaying it produces the same end state as replaying every event,
/// in far fewer events — this is what a subscriber that joins late is sent.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Replay(Vec<AgentEvent>);

impl Replay {
    /// Add an event, merging it into the previous one where that loses nothing.
    pub fn push(&mut self, ev: &AgentEvent) {
        match (self.0.last_mut(), ev) {
            (
                Some(AgentEvent::TextMessageContent { message_id, delta }),
                AgentEvent::TextMessageContent {
                    message_id: id,
                    delta: more,
                },
            ) if message_id == id => delta.push_str(more),
            (
                Some(AgentEvent::ThinkingContent { message_id, delta }),
                AgentEvent::ThinkingContent {
                    message_id: id,
                    delta: more,
                },
            ) if message_id == id => delta.push_str(more),
            (
                Some(AgentEvent::ToolCallArgs {
                    tool_call_id,
                    delta,
                }),
                AgentEvent::ToolCallArgs {
                    tool_call_id: id,
                    delta: more,
                },
            ) if tool_call_id == id => delta.push_str(more),
            // A run that starts again (a retried job) starts its picture again.
            (Some(_), AgentEvent::RunStarted { .. }) => {
                self.0.clear();
                self.0.push(ev.clone());
            }
            _ => self.0.push(ev.clone()),
        }
    }

    /// The compacted events, oldest first.
    #[must_use]
    pub fn events(&self) -> &[AgentEvent] {
        &self.0
    }

    /// Whether nothing has been recorded.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The stored form: a JSON array of events.
    #[must_use]
    pub fn to_json(&self) -> Value {
        serde_json::to_value(&self.0).unwrap_or(Value::Null)
    }

    /// Read the stored form; anything unreadable is an empty replay.
    #[must_use]
    pub fn from_json(value: Option<&Value>) -> Self {
        Self(
            value
                .and_then(|v| serde_json::from_value(v.clone()).ok())
                .unwrap_or_default(),
        )
    }
}

#[cfg(feature = "with-db")]
mod db {
    use std::collections::HashMap;
    use std::sync::{Arc, OnceLock};
    use std::time::{Duration, Instant};

    use async_trait::async_trait;
    use sea_orm::sea_query::Expr;
    use sea_orm::{
        ActiveModelTrait, ColumnTrait, DatabaseConnection, EntityTrait, QueryFilter, QueryOrder,
        Set,
    };
    use serde_json::Value;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use super::{
        channel_stream, HubEvent, HubEventStream, Replay, RunHandle, RunHub, STREAM_RESET,
    };
    use crate::agui::entities::agent_runs;
    use crate::agui::protocol::AgentEvent;
    use crate::agui::task::{self, TaskState};
    use crate::app::AppContext;
    use crate::cable::{Cable, Subscription};
    use crate::config::HubConfig;
    use crate::Result;

    /// Process-wide run hub, selected once from `agui.hub` config.
    static HUB: OnceLock<Arc<dyn RunHub>> = OnceLock::new();

    /// The run hub for this app: in-memory for a single process, or the
    /// [`SharedRunHub`] when `agui.hub.kind` is `cable` (multi-node).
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
                HubConfig::Cable => {
                    if ctx.cable.is_none() {
                        tracing::warn!(
                            target: "loco_rs::agui",
                            "agui.hub.kind=cable but no `cable:` is configured: runs will stream \
                             in coarse steps (from the task record) instead of live"
                        );
                    }
                    Arc::new(SharedRunHub::new(ctx.db.clone(), ctx.cable.clone()))
                }
            }
        })
        .clone()
    }

    /// What nodes tell each other about a run over the [cable](crate::cable).
    #[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
    #[serde(tag = "k", rename_all = "snake_case")]
    enum Signal {
        /// An event, as it happens.
        Event { seq: u64, name: String, data: Value },
        /// The run's picture was started again (a retried run): resync.
        Reset,
        /// The run's stream is finished.
        Ended,
        /// A cancel was requested.
        Cancel,
    }

    fn topic(run_id: &str) -> String {
        format!("agui:run:{run_id}")
    }

    /// How long the producer lets unsaved events accumulate before it saves the
    /// run's snapshot.
    const SNAPSHOT_EVERY: Duration = Duration::from_millis(750);
    /// How often a subscriber checks the snapshot when nothing arrives: the
    /// safety net for a missed signal with a cable, the whole mechanism without.
    const CHECK_WITH_CABLE: Duration = Duration::from_millis(1500);
    const CHECK_WITHOUT_CABLE: Duration = Duration::from_millis(500);
    /// Likewise for the owning node's check for a cancel request.
    const CANCEL_CHECK_WITH_CABLE: Duration = Duration::from_secs(5);
    const CANCEL_CHECK_WITHOUT_CABLE: Duration = Duration::from_secs(1);

    /// A run this node is producing.
    struct Producing {
        seq: u64,
        replay: Replay,
        /// Sequence number the saved snapshot covers.
        saved: u64,
        saved_at: Instant,
        /// A delayed save is already scheduled.
        save_pending: bool,
    }

    /// The multi-node [`RunHub`].
    ///
    /// **State is durable; the stream is not.** A run's events are sent to
    /// subscribers over the app's [cable](crate::cable) as they happen and are
    /// never stored one by one. What is stored, on the run's task record, is a
    /// *snapshot*: the run so far, [compacted](Replay), saved at most every
    /// [`SNAPSHOT_EVERY`] and whenever the run settles. Streaming a run
    /// therefore costs the database about one small write a second, however
    /// fast the model produces text.
    ///
    /// A subscriber is sent the snapshot and then the live events after it. If
    /// it joins late, reconnects, or misses a live event, it is sent a
    /// [`STREAM_RESET`] followed by the current snapshot — its picture of the
    /// run is replaced, not patched — so it always converges on the truth
    /// without the hub keeping a per-event log. Any node can serve it.
    ///
    /// Without a cable, subscribers follow the snapshot alone: correct, but in
    /// steps of about half a second rather than token by token.
    ///
    /// Cancellation is recorded on the task record and announced over the
    /// cable; the node running the run watches both.
    pub struct SharedRunHub {
        db: DatabaseConnection,
        cable: Option<Cable>,
        producing: Arc<tokio::sync::Mutex<HashMap<String, Producing>>>,
        /// Cancelled by [`RunHub::shutdown`]: ends the watcher and subscriber
        /// tasks this hub spawned.
        shutdown: CancellationToken,
    }

    /// Drive `task` until it finishes or `shutdown` fires, whichever is first.
    /// Dropping it on shutdown drops what it owns, so a subscriber's stream
    /// ends.
    async fn until_shutdown(
        shutdown: CancellationToken,
        task: impl std::future::Future<Output = ()>,
    ) {
        tokio::select! {
            () = shutdown.cancelled() => {}
            () = task => {}
        }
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

    async fn save_snapshot(db: &DatabaseConnection, run_id: &str, seq: u64, replay: &Replay) {
        let saved = agent_runs::Entity::update_many()
            .col_expr(agent_runs::Column::Snapshot, Expr::value(replay.to_json()))
            .col_expr(
                agent_runs::Column::LastSeq,
                Expr::value(i64::try_from(seq).unwrap_or(i64::MAX)),
            )
            .filter(agent_runs::Column::RunId.eq(run_id))
            // Never step backwards: a producer that was presumed dead and
            // saves late must not overwrite what its successor has saved.
            .filter(agent_runs::Column::LastSeq.lt(i64::try_from(seq).unwrap_or(i64::MAX)))
            .exec(db)
            .await;
        if let Err(err) = saved {
            tracing::warn!(target: "loco_rs::agui", error = %err, run_id, "run snapshot not saved");
        }
    }

    fn decode(bytes: &[u8]) -> Option<Signal> {
        serde_json::from_slice(bytes).ok()
    }

    impl SharedRunHub {
        /// A hub over `db`, sending live events over `cable` when there is one.
        #[must_use]
        pub fn new(db: DatabaseConnection, cable: Option<Cable>) -> Self {
            Self {
                db,
                cable,
                producing: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
                shutdown: CancellationToken::new(),
            }
        }

        /// Tell the other nodes; a failure is logged, never raised — the
        /// snapshot covers a signal that does not arrive.
        async fn signal(&self, run_id: &str, signal: &Signal) {
            if let Some(cable) = &self.cable
                && let Err(err) = cable.publish_json(&topic(run_id), signal).await
            {
                tracing::warn!(target: "loco_rs::agui", error = %err, run_id, "run hub signal failed");
            }
        }

        async fn listen(&self, run_id: &str) -> Option<Subscription> {
            let cable = self.cable.as_ref()?;
            match cable.subscribe(&topic(run_id)).await {
                Ok(sub) => Some(sub),
                Err(err) => {
                    tracing::warn!(target: "loco_rs::agui", error = %err, run_id, "run hub cable subscribe failed");
                    None
                }
            }
        }

        /// Save `run_id`'s snapshot now if it has unsaved events.
        async fn save_now(&self, run_id: &str) {
            let mut producing = self.producing.lock().await;
            if let Some(p) = producing.get_mut(run_id) {
                p.save_pending = false;
                if p.saved < p.seq {
                    save_snapshot(&self.db, run_id, p.seq, &p.replay).await;
                    p.saved = p.seq;
                    p.saved_at = Instant::now();
                }
            }
        }
    }

    #[async_trait]
    impl RunHub for SharedRunHub {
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
            // Forget anything left from an earlier attempt on this node; the
            // next publish picks the run up from its snapshot.
            self.producing.lock().await.remove(run_id);

            // Watch for a cancel requested on another node and flip the local
            // token: told over the cable when there is one, and by checking the
            // task record either way.
            let cancel = CancellationToken::new();
            let token = cancel.clone();
            let db = self.db.clone();
            let rid = run_id.to_string();
            let mut signals = self.listen(run_id).await;
            let shutdown = self.shutdown.clone();
            tokio::spawn(until_shutdown(shutdown, async move {
                loop {
                    if token.is_cancelled() {
                        break;
                    }
                    match &mut signals {
                        None => tokio::time::sleep(CANCEL_CHECK_WITHOUT_CABLE).await,
                        Some(sub) => {
                            match tokio::time::timeout(CANCEL_CHECK_WITH_CABLE, sub.recv()).await {
                                // An event is no reason to look at the record.
                                Ok(Some(bytes))
                                    if matches!(decode(&bytes), Some(Signal::Event { .. })) =>
                                {
                                    continue
                                }
                                // The cable went away: keep watching the record.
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
            }));

            Ok(RunHandle {
                run_id: run_id.to_string(),
                cancel,
            })
        }

        async fn publish(&self, run_id: &str, ev: &AgentEvent) -> Result<()> {
            let (event, reset, save_later) = {
                let mut producing = self.producing.lock().await;
                if !producing.contains_key(run_id) {
                    // First event of this run on this node: carry on from what
                    // an earlier attempt saved, so sequence numbers only grow.
                    let row = find_run(&self.db, run_id).await;
                    let seq = row
                        .as_ref()
                        .map_or(0, |r| u64::try_from(r.last_seq).unwrap_or(0));
                    producing.insert(
                        run_id.to_string(),
                        Producing {
                            seq,
                            replay: Replay::from_json(
                                row.as_ref().and_then(|r| r.snapshot.as_ref()),
                            ),
                            saved: seq,
                            saved_at: Instant::now(),
                            save_pending: false,
                        },
                    );
                }
                let p = producing.get_mut(run_id).expect("just inserted");
                // A run starting again over an earlier attempt's events.
                let reset = matches!(ev, AgentEvent::RunStarted { .. }) && !p.replay.is_empty();
                p.seq += 1;
                p.replay.push(ev);
                let event = HubEvent::from_event(p.seq, ev);

                // Save at once at the points a late subscriber most needs to be
                // exact about — the run settling, a tool call — and otherwise
                // no more often than `SNAPSHOT_EVERY`.
                let milestone = matches!(
                    ev,
                    AgentEvent::RunFinished { .. }
                        | AgentEvent::RunError { .. }
                        | AgentEvent::ToolCallStart { .. }
                        | AgentEvent::ToolCallResult { .. }
                );
                let mut save_later = false;
                if milestone || p.saved_at.elapsed() >= SNAPSHOT_EVERY {
                    save_snapshot(&self.db, run_id, p.seq, &p.replay).await;
                    p.saved = p.seq;
                    p.saved_at = Instant::now();
                } else if !p.save_pending {
                    p.save_pending = true;
                    save_later = true;
                }
                (event, reset, save_later)
            };
            if save_later {
                // So the last events before a quiet spell are saved too.
                let hub = Self {
                    db: self.db.clone(),
                    cable: None,
                    producing: self.producing.clone(),
                    shutdown: self.shutdown.clone(),
                };
                let rid = run_id.to_string();
                tokio::spawn(async move {
                    // On shutdown, save now rather than wait out the delay.
                    tokio::select! {
                        () = tokio::time::sleep(SNAPSHOT_EVERY) => {}
                        () = hub.shutdown.cancelled() => {}
                    }
                    hub.save_now(&rid).await;
                });
            }
            if reset {
                self.signal(run_id, &Signal::Reset).await;
            }
            self.signal(
                run_id,
                &Signal::Event {
                    seq: event.seq,
                    name: event.name,
                    data: event.data,
                },
            )
            .await;
            Ok(())
        }

        async fn subscribe(&self, run_id: &str, since: u64) -> Result<HubEventStream> {
            let (tx, rx) = tokio::sync::mpsc::channel::<HubEvent>(256);
            let db = self.db.clone();
            let rid = run_id.to_string();
            // Listen before reading the snapshot, so nothing published in
            // between is missed: it is either in the read or in the subscription.
            let mut signals = self.listen(run_id).await;
            let shutdown = self.shutdown.clone();
            tokio::spawn(until_shutdown(shutdown, async move {
                // The last sequence number this subscriber has.
                let mut last = since;
                // The run started over: what the subscriber has is void, and
                // live events are held back until it has been resynced.
                let mut stale = false;
                loop {
                    // Catch up from the snapshot whenever it is ahead of what the
                    // subscriber has. Read the run's state in the same read: if it
                    // has settled, its snapshot is complete.
                    let row = find_run(&db, &rid).await;
                    let ended = stream_ended(row.as_ref());
                    if let Some(row) = &row {
                        let saved = u64::try_from(row.last_seq).unwrap_or(0);
                        if saved > last {
                            let replay = Replay::from_json(row.snapshot.as_ref());
                            // The subscriber already has part of the run: what
                            // follows replaces it.
                            let mut events = Vec::new();
                            if last > 0 || stale {
                                events.push(AgentEvent::Custom {
                                    name: STREAM_RESET.to_string(),
                                    value: Value::Null,
                                });
                            }
                            events.extend(replay.events().iter().cloned());
                            for ev in &events {
                                if tx.send(HubEvent::from_event(saved, ev)).await.is_err() {
                                    return; // client gone
                                }
                            }
                            last = saved;
                            stale = false;
                        }
                    }
                    if ended || tx.is_closed() {
                        return;
                    }

                    // Wait for news. Without a cable, that is the next check of
                    // the snapshot.
                    let Some(sub) = &mut signals else {
                        tokio::time::sleep(CHECK_WITHOUT_CABLE).await;
                        continue;
                    };
                    // With one: forward events as they are announced, for as
                    // long as they arrive in order; go back to the snapshot for
                    // anything else — a gap, a reset, the end, a quiet spell.
                    loop {
                        let news = tokio::select! {
                            news = sub.recv() => news,
                            () = tokio::time::sleep(CHECK_WITH_CABLE) => break,
                            () = tx.closed() => return,
                        };
                        let Some(bytes) = news else {
                            // The cable went away: follow the snapshot from here.
                            signals = None;
                            break;
                        };
                        match decode(&bytes) {
                            Some(Signal::Event { seq, name, data }) => {
                                if seq <= last {
                                    continue; // already has it
                                }
                                if stale || seq != last + 1 {
                                    // Missed one. The snapshot will include it
                                    // within `SNAPSHOT_EVERY`; resync from there.
                                    tokio::time::sleep(Duration::from_millis(150)).await;
                                    break;
                                }
                                last = seq;
                                if tx.send(HubEvent { seq, name, data }).await.is_err() {
                                    return;
                                }
                            }
                            Some(Signal::Cancel) => {}
                            // A retried run: everything the subscriber has is
                            // void. Resync once the new attempt has saved.
                            Some(Signal::Reset) => {
                                stale = true;
                                break;
                            }
                            Some(Signal::Ended) | None => break,
                        }
                    }
                }
            }));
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
            // The run's last events, then its state: a subscriber that sees the
            // run settled must find the complete snapshot.
            self.save_now(run_id).await;
            self.producing.lock().await.remove(run_id);
            // Close a run whose driver never reported an outcome, so its
            // subscribers stop following it.
            task::close_unsettled(&self.db, run_id).await?;
            self.signal(run_id, &Signal::Ended).await;
            Ok(())
        }

        fn shutdown(&self) {
            self.shutdown.cancel();
        }
    }

    /// Shut down the process-wide hub selected by [`run_hub`], if one was
    /// created.
    pub fn shutdown_run_hub() {
        if let Some(hub) = HUB.get() {
            hub.shutdown();
        }
    }
}

#[cfg(feature = "with-db")]
pub use db::{run_hub, shutdown_run_hub, SharedRunHub};

/// The cable the agent tests' "nodes" share: loco's Redis cable when
/// `AGUI_TEST_REDIS_URL` is set, its Postgres cable when the suite runs on
/// Postgres (`AGUI_TEST_DATABASE_URL`), otherwise the in-memory one.
#[cfg(all(test, feature = "agui", feature = "with-db"))]
pub(crate) async fn test_cable() -> crate::cable::Cable {
    #[cfg(feature = "cable_redis")]
    if let Ok(uri) = std::env::var("AGUI_TEST_REDIS_URL") {
        let cfg = crate::config::RedisCableConfig { uri };
        return crate::cable::Cable::from_arc(
            crate::cable::redis::create_provider(&cfg)
                .await
                .expect("redis cable"),
        );
    }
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

    #[test]
    fn replay_merges_deltas_and_restarts_on_a_new_attempt() {
        use crate::agui::hub::Replay;
        let mut replay = Replay::default();
        let started = AgentEvent::RunStarted {
            thread_id: "t".into(),
            run_id: "r".into(),
        };
        replay.push(&started);
        replay.push(&text("Hel"));
        replay.push(&text("lo"));
        replay.push(&AgentEvent::ToolCallArgs {
            tool_call_id: "c".into(),
            delta: "{\"a\":".into(),
        });
        replay.push(&AgentEvent::ToolCallArgs {
            tool_call_id: "c".into(),
            delta: "1}".into(),
        });
        replay.push(&text("again"));
        assert_eq!(replay.events().len(), 4);
        assert!(matches!(
            &replay.events()[1],
            AgentEvent::TextMessageContent { delta, .. } if delta == "Hello"
        ));
        assert!(matches!(
            &replay.events()[2],
            AgentEvent::ToolCallArgs { delta, .. } if delta == "{\"a\":1}"
        ));
        // It survives being stored.
        assert_eq!(Replay::from_json(Some(&replay.to_json())), replay);
        // A retried run starts its picture again.
        replay.push(&started);
        assert_eq!(replay.events().len(), 1);
    }

    #[cfg(feature = "with-db")]
    mod db {
        use std::time::Duration;

        use futures_util::StreamExt;

        use super::text;
        use sea_orm::EntityTrait;

        use crate::agui::hub::{HubEvent, HubEventStream, RunHub, SharedRunHub, STREAM_RESET};
        use crate::agui::protocol::{AgentEvent, RunOutcome};
        use crate::agui::task::{self, tests::db_with_run_tables, NewTask, TaskSink, TaskState};
        use crate::agui::transport::EventSink;
        use crate::agui::HubSink;

        /// The cable shared by a test's "nodes": in-memory, or — when the suite
        /// runs on Postgres — loco's Postgres cable on that database.
        async fn cable() -> crate::cable::Cable {
            crate::agui::hub::test_cable().await
        }

        /// A run id of this test's own: the cable is shared, so tests must not
        /// publish under each other's topics.
        fn rid() -> String {
            format!("r-{}", uuid::Uuid::new_v4().simple())
        }

        async fn collect(hub: &SharedRunHub, run_id: &str, since: u64) -> Vec<HubEvent> {
            let stream = hub.subscribe(run_id, since).await.unwrap();
            tokio::time::timeout(Duration::from_secs(5), stream.collect::<Vec<_>>())
                .await
                .expect("stream ends once the run settles")
        }

        async fn promptly(stream: &mut HubEventStream) -> HubEvent {
            tokio::time::timeout(Duration::from_millis(1000), stream.next())
                .await
                .expect("delivered live, not on the fallback check")
                .expect("stream is open")
        }

        /// The text a subscriber ends up with: deltas appended, a reset
        /// discarding what came before it.
        fn rendered(events: &[HubEvent]) -> String {
            let mut out = String::new();
            for e in events {
                match e.to_event() {
                    Some(AgentEvent::Custom { name, .. }) if name == STREAM_RESET => out.clear(),
                    Some(AgentEvent::TextMessageContent { delta, .. }) => out.push_str(&delta),
                    _ => {}
                }
            }
            out
        }

        #[test]
        fn hub_kinds_parse_and_old_names_still_load() {
            use crate::config::HubConfig;
            let kind = |v: serde_json::Value| serde_json::from_value::<HubConfig>(v).unwrap();
            assert!(matches!(
                kind(serde_json::json!({ "kind": "in_mem" })),
                HubConfig::InMem
            ));
            for name in ["cable", "postgres", "redis"] {
                assert!(matches!(
                    kind(serde_json::json!({ "kind": name, "uri": "" })),
                    HubConfig::Cable
                ));
            }
            let yaml: HubConfig = serde_yaml::from_str("kind: postgres\n").unwrap();
            assert!(matches!(yaml, HubConfig::Cable));
        }

        #[tokio::test]
        async fn events_are_delivered_live_and_never_stored_one_by_one() {
            let r = &rid();
            let db = db_with_run_tables().await;
            let shared = cable().await;
            // Two nodes: one producing the run, one serving a subscriber.
            let producer = SharedRunHub::new(db.clone(), Some(shared.clone()));
            let server = SharedRunHub::new(db.clone(), Some(shared));
            producer.start(r).await.unwrap();
            let mut stream = server.subscribe(r, 0).await.unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;

            for word in ["one ", "two ", "three"] {
                producer.publish(r, &text(word)).await.unwrap();
            }
            let seqs = [
                promptly(&mut stream).await.seq,
                promptly(&mut stream).await.seq,
                promptly(&mut stream).await.seq,
            ];
            assert_eq!(seqs, [1, 2, 3]);

            // What is stored is the run so far, compacted: one event, not three.
            producer.finish(r).await.unwrap();
            let row = task::get(&db, r).await.unwrap().unwrap();
            assert_eq!(row.state, TaskState::Completed);
            let late = collect(&server, r, 0).await;
            assert_eq!(late.len(), 1);
            assert_eq!(rendered(&late), "one two three");
            // The live subscriber's stream ends too.
            let end = tokio::time::timeout(Duration::from_secs(3), stream.next()).await;
            assert!(end.expect("stream ends").is_none());
        }

        #[tokio::test]
        async fn a_late_or_reconnecting_subscriber_is_resynced_from_the_snapshot() {
            let r = &rid();
            let db = db_with_run_tables().await;
            let shared = cable().await;
            let producer = SharedRunHub::new(db.clone(), Some(shared.clone()));
            let server = SharedRunHub::new(db.clone(), Some(shared));
            producer.start(r).await.unwrap();
            producer.publish(r, &text("Hello ")).await.unwrap();
            producer.publish(r, &text("there")).await.unwrap();

            // A client that saw only the first event reconnects. However the
            // hub brings it up to date — the one event it missed, if the cable
            // still has it, or a reset and the run so far — it ends up with
            // exactly the run's text, and then follows live.
            let mut stream = server.subscribe(r, 1).await.unwrap();
            let mut got = vec![HubEvent::from_event(1, &text("Hello "))];
            while rendered(&got) != "Hello there" {
                let next = tokio::time::timeout(Duration::from_secs(4), stream.next())
                    .await
                    .unwrap_or_else(|_| panic!("not brought up to date; has {got:?}"))
                    .unwrap();
                got.push(next);
            }

            tokio::time::sleep(Duration::from_millis(200)).await;
            producer.publish(r, &text(", friend")).await.unwrap();
            got.push(promptly(&mut stream).await);
            assert_eq!(rendered(&got), "Hello there, friend");
        }

        #[tokio::test]
        async fn a_subscriber_that_missed_events_is_reset_to_the_snapshot() {
            let r = &rid();
            // No cable, so nothing can be delivered event by event: a client
            // that already has part of the run must be told to start over.
            let db = db_with_run_tables().await;
            let producer = SharedRunHub::new(db.clone(), None);
            producer.start(r).await.unwrap();
            producer.publish(r, &text("Hello ")).await.unwrap();
            producer.publish(r, &text("there")).await.unwrap();

            let mut stream = producer.subscribe(r, 1).await.unwrap();
            let first = tokio::time::timeout(Duration::from_secs(4), stream.next())
                .await
                .expect("resynced once the snapshot is saved")
                .unwrap();
            assert!(matches!(
                first.to_event(),
                Some(AgentEvent::Custom { name, .. }) if name == STREAM_RESET
            ));
            let mut got = vec![HubEvent::from_event(1, &text("Hello ")), first];
            got.push(promptly(&mut stream).await);
            assert_eq!(rendered(&got), "Hello there");
        }

        #[tokio::test]
        async fn without_a_cable_subscribers_follow_the_snapshot() {
            let r = &rid();
            let db = db_with_run_tables().await;
            let producer = SharedRunHub::new(db.clone(), None);
            let server = SharedRunHub::new(db.clone(), None);
            producer.start(r).await.unwrap();
            let mut stream = server.subscribe(r, 0).await.unwrap();
            let mut got = Vec::new();

            producer.publish(r, &text("first ")).await.unwrap();
            // Arrives once the producer has saved and the subscriber has looked.
            got.push(
                tokio::time::timeout(Duration::from_secs(4), stream.next())
                    .await
                    .expect("snapshot is followed")
                    .unwrap(),
            );
            assert_eq!(rendered(&got), "first ");

            producer.publish(r, &text("second")).await.unwrap();
            producer.finish(r).await.unwrap();
            let rest = tokio::time::timeout(Duration::from_secs(5), stream.collect::<Vec<_>>())
                .await
                .expect("stream ends when the run does");
            got.extend(rest);
            assert_eq!(rendered(&got), "first second");
        }

        /// An open stream must not outlive shutdown, or it would hold up the
        /// server's graceful shutdown for as long as its run lasts.
        #[tokio::test]
        async fn shutdown_ends_open_subscriptions() {
            let r = &rid();
            let db = db_with_run_tables().await;
            let hub = SharedRunHub::new(db, None);
            hub.start(r).await.unwrap();
            hub.publish(r, &text("working")).await.unwrap();
            let mut stream = hub.subscribe(r, 0).await.unwrap();

            // The run never settles, so only shutdown can end the stream.
            RunHub::shutdown(&hub);

            let drained = tokio::time::timeout(Duration::from_secs(5), async {
                while stream.next().await.is_some() {}
            })
            .await;
            assert!(drained.is_ok(), "shutdown must end the open stream");
        }

        #[tokio::test]
        async fn in_memory_shutdown_ends_open_subscriptions() {
            let hub = crate::agui::hub::InMemoryRunHub::default();
            hub.start("run").await.unwrap();
            let mut stream = hub.subscribe("run", 0).await.unwrap();

            RunHub::shutdown(&hub);

            let ended = tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await
                .expect("shutdown must end the open stream");
            assert!(ended.is_none());
        }

        #[tokio::test]
        async fn a_run_picked_up_again_continues_the_sequence_and_resets_subscribers() {
            let r = &rid();
            let db = db_with_run_tables().await;
            let shared = cable().await;
            let first = SharedRunHub::new(db.clone(), Some(shared.clone()));
            let started = AgentEvent::RunStarted {
                thread_id: "t".into(),
                run_id: r.to_string(),
            };
            first.start(r).await.unwrap();
            first.publish(r, &started).await.unwrap();
            first.publish(r, &text("half an ans")).await.unwrap();
            // Its snapshot gets saved; then the node dies.
            for _ in 0..100 {
                let stream = first.subscribe(r, 0).await.unwrap();
                drop(stream);
                let saved = crate::agui::entities::agent_runs::Entity::find()
                    .all(&db)
                    .await
                    .unwrap()
                    .into_iter()
                    .any(|row| row.run_id == *r && row.last_seq == 2);
                if saved {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            // A retried job runs the run again elsewhere.
            let second = SharedRunHub::new(db.clone(), Some(shared));
            second.start(r).await.unwrap();
            second.publish(r, &started).await.unwrap();
            second.publish(r, &text("the whole answer")).await.unwrap();
            second.finish(r).await.unwrap();

            let events = collect(&second, r, 0).await;
            // Sequence numbers went on from the first attempt's...
            assert!(events.iter().all(|e| e.seq == 4), "{events:?}");
            // ...and the run's picture is the second attempt's alone.
            assert_eq!(rendered(&events), "the whole answer");
        }

        #[tokio::test]
        async fn a_cancel_reaches_the_owning_node() {
            let r = &rid();
            let db = db_with_run_tables().await;
            let shared = cable().await;
            let owner = SharedRunHub::new(db.clone(), Some(shared.clone()));
            let web = SharedRunHub::new(db, Some(shared));
            let handle = owner.start(r).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;

            assert!(web.cancel(r).await.unwrap());
            // Well inside the owner's fallback check of the record.
            tokio::time::timeout(Duration::from_millis(1500), handle.cancel.cancelled())
                .await
                .expect("the owner hears the cancel over the cable");
        }

        #[tokio::test]
        async fn finish_closes_a_run_nobody_settled() {
            let db = db_with_run_tables().await;
            let hub = SharedRunHub::new(db.clone(), None);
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
            let hub = std::sync::Arc::new(SharedRunHub::new(db.clone(), None));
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
            // `finish` leaves the paused state alone.
            let task = task::get(&db, "ask").await.unwrap().unwrap();
            assert_eq!(task.state, TaskState::InputRequired);
            assert_eq!(task.result.as_deref(), Some("need approval"));
        }
    }
}
