//! # Task records — the durable state of a run
//!
//! Every run started through [`dispatch_run`](super::worker::dispatch_run) (the
//! HTTP controller, [`start_run`](super::worker::start_run), or an app's own
//! caller) has an [`AgentTask`]: a row in `agent_runs` saying which agent ran
//! for which conversation, what [state](TaskState) the run is in, and — once it
//! settles — the text it produced, the interrupt it is waiting on, or the error
//! it failed with.
//!
//! The record is a **projection of the run's event stream**, so it is
//! independent of the transport and of the run-hub backend: [`TaskSink`] wraps
//! the run's [`EventSink`], forwards every event unchanged, and applies the
//! lifecycle ones ([`AgentEvent::RunStarted`], [`AgentEvent::RunFinished`],
//! [`AgentEvent::RunError`]) to the row.
//!
//! This is what makes a run usable as asynchronous work: start it, keep the
//! run id, and later [`get`] it (or `GET conversations/{pid}/tasks/{run_id}`)
//! to learn whether it finished and with what.
//!
//! ```rust,ignore
//! let run = loco_rs::agui::start_run(&ctx, &registry, "report_writer", "Q3 report",
//!     Principal::default(), None).await?;
//! // ... later, from anywhere with a DB connection:
//! let task = loco_rs::agui::task::get(&ctx.db, &run.run_id).await?.ok_or(Error::NotFound)?;
//! if task.state == TaskState::Completed {
//!     println!("{}", task.result.unwrap_or_default());
//! }
//! ```
//!
//! ## States
//!
//! `submitted → working → completed | failed | canceled`, with `input_required`
//! when the run pauses on an interrupt (an approval gate or `ask_user`).
//! Answering the interrupt starts a new run; the paused task is then closed as
//! `completed` with [`AgentTask::resumed_by`] naming the run that continues it.
//!
//! ## One executor per run
//!
//! A run is executed by whichever node [`claim`]s its task — a conditional
//! update only one caller can win — so a job the queue delivers twice runs
//! once. The claimant then [`heartbeat`]s. A claimed run whose heartbeat is
//! older than [`LEASE`] is taken to be dead (its node crashed): a retried job
//! may claim it again, and it no longer holds its conversation
//! ([`expire_if_stale`]).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use sea_orm::sea_query::Expr;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, DatabaseConnection, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect, Set,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::entities::agent_runs;
use super::event::{AgentEvent, RunOutcome};
use super::transport::EventSink;
use crate::Result;

/// Stored `status` while a cancel has been requested but the run has not yet
/// acknowledged it. Reads as [`TaskState::Working`] with
/// [`AgentTask::cancel_requested`] set.
pub(crate) const CANCELLING: &str = "cancelling";

/// Where a run is in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    /// Accepted, not yet picked up (e.g. waiting on the worker queue).
    Submitted,
    /// The run loop is producing.
    Working,
    /// Paused on an interrupt; see [`AgentTask::interrupt`].
    InputRequired,
    /// Finished normally.
    Completed,
    /// Ended with an error; see [`AgentTask::error`].
    Failed,
    /// Stopped by an explicit cancel.
    Canceled,
    /// Refused before it started (e.g. its conversation was busy); see
    /// [`AgentTask::error`].
    Rejected,
}

impl TaskState {
    /// The value stored in `agent_runs.status`. These are the strings the run
    /// hub has always written, so rows from before the task record read back
    /// correctly.
    #[must_use]
    pub const fn as_stored(self) -> &'static str {
        match self {
            Self::Submitted => "submitted",
            Self::Working => "running",
            Self::InputRequired => "input_required",
            Self::Completed => "complete",
            Self::Failed => "errored",
            Self::Canceled => "cancelled",
            Self::Rejected => "rejected",
        }
    }

    /// Read a stored `status`. An unrecognized value reads as
    /// [`Working`](Self::Working), as does the transitional `cancelling`.
    #[must_use]
    pub fn from_stored(status: &str) -> Self {
        match status {
            "submitted" => Self::Submitted,
            "input_required" => Self::InputRequired,
            "complete" => Self::Completed,
            "errored" => Self::Failed,
            "cancelled" => Self::Canceled,
            "rejected" => Self::Rejected,
            _ => Self::Working,
        }
    }

    /// Whether the run is over for good.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Canceled | Self::Rejected
        )
    }

    /// Whether the run has stopped producing — terminal, or paused on input.
    /// This is when a run's event stream ends.
    #[must_use]
    pub const fn is_settled(self) -> bool {
        self.is_terminal() || matches!(self, Self::InputRequired)
    }
}

/// Stored statuses of a run that may still produce events.
pub(crate) const OPEN_STATUSES: [&str; 3] = ["submitted", "running", CANCELLING];

/// How long a claimed run may go without a [`heartbeat`] before it is taken to
/// be dead.
pub const LEASE: Duration = Duration::from_secs(60);

/// How often the executing node should [`heartbeat`].
pub const HEARTBEAT_EVERY: Duration = Duration::from_secs(10);

/// How long a submitted run may wait to be claimed (e.g. on the worker queue)
/// before it stops holding its conversation.
pub const QUEUED_LEASE: Duration = Duration::from_secs(300);

/// The current time, at microsecond precision — what every backend stores, so
/// a timestamp read back compares equal to the one written.
pub(crate) fn now() -> chrono::DateTime<chrono::FixedOffset> {
    use chrono::SubsecRound;
    chrono::Utc::now().trunc_subsecs(6).fixed_offset()
}

fn stamp() -> sea_orm::sea_query::SimpleExpr {
    Expr::value(now())
}

fn ago(d: Duration) -> chrono::DateTime<chrono::FixedOffset> {
    now() - chrono::Duration::from_std(d).unwrap_or_default()
}

/// A claimed run whose executor has gone quiet for longer than [`LEASE`].
fn lease_lapsed() -> Condition {
    Condition::all().add(agent_runs::Column::HeartbeatAt.lt(ago(LEASE)))
}

/// A run no node has claimed, submitted before `cutoff`.
fn unclaimed_since(cutoff: Duration) -> Condition {
    Condition::all()
        .add(agent_runs::Column::HeartbeatAt.is_null())
        .add(agent_runs::Column::CreatedAt.lt(ago(cutoff)))
}

/// The durable record of one run.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AgentTask {
    /// The run id — the key for the run's event stream and for [`get`].
    pub id: String,
    /// Numeric id of the conversation the run belongs to.
    pub conversation_id: Option<i32>,
    /// The agent's registry name.
    pub agent: Option<String>,
    /// The task this run is a segment of. Equal to `id` unless the run answers
    /// an interrupt, in which case it is the task of the run it continues: a
    /// task that pauses for input and is resumed keeps one `task_id` across its
    /// runs, and its current run is the one whose `resumed_by` is empty.
    pub task_id: String,
    /// Lifecycle state.
    pub state: TaskState,
    /// When `state` last changed.
    pub status_at: chrono::DateTime<chrono::FixedOffset>,
    /// A cancel was requested and the run has not settled yet.
    pub cancel_requested: bool,
    /// The assistant text the run produced (set once the run settles).
    pub result: Option<String>,
    /// The failure message, when [`TaskState::Failed`].
    pub error: Option<String>,
    /// The pending interrupt (`{id, reason, payload}`), when
    /// [`TaskState::InputRequired`].
    pub interrupt: Option<Value>,
    /// The run that continued this one after its interrupt was answered.
    pub resumed_by: Option<String>,
    /// The run that delegated this one to a subagent, if any.
    pub parent: Option<String>,
    /// Tenancy value copied from the conversation. Not serialized.
    #[serde(skip)]
    pub scope: Option<Value>,
    /// The principal subject that started the run. Not serialized.
    #[serde(skip)]
    pub subject: Option<String>,
    /// When the run was submitted.
    pub created_at: chrono::DateTime<chrono::FixedOffset>,
    /// When the run reached a terminal state.
    pub finished_at: Option<chrono::DateTime<chrono::FixedOffset>>,
}

impl From<agent_runs::Model> for AgentTask {
    fn from(m: agent_runs::Model) -> Self {
        let state = TaskState::from_stored(&m.status);
        Self {
            task_id: m.task_id.unwrap_or_else(|| m.run_id.clone()),
            status_at: m.status_at.or(m.finished_at).unwrap_or(m.created_at),
            id: m.run_id,
            conversation_id: m.conversation_id,
            agent: m.agent_id,
            state,
            cancel_requested: m.cancel_requested && !state.is_settled(),
            result: m.result,
            error: m.error,
            interrupt: m.interrupt,
            resumed_by: m.resumed_by,
            parent: m.parent_run_id,
            scope: m.scope,
            subject: m.subject,
            created_at: m.created_at,
            finished_at: m.finished_at,
        }
    }
}

impl AgentTask {
    /// The run's result as a typed value, for an agent that answers in JSON
    /// (see [`Agent::response_schema`](crate::agui::agent::Agent::response_schema)).
    /// Tolerates a Markdown code fence or prose around the JSON, which models
    /// add even when asked not to.
    ///
    /// # Errors
    /// If the task has no result, or no JSON value in it parses as `T`.
    pub fn output<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        let text = self
            .result
            .as_deref()
            .ok_or_else(|| crate::Error::string("the task has no result"))?;
        if let Ok(value) = serde_json::from_str(text.trim()) {
            return Ok(value);
        }
        // The outermost JSON object or array in the text.
        let start = text.find(['{', '[']);
        let end = text.rfind(['}', ']']);
        match (start, end) {
            (Some(start), Some(end)) if end > start => serde_json::from_str(&text[start..=end])
                .map_err(|e| {
                    crate::Error::Message(format!(
                        "the task's result is not the expected JSON: {e}"
                    ))
                }),
            _ => Err(crate::Error::string("the task's result contains no JSON")),
        }
    }
}

/// Wait for a run to settle and return its task: the way to consume a run
/// started without a client attached. Polls the task record, so it works from
/// any node, whichever node executes the run.
///
/// Returns the task as soon as it is terminal **or paused for input** — check
/// [`AgentTask::state`].
///
/// # Errors
/// [`Error::NotFound`](crate::Error::NotFound) if the run has no task; an error
/// if it has not settled within `timeout` (the run itself is left running —
/// [`request_cancel`] stops it).
pub async fn wait(db: &DatabaseConnection, run_id: &str, timeout: Duration) -> Result<AgentTask> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut pause = Duration::from_millis(100);
    loop {
        let task = get(db, run_id).await?.ok_or(crate::Error::NotFound)?;
        if task.state.is_settled() {
            return Ok(task);
        }
        if tokio::time::Instant::now() + pause > deadline {
            return Err(crate::Error::Message(format!(
                "run {run_id} did not settle within {timeout:?}"
            )));
        }
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(Duration::from_secs(1));
    }
}

/// What [`submit`] needs to open a task.
#[derive(Debug, Clone, Default)]
pub struct NewTask {
    /// The run id.
    pub run_id: String,
    /// The conversation the run belongs to.
    pub conversation_id: Option<i32>,
    /// The agent's registry name.
    pub agent: Option<String>,
    /// Tenancy value (normally the conversation's `scope`).
    pub scope: Option<Value>,
    /// The principal subject starting the run.
    pub subject: Option<String>,
    /// The run answers an interrupt: the conversation's `input_required` tasks
    /// are closed and point at this run through `resumed_by`.
    pub resumes: bool,
    /// The run that delegated this one, when it runs a subagent.
    pub parent: Option<String>,
}

async fn find_row(db: &DatabaseConnection, run_id: &str) -> Result<Option<agent_runs::Model>> {
    Ok(agent_runs::Entity::find()
        .filter(agent_runs::Column::RunId.eq(run_id))
        .order_by_desc(agent_runs::Column::Id)
        .one(db)
        .await?)
}

/// Open the task for a run in [`TaskState::Submitted`]. A run id that already
/// has a task is reset to `submitted` (its previous outcome is cleared), so a
/// client that re-uses a run id starts clean.
///
/// # Errors
/// Propagates DB errors.
pub async fn submit(db: &DatabaseConnection, new: NewTask) -> Result<AgentTask> {
    // A run that answers an interrupt continues the paused run's task.
    let mut task_id = new.run_id.clone();
    if new.resumes {
        if let Some(conversation_id) = new.conversation_id {
            let paused = || {
                Condition::all()
                    .add(agent_runs::Column::ConversationId.eq(conversation_id))
                    .add(agent_runs::Column::Status.eq(TaskState::InputRequired.as_stored()))
                    .add(agent_runs::Column::RunId.ne(new.run_id.clone()))
            };
            if let Some(row) = agent_runs::Entity::find()
                .filter(paused())
                .order_by_desc(agent_runs::Column::Id)
                .one(db)
                .await?
            {
                task_id = row.task_id.unwrap_or(row.run_id);
            }
            agent_runs::Entity::update_many()
                .col_expr(
                    agent_runs::Column::Status,
                    Expr::value(TaskState::Completed.as_stored()),
                )
                .col_expr(agent_runs::Column::StatusAt, stamp())
                .col_expr(
                    agent_runs::Column::ResumedBy,
                    Expr::value(new.run_id.clone()),
                )
                .col_expr(agent_runs::Column::Interrupt, Expr::value(None::<Value>))
                .col_expr(agent_runs::Column::FinishedAt, stamp())
                .filter(paused())
                .exec(db)
                .await?;
        }
    }

    let mut am = match find_row(db, &new.run_id).await? {
        Some(row) => agent_runs::ActiveModel {
            id: Set(row.id),
            ..Default::default()
        },
        None => agent_runs::ActiveModel {
            pid: Set(Uuid::new_v4()),
            run_id: Set(new.run_id.clone()),
            last_seq: Set(0),
            ..Default::default()
        },
    };
    // Unclaimed, as of now.
    am.created_at = Set(now());
    am.status_at = Set(Some(now()));
    am.task_id = Set(Some(task_id));
    am.heartbeat_at = Set(None);
    am.status = Set(TaskState::Submitted.as_stored().to_string());
    am.cancel_requested = Set(false);
    am.conversation_id = Set(new.conversation_id);
    am.agent_id = Set(new.agent);
    am.scope = Set(new.scope);
    am.subject = Set(new.subject);
    am.parent_run_id = Set(new.parent);
    am.result = Set(None);
    am.error = Set(None);
    am.interrupt = Set(None);
    am.resumed_by = Set(None);
    am.finished_at = Set(None);
    am.save(db).await?;
    get(db, &new.run_id).await?.ok_or(crate::Error::NotFound)
}

/// The conversation's run that is paused on an interrupt, if any.
///
/// # Errors
/// Propagates DB errors.
pub async fn paused(db: &DatabaseConnection, conversation_id: i32) -> Result<Option<AgentTask>> {
    Ok(agent_runs::Entity::find()
        .filter(agent_runs::Column::ConversationId.eq(conversation_id))
        .filter(agent_runs::Column::Status.eq(TaskState::InputRequired.as_stored()))
        .order_by_desc(agent_runs::Column::Id)
        .one(db)
        .await?
        .map(AgentTask::from))
}

/// Look up a run's task.
///
/// # Errors
/// Propagates DB errors.
pub async fn get(db: &DatabaseConnection, run_id: &str) -> Result<Option<AgentTask>> {
    Ok(find_row(db, run_id).await?.map(Into::into))
}

/// The runs `run_id` delegated to subagents, oldest first.
///
/// # Errors
/// Propagates DB errors.
pub async fn children(db: &DatabaseConnection, run_id: &str) -> Result<Vec<AgentTask>> {
    Ok(agent_runs::Entity::find()
        .filter(agent_runs::Column::ParentRunId.eq(run_id))
        .order_by_asc(agent_runs::Column::Id)
        .all(db)
        .await?
        .into_iter()
        .map(Into::into)
        .collect())
}

/// Which tasks [`list`] returns. Every set field narrows the result.
#[derive(Debug, Clone, Default)]
pub struct TaskFilter {
    /// Only this conversation's tasks.
    pub conversation_id: Option<i32>,
    /// Only this agent's tasks.
    pub agent: Option<String>,
    /// Only tasks in this state.
    pub state: Option<TaskState>,
}

/// Largest page [`list`] returns.
pub const MAX_PAGE_SIZE: u64 = 100;

/// List tasks newest first. `page` is zero-based; `page_size` is clamped to
/// `1..=`[`MAX_PAGE_SIZE`].
///
/// # Errors
/// Propagates DB errors.
pub async fn list(
    db: &DatabaseConnection,
    filter: &TaskFilter,
    page: u64,
    page_size: u64,
) -> Result<Vec<AgentTask>> {
    let page_size = page_size.clamp(1, MAX_PAGE_SIZE);
    let mut query = agent_runs::Entity::find();
    if let Some(id) = filter.conversation_id {
        query = query.filter(agent_runs::Column::ConversationId.eq(id));
    }
    if let Some(agent) = &filter.agent {
        query = query.filter(agent_runs::Column::AgentId.eq(agent.clone()));
    }
    if let Some(state) = filter.state {
        query = match state {
            // A cancel in flight is still a working run.
            TaskState::Working => query.filter(
                agent_runs::Column::Status.is_in([TaskState::Working.as_stored(), CANCELLING]),
            ),
            other => query.filter(agent_runs::Column::Status.eq(other.as_stored())),
        };
    }
    let rows = query
        .order_by_desc(agent_runs::Column::Id)
        .offset(page.saturating_mul(page_size))
        .limit(page_size)
        .all(db)
        .await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

/// Ask a run to stop. One conditional update per case, so a cancel can never
/// reopen a run that already settled:
///
/// - a `submitted` / `working` run is flagged (`cancel_requested`); the node
///   driving it notices and the run settles as [`TaskState::Canceled`];
/// - an `input_required` run has nothing driving it and is canceled directly.
///
/// Returns whether a run was affected.
///
/// # Errors
/// Propagates DB errors.
pub async fn request_cancel(db: &DatabaseConnection, run_id: &str) -> Result<bool> {
    let flagged = agent_runs::Entity::update_many()
        .col_expr(agent_runs::Column::CancelRequested, Expr::value(true))
        .col_expr(agent_runs::Column::Status, Expr::value(CANCELLING))
        .col_expr(agent_runs::Column::StatusAt, stamp())
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(agent_runs::Column::Status.is_in(OPEN_STATUSES))
        .exec(db)
        .await?;
    if flagged.rows_affected > 0 {
        return Ok(true);
    }
    let closed = agent_runs::Entity::update_many()
        .col_expr(
            agent_runs::Column::Status,
            Expr::value(TaskState::Canceled.as_stored()),
        )
        .col_expr(agent_runs::Column::StatusAt, stamp())
        .col_expr(agent_runs::Column::Interrupt, Expr::value(None::<Value>))
        .col_expr(
            agent_runs::Column::FinishedAt,
            Expr::value(chrono::Utc::now().fixed_offset()),
        )
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(agent_runs::Column::Status.eq(TaskState::InputRequired.as_stored()))
        .exec(db)
        .await?;
    Ok(closed.rows_affected > 0)
}

/// The outcome of [`claim`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Claim {
    /// This caller owns the run and must execute it (and [`heartbeat`]).
    Claimed,
    /// A cancel arrived before any node started the run. The task is now
    /// [`TaskState::Canceled`]; there is nothing to execute.
    Cancelled,
    /// Another node is executing the run, or it has already settled. Do not
    /// execute it.
    Taken,
}

/// Claim a run for execution. Exactly one caller wins a given run: each case is
/// a single conditional update.
///
/// - a `submitted` run is claimed;
/// - a `working` run is claimed again only when its executor is dead (its
///   heartbeat is older than [`LEASE`]) — a retried job taking over;
/// - a run cancelled before anyone started it settles as canceled;
/// - a run with no task at all (the caller never [`submit`]ted one) is the
///   caller's to execute, unguarded.
///
/// # Errors
/// Propagates DB errors.
pub async fn claim(db: &DatabaseConnection, run_id: &str) -> Result<Claim> {
    let dead = || {
        Condition::any()
            .add(lease_lapsed())
            .add(unclaimed_since(LEASE))
    };
    let claimed = agent_runs::Entity::update_many()
        .col_expr(
            agent_runs::Column::Status,
            Expr::value(TaskState::Working.as_stored()),
        )
        .col_expr(agent_runs::Column::StatusAt, stamp())
        .col_expr(agent_runs::Column::HeartbeatAt, Expr::value(now()))
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(
            Condition::any()
                .add(agent_runs::Column::Status.eq(TaskState::Submitted.as_stored()))
                .add(
                    Condition::all()
                        .add(agent_runs::Column::Status.eq(TaskState::Working.as_stored()))
                        .add(dead()),
                ),
        )
        .exec(db)
        .await?;
    if claimed.rows_affected > 0 {
        return Ok(Claim::Claimed);
    }
    let cancelled = agent_runs::Entity::update_many()
        .col_expr(
            agent_runs::Column::Status,
            Expr::value(TaskState::Canceled.as_stored()),
        )
        .col_expr(agent_runs::Column::StatusAt, stamp())
        .col_expr(agent_runs::Column::FinishedAt, Expr::value(now()))
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(agent_runs::Column::Status.eq(CANCELLING))
        .filter(
            Condition::any()
                .add(agent_runs::Column::HeartbeatAt.is_null())
                .add(lease_lapsed()),
        )
        .exec(db)
        .await?;
    if cancelled.rows_affected > 0 {
        return Ok(Claim::Cancelled);
    }
    if find_row(db, run_id).await?.is_none() {
        return Ok(Claim::Claimed);
    }
    Ok(Claim::Taken)
}

/// Record that the node executing `run_id` is alive. Call every
/// [`HEARTBEAT_EVERY`] while the run is in flight.
///
/// # Errors
/// Propagates DB errors.
pub async fn heartbeat(db: &DatabaseConnection, run_id: &str) -> Result<()> {
    agent_runs::Entity::update_many()
        .col_expr(agent_runs::Column::HeartbeatAt, Expr::value(now()))
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(agent_runs::Column::Status.is_in([TaskState::Working.as_stored(), CANCELLING]))
        .exec(db)
        .await?;
    Ok(())
}

/// Whether `run_id` no longer holds its conversation: it has settled, has no
/// task, or was abandoned — claimed by a node that stopped heartbeating
/// ([`LEASE`]), or never claimed within [`QUEUED_LEASE`]. An abandoned run is
/// failed here, so a node that picks it up late will not execute it.
///
/// Returns `false` while the run is live.
///
/// # Errors
/// Propagates DB errors.
pub async fn expire_if_stale(db: &DatabaseConnection, run_id: &str) -> Result<bool> {
    agent_runs::Entity::update_many()
        .col_expr(
            agent_runs::Column::Status,
            Expr::value(TaskState::Failed.as_stored()),
        )
        .col_expr(agent_runs::Column::StatusAt, stamp())
        .col_expr(
            agent_runs::Column::Error,
            Expr::value("run abandoned: its executor stopped responding"),
        )
        .col_expr(agent_runs::Column::FinishedAt, Expr::value(now()))
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(agent_runs::Column::Status.is_in(OPEN_STATUSES))
        .filter(
            Condition::any()
                .add(lease_lapsed())
                .add(unclaimed_since(QUEUED_LEASE)),
        )
        .exec(db)
        .await?;
    Ok(find_row(db, run_id)
        .await?
        .is_none_or(|row| TaskState::from_stored(&row.status).is_settled()))
}

/// Refuse a task that was opened but will not run (e.g. its conversation turned
/// out to be busy): it ends [`TaskState::Rejected`] with `reason` as its error.
/// Only an unsettled task is touched.
///
/// # Errors
/// Propagates DB errors.
pub async fn reject(db: &DatabaseConnection, run_id: &str, reason: &str) -> Result<()> {
    agent_runs::Entity::update_many()
        .col_expr(
            agent_runs::Column::Status,
            Expr::value(TaskState::Rejected.as_stored()),
        )
        .col_expr(agent_runs::Column::StatusAt, stamp())
        .col_expr(agent_runs::Column::Error, Expr::value(reason))
        .col_expr(agent_runs::Column::FinishedAt, Expr::value(now()))
        .filter(agent_runs::Column::RunId.eq(run_id))
        .filter(agent_runs::Column::Status.is_in(OPEN_STATUSES))
        .exec(db)
        .await?;
    Ok(())
}

/// Close a run whose driver never reported an outcome, so nothing keeps
/// waiting on it: an open run ends completed, one with a cancel pending ends
/// canceled. A settled run is left as it is. Called by a run hub when a run's
/// stream is finished.
///
/// # Errors
/// Propagates DB errors.
pub(crate) async fn close_unsettled(db: &DatabaseConnection, run_id: &str) -> Result<()> {
    for (from, to) in [
        (
            vec![
                TaskState::Submitted.as_stored(),
                TaskState::Working.as_stored(),
            ],
            TaskState::Completed,
        ),
        (vec![CANCELLING], TaskState::Canceled),
    ] {
        agent_runs::Entity::update_many()
            .col_expr(agent_runs::Column::Status, Expr::value(to.as_stored()))
            .col_expr(agent_runs::Column::StatusAt, stamp())
            .col_expr(agent_runs::Column::FinishedAt, stamp())
            .filter(agent_runs::Column::RunId.eq(run_id))
            .filter(agent_runs::Column::Status.is_in(from))
            .exec(db)
            .await?;
    }
    Ok(())
}

/// Apply a lifecycle event to a run's task. Events that carry no lifecycle
/// meaning are ignored. `text` is the assistant text produced so far, stored as
/// the task's `result` when the run settles.
///
/// # Errors
/// Propagates DB errors.
pub async fn record(
    db: &DatabaseConnection,
    run_id: &str,
    ev: &AgentEvent,
    text: &str,
) -> Result<()> {
    let update = agent_runs::Entity::update_many().filter(agent_runs::Column::RunId.eq(run_id));
    let result = (!text.is_empty()).then(|| text.to_string());
    // A cancel that was requested wins: whatever the run then reports, the task
    // ends canceled. (Once a caller has been told a task is canceled it must
    // not turn out completed.)
    if matches!(
        ev,
        AgentEvent::RunFinished { .. } | AgentEvent::RunError { .. }
    ) {
        let cancelled = agent_runs::Entity::update_many()
            .col_expr(
                agent_runs::Column::Status,
                Expr::value(TaskState::Canceled.as_stored()),
            )
            .col_expr(agent_runs::Column::StatusAt, stamp())
            .col_expr(agent_runs::Column::Result, Expr::value(result.clone()))
            .col_expr(agent_runs::Column::FinishedAt, stamp())
            .filter(agent_runs::Column::RunId.eq(run_id))
            .filter(agent_runs::Column::Status.eq(CANCELLING))
            .exec(db)
            .await?;
        if cancelled.rows_affected > 0 {
            return Ok(());
        }
    }
    let status = |s: TaskState| Expr::value(s.as_stored());
    let update = match ev {
        // Only a submitted run starts working: a cancel that raced ahead stays
        // `cancelling`.
        AgentEvent::RunStarted { .. } => update
            .col_expr(agent_runs::Column::Status, status(TaskState::Working))
            .col_expr(agent_runs::Column::StatusAt, stamp())
            .filter(agent_runs::Column::Status.eq(TaskState::Submitted.as_stored())),
        AgentEvent::RunFinished {
            outcome: RunOutcome::Interrupt,
            interrupt,
            ..
        } => update
            .col_expr(agent_runs::Column::Status, status(TaskState::InputRequired))
            .col_expr(agent_runs::Column::StatusAt, stamp())
            .col_expr(
                agent_runs::Column::Interrupt,
                Expr::value(
                    interrupt
                        .as_ref()
                        .and_then(|i| serde_json::to_value(i).ok()),
                ),
            )
            .col_expr(agent_runs::Column::Result, Expr::value(result)),
        AgentEvent::RunFinished { outcome, .. } => {
            let state = if matches!(outcome, RunOutcome::Cancelled) {
                TaskState::Canceled
            } else {
                TaskState::Completed
            };
            update
                .col_expr(agent_runs::Column::Status, status(state))
                .col_expr(agent_runs::Column::StatusAt, stamp())
                .col_expr(agent_runs::Column::Result, Expr::value(result))
                .col_expr(agent_runs::Column::FinishedAt, stamp())
        }
        AgentEvent::RunError { message, .. } => update
            .col_expr(agent_runs::Column::Status, status(TaskState::Failed))
            .col_expr(agent_runs::Column::StatusAt, stamp())
            .col_expr(agent_runs::Column::Error, Expr::value(message.clone()))
            .col_expr(agent_runs::Column::Result, Expr::value(result))
            .col_expr(agent_runs::Column::FinishedAt, stamp()),
        _ => return Ok(()),
    };
    update.exec(db).await?;
    Ok(())
}

/// An [`EventSink`] that keeps a run's task record in step with its events.
///
/// Every event is forwarded to `inner` first, unchanged; lifecycle events are
/// then applied to the task with [`record`]. A failure to update the record is
/// logged and does not fail the run.
pub struct TaskSink<K> {
    inner: K,
    db: DatabaseConnection,
    run_id: String,
    text: Mutex<String>,
    settled: AtomicBool,
}

impl<K> TaskSink<K> {
    /// Wrap `inner`, recording `run_id`'s lifecycle to its task in `db`.
    #[must_use]
    pub fn new(inner: K, db: DatabaseConnection, run_id: impl Into<String>) -> Self {
        Self {
            inner,
            db,
            run_id: run_id.into(),
            text: Mutex::new(String::new()),
            settled: AtomicBool::new(false),
        }
    }

    /// Whether a `RunFinished` / `RunError` has passed through — i.e. the run
    /// reported its own outcome.
    #[must_use]
    pub fn is_settled(&self) -> bool {
        self.settled.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl<K: EventSink> EventSink for TaskSink<K> {
    async fn emit(&self, ev: AgentEvent) -> Result<()> {
        let lifecycle = match &ev {
            AgentEvent::TextMessageContent { delta, .. } => {
                if let Ok(mut text) = self.text.lock() {
                    text.push_str(delta);
                }
                None
            }
            AgentEvent::RunStarted { .. } => Some(ev.clone()),
            AgentEvent::RunFinished { .. } | AgentEvent::RunError { .. } => {
                self.settled.store(true, Ordering::SeqCst);
                Some(ev.clone())
            }
            _ => None,
        };
        // Forward before recording: a subscriber that sees the task settle must
        // already be able to read the event that settled it.
        let forwarded = self.inner.emit(ev).await;
        if let Some(ev) = lifecycle {
            let text = self.text.lock().map(|t| t.clone()).unwrap_or_default();
            if let Err(e) = record(&self.db, &self.run_id, &ev, &text).await {
                tracing::warn!(
                    target: "loco_rs::agui",
                    error = %e, run_id = %self.run_id, "task record update failed"
                );
            }
        }
        forwarded
    }
}

#[cfg(all(test, feature = "agui", feature = "with-db"))]
pub(crate) mod tests {
    use sea_orm_migration::SchemaManager;

    use super::*;
    use crate::agui::event::Interrupt;
    use crate::agui::transport::NullSink;
    use crate::schema::{create_table, ColType};

    /// Run the agent tests on Postgres instead of in-memory SQLite: when
    /// `AGUI_TEST_DATABASE_URL` is set, a connection to a fresh, private schema
    /// of that database (so tests stay independent and can run in parallel).
    pub(crate) async fn postgres_schema() -> Option<DatabaseConnection> {
        use sea_orm::ConnectionTrait;
        let url = std::env::var("AGUI_TEST_DATABASE_URL").ok()?;
        let schema = format!("agui_test_{}", Uuid::new_v4().simple());
        let admin = sea_orm::Database::connect(&url).await.expect("connect");
        admin
            .execute_unprepared(&format!("CREATE SCHEMA {schema}"))
            .await
            .expect("create schema");
        let mut opts = sea_orm::ConnectOptions::new(url);
        opts.set_schema_search_path(schema).max_connections(5);
        Some(sea_orm::Database::connect(opts).await.expect("connect"))
    }

    /// Create the `agent_runs` table as the generated
    /// migration does, on a fresh in-memory database.
    pub(crate) async fn db_with_run_tables() -> DatabaseConnection {
        let mut ctx = crate::tests_cfg::app::get_app_context().await;
        if let Some(db) = postgres_schema().await {
            ctx.db = db;
        }
        let m = SchemaManager::new(&ctx.db);
        create_table(
            &m,
            "agent_runs",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("run_id", ColType::StringUniq),
                ("conversation_id", ColType::IntegerNull),
                ("status", ColType::String),
                ("cancel_requested", ColType::BooleanWithDefault(false)),
                ("last_seq", ColType::BigIntegerWithDefault(0)),
                ("snapshot", ColType::JsonBinaryNull),
                ("agent_id", ColType::StringNull),
                ("scope", ColType::JsonBinaryNull),
                ("subject", ColType::StringNull),
                ("result", ColType::TextNull),
                ("error", ColType::TextNull),
                ("interrupt", ColType::JsonBinaryNull),
                ("resumed_by", ColType::StringNull),
                ("finished_at", ColType::TimestampWithTimeZoneNull),
                ("heartbeat_at", ColType::TimestampWithTimeZoneNull),
                ("task_id", ColType::StringNull),
                ("status_at", ColType::TimestampWithTimeZoneNull),
                ("parent_run_id", ColType::StringNull),
            ],
            &[],
        )
        .await
        .expect("create agent_runs");
        ctx.db
    }

    fn new_task(run_id: &str) -> NewTask {
        NewTask {
            run_id: run_id.to_string(),
            conversation_id: Some(7),
            agent: Some("writer".to_string()),
            ..Default::default()
        }
    }

    fn started() -> AgentEvent {
        AgentEvent::RunStarted {
            thread_id: "t".into(),
            run_id: "r".into(),
        }
    }

    fn finished(outcome: RunOutcome, interrupt: Option<Interrupt>) -> AgentEvent {
        AgentEvent::RunFinished {
            thread_id: "t".into(),
            run_id: "r".into(),
            outcome,
            interrupt,
        }
    }

    fn text(delta: &str) -> AgentEvent {
        AgentEvent::TextMessageContent {
            message_id: "m".into(),
            delta: delta.into(),
        }
    }

    #[test]
    fn stored_status_round_trips_and_reads_legacy_values() {
        for s in [
            TaskState::Submitted,
            TaskState::Working,
            TaskState::InputRequired,
            TaskState::Completed,
            TaskState::Failed,
            TaskState::Canceled,
        ] {
            assert_eq!(TaskState::from_stored(s.as_stored()), s);
        }
        assert_eq!(TaskState::from_stored("cancelling"), TaskState::Working);
        assert!(TaskState::InputRequired.is_settled());
        assert!(!TaskState::InputRequired.is_terminal());
    }

    #[tokio::test]
    async fn sink_projects_a_successful_run() {
        let db = db_with_run_tables().await;
        let task = submit(&db, new_task("r1")).await.unwrap();
        assert_eq!(task.state, TaskState::Submitted);
        assert_eq!(task.agent.as_deref(), Some("writer"));

        let sink = TaskSink::new(NullSink, db.clone(), "r1");
        sink.emit(started()).await.unwrap();
        assert_eq!(
            get(&db, "r1").await.unwrap().unwrap().state,
            TaskState::Working
        );
        sink.emit(text("Hello ")).await.unwrap();
        sink.emit(text("world")).await.unwrap();
        assert!(!sink.is_settled());
        sink.emit(finished(RunOutcome::Success, None))
            .await
            .unwrap();
        assert!(sink.is_settled());

        let task = get(&db, "r1").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Completed);
        assert_eq!(task.result.as_deref(), Some("Hello world"));
        assert!(task.finished_at.is_some());
        assert!(task.error.is_none());
    }

    #[tokio::test]
    async fn sink_projects_failure_and_cancel() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("bad")).await.unwrap();
        let sink = TaskSink::new(NullSink, db.clone(), "bad");
        sink.emit(AgentEvent::RunError {
            message: "provider down".into(),
            code: None,
        })
        .await
        .unwrap();
        let task = get(&db, "bad").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Failed);
        assert_eq!(task.error.as_deref(), Some("provider down"));

        submit(&db, new_task("stop")).await.unwrap();
        let sink = TaskSink::new(NullSink, db.clone(), "stop");
        sink.emit(started()).await.unwrap();
        assert!(request_cancel(&db, "stop").await.unwrap());
        let task = get(&db, "stop").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Working);
        assert!(task.cancel_requested);
        sink.emit(finished(RunOutcome::Cancelled, None))
            .await
            .unwrap();
        let task = get(&db, "stop").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Canceled);
        assert!(!task.cancel_requested);
    }

    #[tokio::test]
    async fn cancel_never_reopens_a_settled_run() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("done")).await.unwrap();
        record(&db, "done", &finished(RunOutcome::Success, None), "")
            .await
            .unwrap();
        assert!(!request_cancel(&db, "done").await.unwrap());
        assert_eq!(
            get(&db, "done").await.unwrap().unwrap().state,
            TaskState::Completed
        );
        assert!(!request_cancel(&db, "missing").await.unwrap());
    }

    #[tokio::test]
    async fn interrupt_then_resume_links_the_runs() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("first")).await.unwrap();
        let interrupt = Interrupt {
            id: "call_1".into(),
            reason: "approval".into(),
            payload: serde_json::json!({ "name": "delete_thing" }),
        };
        record(
            &db,
            "first",
            &finished(RunOutcome::Interrupt, Some(interrupt)),
            "",
        )
        .await
        .unwrap();
        let paused = get(&db, "first").await.unwrap().unwrap();
        assert_eq!(paused.state, TaskState::InputRequired);
        assert_eq!(paused.interrupt.unwrap()["id"], "call_1");
        assert!(paused.finished_at.is_none());

        let mut resume = new_task("second");
        resume.resumes = true;
        submit(&db, resume).await.unwrap();
        let closed = get(&db, "first").await.unwrap().unwrap();
        assert_eq!(closed.state, TaskState::Completed);
        assert_eq!(closed.resumed_by.as_deref(), Some("second"));
        assert!(closed.interrupt.is_none());
        assert_eq!(
            get(&db, "second").await.unwrap().unwrap().state,
            TaskState::Submitted
        );
    }

    #[tokio::test]
    async fn pending_input_is_cancelled_directly() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("wait")).await.unwrap();
        record(&db, "wait", &finished(RunOutcome::Interrupt, None), "")
            .await
            .unwrap();
        assert!(request_cancel(&db, "wait").await.unwrap());
        assert_eq!(
            get(&db, "wait").await.unwrap().unwrap().state,
            TaskState::Canceled
        );
    }

    #[tokio::test]
    async fn resubmitting_a_run_id_clears_its_previous_outcome() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("again")).await.unwrap();
        record(
            &db,
            "again",
            &AgentEvent::RunError {
                message: "boom".into(),
                code: None,
            },
            "partial",
        )
        .await
        .unwrap();
        let task = submit(&db, new_task("again")).await.unwrap();
        assert_eq!(task.state, TaskState::Submitted);
        assert!(task.error.is_none() && task.result.is_none() && task.finished_at.is_none());
        assert_eq!(
            list(&db, &TaskFilter::default(), 0, 10)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    /// Backdate a run's heartbeat, as if its executor went quiet.
    pub(crate) async fn silence(db: &DatabaseConnection, run_id: &str, secs: u64) {
        agent_runs::Entity::update_many()
            .col_expr(
                agent_runs::Column::HeartbeatAt,
                Expr::value(ago(Duration::from_secs(secs))),
            )
            .filter(agent_runs::Column::RunId.eq(run_id))
            .exec(db)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn only_one_caller_claims_a_run() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("once")).await.unwrap();
        assert_eq!(claim(&db, "once").await.unwrap(), Claim::Claimed);
        assert_eq!(
            get(&db, "once").await.unwrap().unwrap().state,
            TaskState::Working
        );
        // A second delivery of the same job, while the first is alive.
        assert_eq!(claim(&db, "once").await.unwrap(), Claim::Taken);
        // A settled run is never executed again.
        record(&db, "once", &finished(RunOutcome::Success, None), "")
            .await
            .unwrap();
        assert_eq!(claim(&db, "once").await.unwrap(), Claim::Taken);
        // A run nobody opened a task for is the caller's, unguarded.
        assert_eq!(claim(&db, "untracked").await.unwrap(), Claim::Claimed);
    }

    #[tokio::test]
    async fn a_dead_executors_run_can_be_claimed_again() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("crashed")).await.unwrap();
        assert_eq!(claim(&db, "crashed").await.unwrap(), Claim::Claimed);
        // Still heartbeating: not up for grabs, and it holds its conversation.
        heartbeat(&db, "crashed").await.unwrap();
        assert_eq!(claim(&db, "crashed").await.unwrap(), Claim::Taken);
        assert!(!expire_if_stale(&db, "crashed").await.unwrap());

        silence(&db, "crashed", LEASE.as_secs() + 5).await;
        assert_eq!(claim(&db, "crashed").await.unwrap(), Claim::Claimed);
        // The takeover renewed the lease.
        assert_eq!(claim(&db, "crashed").await.unwrap(), Claim::Taken);
    }

    #[tokio::test]
    async fn a_cancel_before_pickup_settles_without_running() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("queued")).await.unwrap();
        assert!(request_cancel(&db, "queued").await.unwrap());
        assert_eq!(claim(&db, "queued").await.unwrap(), Claim::Cancelled);
        assert_eq!(
            get(&db, "queued").await.unwrap().unwrap().state,
            TaskState::Canceled
        );
        assert_eq!(claim(&db, "queued").await.unwrap(), Claim::Taken);

        // A cancel on a run a live executor holds is that executor's to honour.
        submit(&db, new_task("live")).await.unwrap();
        claim(&db, "live").await.unwrap();
        request_cancel(&db, "live").await.unwrap();
        assert_eq!(claim(&db, "live").await.unwrap(), Claim::Taken);
    }

    #[tokio::test]
    async fn an_abandoned_run_is_failed_and_frees_its_conversation() {
        let db = db_with_run_tables().await;
        submit(&db, new_task("gone")).await.unwrap();
        // Freshly queued: it still holds the conversation.
        assert!(!expire_if_stale(&db, "gone").await.unwrap());
        claim(&db, "gone").await.unwrap();
        silence(&db, "gone", LEASE.as_secs() + 5).await;
        assert!(expire_if_stale(&db, "gone").await.unwrap());
        let task = get(&db, "gone").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Failed);
        assert!(task.error.unwrap().contains("abandoned"));
        // A node that turns up late does not run it.
        assert_eq!(claim(&db, "gone").await.unwrap(), Claim::Taken);
        // Settled and unknown runs hold nothing.
        assert!(expire_if_stale(&db, "gone").await.unwrap());
        assert!(expire_if_stale(&db, "never-existed").await.unwrap());
    }

    #[tokio::test]
    async fn a_settled_task_yields_a_typed_result() {
        #[derive(serde::Deserialize, PartialEq, Debug)]
        struct Rooms {
            rooms: Vec<String>,
        }
        let db = db_with_run_tables().await;
        submit(&db, new_task("job")).await.unwrap();
        // Not settled yet: waiting gives up at the deadline, and says so.
        assert!(wait(&db, "job", Duration::from_millis(150)).await.is_err());

        // Models wrap JSON in prose and fences; the result is read through it.
        let answer = "Here you go:\n```json\n{\"rooms\": [\"Kitchen\", \"Bath\"]}\n```";
        record(&db, "job", &finished(RunOutcome::Success, None), answer)
            .await
            .unwrap();
        let task = wait(&db, "job", Duration::from_secs(2)).await.unwrap();
        assert_eq!(task.state, TaskState::Completed);
        assert_eq!(
            task.output::<Rooms>().unwrap(),
            Rooms {
                rooms: vec!["Kitchen".into(), "Bath".into()]
            }
        );
        // The wrong shape is an error, not a default.
        assert!(task.output::<Vec<u32>>().is_err());
        assert!(matches!(
            wait(&db, "no-such-run", Duration::from_secs(1)).await,
            Err(crate::Error::NotFound)
        ));
    }

    #[tokio::test]
    async fn list_filters_and_pages_newest_first() {
        let db = db_with_run_tables().await;
        for id in ["a", "b", "c"] {
            submit(&db, new_task(id)).await.unwrap();
        }
        let mut other = new_task("elsewhere");
        other.conversation_id = Some(8);
        submit(&db, other).await.unwrap();
        record(&db, "b", &finished(RunOutcome::Success, None), "")
            .await
            .unwrap();

        let conv = TaskFilter {
            conversation_id: Some(7),
            ..Default::default()
        };
        let ids = |tasks: Vec<AgentTask>| tasks.into_iter().map(|t| t.id).collect::<Vec<_>>();
        assert_eq!(ids(list(&db, &conv, 0, 2).await.unwrap()), ["c", "b"]);
        assert_eq!(ids(list(&db, &conv, 1, 2).await.unwrap()), ["a"]);
        let done = TaskFilter {
            state: Some(TaskState::Completed),
            ..conv
        };
        assert_eq!(ids(list(&db, &done, 0, 10).await.unwrap()), ["b"]);
    }
}
