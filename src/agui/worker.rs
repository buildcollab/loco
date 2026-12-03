//! # Durable, worker-driven runs
//!
//! By default a run is driven on a `tokio::spawn` task inside the web process
//! (see [`spawn_inline`]). That survives a dropped client connection — the run
//! publishes to the [run hub](super::hub), and the client resumes via
//! `GET .../stream` — but it does **not** survive a restart of that process.
//!
//! When `agui.execution` is `worker`, the controller instead enqueues a
//! [`RunAgentJob`] on the background-worker queue ([`crate::bgworker`]). A worker
//! picks it up and drives the run through [`execute`], publishing to the
//! (shared) hub. Because that hub carries events between nodes, the web node
//! that took the request keeps streaming to the client while a different node
//! produces. The run is now durable: it survives a web-process
//! restart and can be retried by the queue.
//!
//! ## Wiring (generated into an app)
//!
//! The controller enqueues via [`RunAgentJob::perform_later`]; the app registers
//! the worker in `connect_workers`, handing it the agent registry:
//!
//! ```rust,ignore
//! async fn connect_workers(ctx: &AppContext, queue: &Queue) -> Result<()> {
//!     queue
//!         .register(loco_rs::agui::worker::RunAgentJob::with_registry(
//!             ctx,
//!             std::sync::Arc::new(crate::agents::registry()),
//!         ))
//!         .await?;
//!     Ok(())
//! }
//! ```
//!
//! Worker execution requires `workers.mode: BackgroundQueue`, a configured
//! queue, and a DB-backed `agui.hub` (`redis`/`postgres`) so the producing
//! worker and the streaming web node share events.

use std::sync::Arc;

use async_trait::async_trait;
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::agent::{AgentCtx, AgentRegistry, Principal};
use super::artifact::builtin_artifact_tools;
use super::context::{ArtifactStore, MemoryStore};
use super::context_tool::builtin_context_tools;
use super::delegate::{self, TaskSubagent};
use super::entities::conversations;
use super::hub::{run_hub, HubSink};
use super::interact::builtin_interact_tools;
use super::memory::builtin_memory_tools;
use super::protocol::{AgentEvent, RunAgentInput, RunOutcome};
use super::runtime::{
    resume, resume_with_subagents, run_turn, run_turn_with_subagents, ConversationStore, RunParams,
};
use super::service;
use super::state_tool::builtin_state_tools;
use super::store::{DbArtifactStore, DbMemoryStore, DbStore};
use super::subagent::{CompositeToolExecutor, SubagentRegistry};
use super::task::{self, Claim, NewTask, TaskSink};
use super::transport::EventSink;
use crate::app::AppContext;
use crate::bgworker::BackgroundWorker;
use crate::config::{ExecutionConfig, WorkerMode};
use crate::{Error, Result};

/// The serializable payload identifying a run — the durable job body, and the
/// argument shared by the inline and worker execution paths so both drive a run
/// identically.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunArgs {
    /// Public id (`pid`) of the conversation the run belongs to.
    pub conversation_pid: String,
    /// The run id (the hub key; the SSE stream's identity).
    pub run_id: String,
    /// The AG-UI input (a fresh message and/or resume instructions).
    pub input: RunAgentInput,
    /// The authenticated principal, captured request-side (there is no request
    /// in a worker), so prompt assembly and authorization behave the same.
    pub principal: Principal,
    /// The run that delegated this one to a subagent, if any.
    #[serde(default)]
    pub parent_run_id: Option<String>,
    /// How many delegations deep this run is (0 for a run a person or the app
    /// started). Bounds how far agents can delegate to agents.
    #[serde(default)]
    pub depth: usize,
}

/// A run's tools, minus those its authorizer hides.
struct Offered {
    inner: CompositeToolExecutor,
    authz: Arc<dyn super::runtime::ToolAuthorizer>,
}

#[async_trait::async_trait]
impl super::runtime::ToolExecutor for Offered {
    fn specs(&self) -> Vec<super::provider::ToolSpec> {
        let mut specs = self.inner.specs();
        specs.retain(|spec| !self.authz.hides(&spec.name));
        specs
    }

    async fn execute(
        &self,
        ctx: &super::context::ToolContext,
        name: &str,
        args: serde_json::Value,
    ) -> Result<serde_json::Value> {
        if self.authz.hides(name) {
            return Err(Error::string(&format!("unknown tool `{name}`")));
        }
        self.inner.execute(ctx, name, args).await
    }
}

/// Persist the triggering user message for a fresh turn. A resume (which carries
/// no new message, only approve/deny answers) seeds nothing. Kept in the shared
/// executor so the HTTP and headless paths seed identically — callers hand the
/// message on [`RunArgs::input`] and never touch the store themselves.
async fn seed_turn(store: &DbStore, input: &RunAgentInput) -> Result<()> {
    if input.resume.is_empty() {
        if let Some(text) = &input.message {
            store.append_user_message(text).await?;
        }
    }
    Ok(())
}

/// Drive a run to completion: resolve the agent from `registry`, seed the
/// triggering message, build its context / prompt / tools / store, then run the
/// loop publishing to the run hub. Finalizes by finishing the hub and clearing
/// the conversation's active run. Shared by [`spawn_inline`] and [`RunAgentJob`].
///
/// Only one node executes a given run: this first [claims](task::claim) the
/// run's task, and returns `Ok(())` without doing anything when another node
/// holds it (a job the queue delivered twice) or it has already settled. While
/// the run is in flight it [heartbeats](task::heartbeat), so that if this node
/// dies a retried job can take the run over.
///
/// Events go through a [`TaskSink`], which keeps the run's
/// [task record](super::task) in step. A failure before the loop starts (the
/// conversation or agent is gone, the prompt cannot be built) is reported the
/// same way as one inside it — a `RUN_ERROR` event and a failed task — so a
/// subscriber is never left tailing a run that will not produce.
///
/// The conversation's `active_run_id` is expected to already be set by the
/// caller ([`dispatch_run`]) before dispatch, so a client that reconnects to
/// `GET .../stream` sees the run immediately. The user message, by contrast, is
/// seeded here so it lands whether the run is inline or picked up by a worker.
///
/// # Errors
/// Propagates a failure to resolve the conversation/agent, seed the message, or
/// build the system prompt, and a failure inside the run loop. Either is logged
/// and returned after the hub is finished.
pub async fn execute(
    ctx: &AppContext,
    registry: &AgentRegistry,
    args: &RunArgs,
    cancel: CancellationToken,
) -> Result<()> {
    let hub = run_hub(ctx);
    match task::claim(&ctx.db, &args.run_id).await? {
        Claim::Claimed => {}
        Claim::Taken => {
            tracing::info!(
                target: "loco_rs::agui",
                run_id = %args.run_id, "run is held by another executor or already settled; skipping"
            );
            return Ok(());
        }
        // Cancelled while still waiting to be picked up: tell subscribers and
        // close the run without executing anything.
        Claim::Cancelled => {
            let _ = hub
                .publish(
                    &args.run_id,
                    &AgentEvent::RunFinished {
                        thread_id: args.conversation_pid.clone(),
                        run_id: args.run_id.clone(),
                        outcome: RunOutcome::Cancelled,
                        interrupt: None,
                    },
                )
                .await;
            let _ = hub.finish(&args.run_id).await;
            let _ = service::release_active_run(&ctx.db, &args.run_id).await;
            #[cfg(feature = "a2a")]
            super::a2a::push::notify(&ctx.db, &args.run_id, super::a2a::push::Moment::Settled)
                .await;
            return Ok(());
        }
    }
    // This node now owns the run. Tell the task's webhooks it has started; on
    // its own task, so a slow webhook does not hold the run up.
    #[cfg(feature = "a2a")]
    let announced = tokio::spawn({
        let (db, run_id) = (ctx.db.clone(), args.run_id.clone());
        async move {
            super::a2a::push::notify(&db, &run_id, super::a2a::push::Moment::Started).await;
        }
    });
    let beat = AbortOnDrop(tokio::spawn({
        let (db, run_id) = (ctx.db.clone(), args.run_id.clone());
        async move {
            loop {
                tokio::time::sleep(task::HEARTBEAT_EVERY).await;
                let _ = task::heartbeat(&db, &run_id).await;
            }
        }
    }));

    let sink: Arc<RunSink> = Arc::new(TaskSink::new(
        HubSink::new(hub.clone(), args.run_id.clone()),
        ctx.db.clone(),
        args.run_id.clone(),
    ));
    let result = drive(ctx, registry, args, cancel, &sink).await;
    drop(beat);
    if let Err(err) = &result {
        tracing::error!(target: "loco_rs::agui", error = %err, run_id = %args.run_id, "agent run failed");
        // The run loop reports its own failures; this covers one that happened
        // before the loop could.
        if !sink.is_settled() {
            let _ = sink
                .emit(AgentEvent::RunError {
                    message: err.to_string(),
                    code: None,
                })
                .await;
        }
    }
    let _ = hub.finish(&args.run_id).await;
    // Only if the conversation still points at this run — a run that was
    // superseded must not clear its successor's slot.
    let _ = service::release_active_run(&ctx.db, &args.run_id).await;
    // The run has settled and its record says so. Tell the task's webhooks —
    // from here, the node that ran it, so this does not depend on the node
    // that took the request still being there.
    // After the start has been announced, so a webhook hears the two in order
    // (and the start is not lost to the clean-up that follows a terminal task).
    #[cfg(feature = "a2a")]
    {
        let _ = announced.await;
        super::a2a::push::notify(&ctx.db, &args.run_id, super::a2a::push::Moment::Settled).await;
    }
    result
}

/// Aborts the wrapped task when dropped, so the heartbeat stops however
/// [`execute`] ends (including being cancelled itself).
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The sink a run emits into: the run hub, with the task record kept in step.
type RunSink = TaskSink<HubSink>;

/// The body of [`execute`]: everything up to and including the run loop.
async fn drive(
    ctx: &AppContext,
    registry: &AgentRegistry,
    args: &RunArgs,
    cancel: CancellationToken,
    sink: &Arc<RunSink>,
) -> Result<()> {
    let uuid =
        Uuid::parse_str(&args.conversation_pid).map_err(|e| Error::Message(e.to_string()))?;
    let conversation = conversations::Entity::find()
        .filter(conversations::Column::Pid.eq(uuid))
        .one(&ctx.db)
        .await?
        .ok_or(Error::NotFound)?;
    let agent = registry
        .get(&conversation.agent_id)
        .ok_or(Error::NotFound)?;

    let store = DbStore::new(ctx.db.clone(), conversation.id).with_run(args.run_id.clone());
    // The task this run is a segment of (its own id unless it answers an
    // interrupt), so what it produces is attributed to the task.
    let task_id = task::get(&ctx.db, &args.run_id)
        .await?
        .map_or_else(|| args.run_id.clone(), |t| t.task_id);
    seed_turn(&store, &args.input).await?;

    // Rebuild all request-scoped dependencies here, on the *executing* node,
    // from the app context + the (serialized) principal + the persisted
    // conversation row. Nothing below crosses a durable job payload, so inline
    // and worker execution behave identically and tokens are always fresh.
    let actx = AgentCtx {
        app: ctx,
        thread_id: conversation.pid.to_string(),
        conversation_id: conversation.id,
        mode: conversation.mode.clone(),
        principal: args.principal.clone(),
        scope: conversation.scope.clone(),
        extensions: agent.extensions(ctx, &args.principal),
    };
    let mut system = agent.system_prompt(&actx).await?;
    if let Some(plan) = agent.planner(&actx) {
        system.push_str("\n\n# Planning\n");
        system.push_str(&plan);
    }
    let authz = agent.authorizer(&actx);
    let tokens = agent.token_resolver(&actx);
    let embedder = agent.embedder(&actx);
    let guardrail = agent.guardrail(&actx);
    let budget = agent.budget(&actx);
    let hooks = agent.hooks();
    let mut provider = service::provider_for_agent(ctx, agent.name(), &agent.model());
    // Structured output: constrain the answer to the agent's response schema.
    // A no-op on providers without structured output (e.g. the stub).
    if let Some(schema) = agent.response_schema_text(&actx) {
        provider.set_response_format_text(&schema);
    }
    if let Some(extra) = agent.extra_body(&actx) {
        provider.set_extra_body(extra);
    }

    // The run's tool context: app deps, principal, scope, token resolver, the
    // (hub) event sink so tools can emit `CUSTOM` events, and the conversation's
    // artifact store.
    let artifacts: Arc<dyn ArtifactStore> =
        Arc::new(DbArtifactStore::new(ctx.db.clone(), conversation.id).with_task(task_id));
    let memory: Arc<dyn MemoryStore> = Arc::new(DbMemoryStore::new(
        ctx.db.clone(),
        conversation.scope.clone(),
        Some(conversation.id),
        embedder,
    ));
    let tool_ctx = actx
        .tool_context(args.run_id.clone())
        .with_tokens(tokens)
        .with_sink(sink.clone())
        .with_artifacts(artifacts)
        .with_memory(memory);

    // The agent's own tools plus the framework's built-in artifact / context /
    // memory tools. App tools win on any name collision (first-registered wins).
    // Tools the authorizer hides are neither offered nor runnable.
    let tools = Arc::new(Offered {
        inner: CompositeToolExecutor::default()
            .with(agent.tools())
            .with(builtin_artifact_tools())
            .with(builtin_context_tools())
            .with(builtin_memory_tools())
            .with(builtin_state_tools())
            .with(builtin_interact_tools()),
        authz: authz.clone(),
    });

    // Auto-title a fresh conversation from its first user message (cheap
    // heuristic — no extra model call).
    if conversation.title.is_none() {
        if let Some(msg) = &args.input.message {
            let title: String = msg.trim().chars().take(60).collect();
            if !title.is_empty() {
                let _ = service::set_title(&ctx.db, conversation.id, &title).await;
            }
        }
    }

    // Stream the current shared state so a connecting client can render it
    // before the run produces any deltas.
    if let Some(state) = conversation.state.clone() {
        let _ = sink
            .emit(AgentEvent::StateSnapshot { snapshot: state })
            .await;
    }

    let params = RunParams {
        system,
        run_id: args.run_id.clone(),
        thread_id: conversation.pid.to_string(),
        agent: agent.name().to_string(),
        auto_approve: false,
        max_tool_turns: 8,
        tool_timeout: None,
        hooks,
        tool_ctx,
        guardrail,
        budget,
        cancel,
    };

    // The agents this one may delegate to, each as a tool that runs the
    // delegate as a run of its own. A run already `MAX_DEPTH` delegations deep
    // gets none, which is what bounds agents delegating to agents.
    let mut delegates = SubagentRegistry::default();
    let mut delegating = false;
    if args.depth < delegate::MAX_DEPTH {
        let shared = Arc::new(registry.clone());
        for name in agent.subagents(&actx) {
            // An agent cannot delegate to itself or to an agent that is not
            // registered.
            let Some(target) = registry.get(&name).filter(|_| name != agent.name()) else {
                continue;
            };
            delegates.register(TaskSubagent::new(
                ctx,
                shared.clone(),
                &name,
                target.description(),
                args,
                conversation.scope.clone(),
            ));
            delegating = true;
        }
    }

    match (args.input.resume.first().cloned(), delegating) {
        (Some(item), false) => {
            resume(
                &store,
                tools,
                &provider,
                sink.as_ref(),
                &params,
                &authz,
                &item,
            )
            .await
        }
        (Some(item), true) => {
            resume_with_subagents(
                &store,
                tools,
                &provider,
                sink.as_ref(),
                &params,
                &authz,
                &delegates,
                &item,
            )
            .await
        }
        (None, false) => run_turn(&store, tools, &provider, sink.as_ref(), &params, &authz).await,
        (None, true) => {
            run_turn_with_subagents(
                &store,
                tools,
                &provider,
                sink.as_ref(),
                &params,
                &authz,
                &delegates,
            )
            .await
        }
    }
}

/// Drive a run on an in-process background task (the inline execution path).
/// `cancel` is the token from the caller's `hub.start(run_id)` handle.
pub fn spawn_inline(
    ctx: AppContext,
    registry: Arc<AgentRegistry>,
    args: RunArgs,
    cancel: CancellationToken,
) {
    tokio::spawn(async move {
        let _ = execute(&ctx, &registry, &args, cancel).await;
    });
}

/// Start a run on an existing conversation: open its [task](super::task),
/// register it in the hub, mark it as the conversation's active run, then drive
/// it — durably onto the background
/// queue when `agui.execution=worker` (and a `BackgroundQueue` is configured),
/// otherwise inline. Shared by the HTTP controller and [`start_run`].
///
/// The triggering message is not persisted here — [`execute`] seeds it — so the
/// same call works whether the run is picked up now (inline) or later (worker).
///
/// A conversation runs one thing at a time. If it already has a live run this
/// refuses with `409 Conflict` (`run_in_progress`) and starts nothing. A run
/// that is no longer live — settled, or abandoned by a dead executor (see
/// [`task::expire_if_stale`]) — does not hold the conversation.
///
/// # Errors
/// `409 Conflict` while the conversation has a live run; otherwise propagates
/// hub / DB errors, or an enqueue failure in worker mode.
pub async fn dispatch_run(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    conversation_id: i32,
    args: RunArgs,
) -> Result<()> {
    dispatch(ctx, registry, conversation_id, args, Executor::Configured)
        .await
        .map(|_| ())
}

/// Who drives a dispatched run.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Executor {
    /// The executor `agui.execution` names: an in-process task, or the queue.
    Configured,
    /// The caller, on its own task ([`execute_job`]).
    Caller,
}

/// [`dispatch_run`], handing the run to `executor`. With [`Executor::Caller`]
/// it returns the run's cancellation token for the caller to [`execute`] with.
async fn dispatch(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    conversation_id: i32,
    args: RunArgs,
    executor: Executor,
) -> Result<Option<CancellationToken>> {
    let conversation = conversations::Entity::find_by_id(conversation_id)
        .one(&ctx.db)
        .await?
        .ok_or(Error::NotFound)?;
    // Refuse while the conversation's current run is live. This comes before
    // the task is opened: re-posting a live run's own id must not reset it.
    let holder = conversation.active_run_id.clone();
    if let Some(current) = &holder {
        if !task::expire_if_stale(&ctx.db, current).await? {
            return Err(run_in_progress());
        }
    }
    // A run id names one run. Once that run has settled the id is spent: a
    // settled task is never restarted.
    if task::get(&ctx.db, &args.run_id)
        .await?
        .is_some_and(|t| t.state.is_settled())
    {
        return Err(Error::CustomError(
            axum::http::StatusCode::CONFLICT,
            crate::controller::ErrorDetail::new(
                "run_already_settled",
                "this run id has already been used by a run that settled",
            ),
        ));
    }
    // Answering an interrupt is consent on someone's behalf: only a principal
    // the agent accepts may give it. Checked before the paused run is closed,
    // so a refused answer leaves it waiting for the right person.
    if !args.input.resume.is_empty() {
        if let Some(paused) = task::paused(&ctx.db, conversation.id).await? {
            let allowed = registry
                .get(&conversation.agent_id)
                .is_none_or(|agent| agent.may_answer(paused.subject.as_deref(), &args.principal));
            if !allowed {
                return Err(Error::CustomError(
                    axum::http::StatusCode::FORBIDDEN,
                    crate::controller::ErrorDetail::new(
                        "not_your_run",
                        "only the person who started this run may answer it",
                    ),
                ));
            }
        }
    }
    task::submit(
        &ctx.db,
        NewTask {
            run_id: args.run_id.clone(),
            conversation_id: Some(conversation.id),
            agent: Some(conversation.agent_id),
            scope: conversation.scope,
            subject: args.principal.subject.clone(),
            resumes: !args.input.resume.is_empty(),
            parent: args.parent_run_id.clone(),
        },
    )
    .await?;
    // Take the conversation, atomically: of two requests racing past the check
    // above, one gets the slot. The slot can also change under us for a benign
    // reason — the run that held it settled and released it just now (a user
    // answering an approval the moment it appears) — so on a miss, look at who
    // holds it now and try again against that.
    let mut expected = holder;
    let mut acquired = false;
    for _ in 0..3 {
        if service::acquire_active_run(&ctx.db, conversation_id, expected.as_deref(), &args.run_id)
            .await?
        {
            acquired = true;
            break;
        }
        let current = conversations::Entity::find_by_id(conversation_id)
            .one(&ctx.db)
            .await?
            .and_then(|c| c.active_run_id);
        match &current {
            // The same request sent twice: the other copy won, and the task is
            // its to run.
            Some(run) if *run == args.run_id => return Err(run_in_progress()),
            Some(run) if !task::expire_if_stale(&ctx.db, run).await? => break,
            _ => expected = current,
        }
    }
    if !acquired {
        // The task just opened will never run.
        task::reject(
            &ctx.db,
            &args.run_id,
            "conversation already has a run in progress",
        )
        .await?;
        return Err(run_in_progress());
    }
    let started = start_claimed(ctx, registry, &args, executor).await;
    if let Err(err) = &started {
        // Nothing will execute this run: fail it and free the conversation.
        let _ = task::reject(&ctx.db, &args.run_id, &err.to_string()).await;
        let _ = service::release_active_run(&ctx.db, &args.run_id).await;
    }
    started
}

fn run_in_progress() -> Error {
    Error::CustomError(
        axum::http::StatusCode::CONFLICT,
        crate::controller::ErrorDetail::new(
            "run_in_progress",
            "this conversation already has a run in progress",
        ),
    )
}

/// Register the run in the hub and hand it to `executor`; for
/// [`Executor::Caller`], return the run's cancellation token instead. The
/// caller holds the conversation's active-run slot.
async fn start_claimed(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    args: &RunArgs,
    executor: Executor,
) -> Result<Option<CancellationToken>> {
    let args = args.clone();
    let hub = run_hub(ctx);
    let handle = hub.start(&args.run_id).await?;
    if executor == Executor::Caller {
        return Ok(Some(handle.cancel));
    }

    let execution = ctx
        .config
        .agui
        .as_ref()
        .map(|a| a.execution.clone())
        .unwrap_or_default();
    match execution {
        ExecutionConfig::Inline => {
            spawn_inline(ctx.clone(), registry.clone(), args, handle.cancel);
        }
        // Durable: enqueue so the run outlives this process. Worker execution
        // only makes sense with a real queue — if the app is not in
        // `BackgroundQueue` mode, `perform_later` would run the job with an
        // empty registry, so fall back to inline instead of failing the run.
        ExecutionConfig::Worker if ctx.config.workers.mode == WorkerMode::BackgroundQueue => {
            RunAgentJob::perform_later(ctx, args).await?;
        }
        ExecutionConfig::Worker => {
            tracing::warn!(
                target: "loco_rs::agui",
                "agui.execution=worker requires workers.mode=BackgroundQueue; running inline"
            );
            spawn_inline(ctx.clone(), registry.clone(), args, handle.cancel);
        }
    }
    Ok(None)
}

/// A headless run that was started: the new conversation's public id and the run
/// id, so a caller can later poll the run's [task](super::task)
/// ([`task::get`](super::task::get)) for its state and result, read `messages`,
/// or attach to the stream (`GET .../stream`).
#[derive(Debug, Clone)]
pub struct StartedRun {
    /// Public id (`pid`) of the conversation opened for the run.
    pub conversation_pid: String,
    /// The run id.
    pub run_id: String,
    /// Numeric id of the opened conversation.
    pub conversation_id: i32,
}

/// Start an agent run with **no HTTP request and no client attached** — from a
/// task, the scheduler, or another worker (generate a report, run a nightly
/// digest, ...).
///
/// Opens a fresh conversation for `agent_id`, hands it `message`, and dispatches
/// the run: durably onto the background-worker queue when `agui.execution=worker`
/// (see [`dispatch_run`]), otherwise inline. Returns the ids so the caller can
/// read the assistant's reply from `messages` afterward — or, more usefully for
/// a report, have the agent's tool write the artifact and treat that as the
/// deliverable.
///
/// ```rust,ignore
/// let run = loco_rs::agui::start_run(
///     &ctx,
///     &std::sync::Arc::new(crate::agents::registry()),
///     "report_writer",
///     "Generate the Q3 sales report",
///     Principal::default(),
///     None, // or Some(json!({ "organization_id": 42 })) to tenant the run
/// ).await?;
/// // later: `loco_rs::agui::task::get(&ctx.db, &run.run_id)` → state + result
/// ```
///
/// `scope` is the tenancy value stamped on the opened conversation (the same
/// value a request-driven [`ScopeResolver`](super::scope::ScopeResolver) would
/// produce), so headless/offline runs are tenanted identically to HTTP ones and
/// the executing node reads it back off the row.
///
/// # Errors
/// Returns [`Error::NotFound`] if `agent_id` is not in the registry; otherwise
/// propagates DB / hub / enqueue errors.
pub async fn start_run(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    agent_id: &str,
    message: impl Into<String>,
    principal: Principal,
    scope: Option<serde_json::Value>,
) -> Result<StartedRun> {
    let (run, args) = open_run(ctx, registry, agent_id, message.into(), principal, scope).await?;
    dispatch_run(ctx, registry, run.conversation_id, args).await?;
    Ok(run)
}

/// Open a fresh conversation for `agent_id` and the arguments of its first run.
async fn open_run(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    agent_id: &str,
    message: String,
    principal: Principal,
    scope: Option<serde_json::Value>,
) -> Result<(StartedRun, RunArgs)> {
    if registry.get(agent_id).is_none() {
        return Err(Error::NotFound);
    }
    let pid = Uuid::new_v4();
    let conversation = conversations::ActiveModel {
        pid: Set(pid),
        agent_id: Set(agent_id.to_string()),
        status: Set(Some("idle".to_string())),
        scope: Set(scope),
        ..Default::default()
    }
    .insert(&ctx.db)
    .await?;

    let run_id = Uuid::new_v4().to_string();
    let args = RunArgs {
        conversation_pid: pid.to_string(),
        run_id: run_id.clone(),
        input: RunAgentInput {
            run_id: None,
            message: Some(message),
            resume: Vec::new(),
        },
        principal,
        ..Default::default()
    };
    let run = StartedRun {
        conversation_pid: pid.to_string(),
        run_id,
        conversation_id: conversation.id,
    };
    Ok((run, args))
}

/// Run an agent as a **job**: one input in, one typed result out, no client
/// attached. Starts the run ([`start_run`], so it is queued or inline per
/// `agui.execution`), waits for it to settle, and reads its result as `T`.
///
/// Declare the shape of the answer with
/// [`Agent::response_schema`](super::agent::Agent::response_schema) so the
/// model is constrained to it. For work the caller should not block on, call
/// [`start_run`] and later [`task::wait`] / [`task::get`] with the run id.
///
/// ```rust,ignore
/// #[derive(Deserialize)]
/// struct Rooms { rooms: Vec<Room> }
///
/// let found: Rooms = run_job(&ctx, &registry, "room_reader", floor_plan_text,
///     principal, scope, Duration::from_secs(120)).await?;
/// ```
///
/// # Errors
/// If the agent is unknown, the run fails, is canceled or rejected, pauses for
/// input (a job has nobody to answer), does not settle within `timeout`, or its
/// result is not a `T`. The error carries the run's own failure message.
pub async fn run_job<T: serde::de::DeserializeOwned>(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    agent_id: &str,
    input: impl Into<String>,
    principal: Principal,
    scope: Option<serde_json::Value>,
    timeout: std::time::Duration,
) -> Result<T> {
    let run = start_run(ctx, registry, agent_id, input, principal, scope).await?;
    let done = task::wait(&ctx.db, &run.run_id, timeout).await?;
    job_output(agent_id, done)
}

/// A settled job's result as `T`, or its failure as an error.
fn job_output<T: serde::de::DeserializeOwned>(agent_id: &str, done: task::AgentTask) -> Result<T> {
    match done.state {
        task::TaskState::Completed => done.output(),
        state => Err(Error::Message(format!(
            "agent job {agent_id} ended {state:?}: {}",
            done.error.unwrap_or_default()
        ))),
    }
}

/// [`run_job`], with the run driven **on the calling task** whatever
/// `agui.execution` says. It opens the conversation and task like any run (so
/// the run is recorded, tenanted by `scope` and cancellable through the hub),
/// then [`execute`]s it here and reads the result.
///
/// Use it from code that is itself running in a background worker: with
/// `agui.execution=worker`, [`run_job`] would enqueue the run and block this
/// worker until another one picks it up — with every worker busy that way, or
/// a single worker, nothing ever would. It also runs the job on exactly the
/// `ctx` given, so a caller can hand it a context with its own provider
/// settings (a tenant's API key, a model).
///
/// A run still going after `timeout` is cancelled (mid-stream included) and
/// is an `Err`.
///
/// # Errors
/// As [`run_job`].
pub async fn execute_job<T: serde::de::DeserializeOwned>(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    agent_id: &str,
    input: impl Into<String>,
    principal: Principal,
    scope: Option<serde_json::Value>,
    timeout: std::time::Duration,
) -> Result<T> {
    let (run, args) = open_run(ctx, registry, agent_id, input.into(), principal, scope).await?;
    let cancel = dispatch(
        ctx,
        registry,
        run.conversation_id,
        args.clone(),
        Executor::Caller,
    )
    .await?
    .ok_or_else(|| Error::string("the run was not handed to the caller"))?;
    let timed_out = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let timer = AbortOnDrop(tokio::spawn({
        let (cancel, timed_out) = (cancel.clone(), timed_out.clone());
        async move {
            tokio::time::sleep(timeout).await;
            timed_out.store(true, std::sync::atomic::Ordering::SeqCst);
            cancel.cancel();
        }
    }));
    // A failure is recorded on the run's task, which is read below.
    let _ = execute(ctx, registry, &args, cancel).await;
    drop(timer);
    let done = task::get(&ctx.db, &run.run_id)
        .await?
        .ok_or(Error::NotFound)?;
    if timed_out.load(std::sync::atomic::Ordering::SeqCst)
        && done.state != task::TaskState::Completed
    {
        return Err(Error::Message(format!(
            "run {} did not settle within {timeout:?}",
            run.run_id
        )));
    }
    job_output(agent_id, done)
}

/// The durable run job. Register one instance per process via
/// [`with_registry`](RunAgentJob::with_registry); the controller enqueues jobs
/// against it with [`perform_later`](BackgroundWorker::perform_later).
#[derive(Clone)]
pub struct RunAgentJob {
    ctx: AppContext,
    registry: Arc<AgentRegistry>,
}

impl RunAgentJob {
    /// Build the worker with the app's agent registry. Use this in
    /// `connect_workers` — the registry cannot be reconstructed from job args,
    /// so the running instance carries it.
    #[must_use]
    pub fn with_registry(ctx: &AppContext, registry: Arc<AgentRegistry>) -> Self {
        Self {
            ctx: ctx.clone(),
            registry,
        }
    }
}

#[async_trait]
impl BackgroundWorker<RunArgs> for RunAgentJob {
    /// Constructs the worker with an **empty** registry. Only the queue's
    /// `perform_later` (which enqueues by class name and never calls `build`)
    /// and the [`with_registry`](RunAgentJob::with_registry)-registered instance
    /// are on the durable path; `build` exists solely to satisfy the trait for
    /// the non-queue `perform_later` modes, which the worker execution path does
    /// not use.
    fn build(ctx: &AppContext) -> Self {
        Self {
            ctx: ctx.clone(),
            registry: Arc::new(AgentRegistry::new()),
        }
    }

    async fn perform(&self, args: RunArgs) -> Result<()> {
        // Take ownership of a poll-backed cancellation token on this node (the
        // row already exists — the web node created it before enqueuing).
        let handle = run_hub(&self.ctx).start(&args.run_id).await?;
        execute(&self.ctx, &self.registry, &args, handle.cancel).await
    }
}

#[cfg(all(test, feature = "agui", feature = "with-db"))]
pub(crate) mod tests {
    use sea_orm::{ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter};
    use sea_orm_migration::SchemaManager;

    use super::{seed_turn, DbStore, RunAgentInput};
    use crate::agui::entities::messages;
    use crate::agui::protocol::{ResumeItem, ResumePayload};
    use crate::schema::{create_table, ColType};

    // Create just the `messages` table (SQLite does not enforce the FK, so the
    // conversation row is unnecessary) so we can exercise `seed_turn` in
    // isolation, with no provider / network.
    async fn store_with_messages_table() -> DbStore {
        let ctx = crate::tests_cfg::app::get_app_context().await;
        let m = SchemaManager::new(&ctx.db);
        create_table(
            &m,
            "messages",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("conversation_id", ColType::IntegerNull),
                ("role", ColType::String),
                ("content", ColType::TextNull),
                ("parts", ColType::JsonBinaryNull),
                ("provider", ColType::StringNull),
                ("model", ColType::StringNull),
                ("usage", ColType::JsonBinaryNull),
                ("status", ColType::StringNull),
                ("run_id", ColType::StringNull),
            ],
            &[],
        )
        .await
        .expect("create messages table");
        DbStore::new(ctx.db, 1)
    }

    fn fresh(message: &str) -> RunAgentInput {
        RunAgentInput {
            run_id: None,
            message: Some(message.to_string()),
            resume: Vec::new(),
        }
    }

    #[tokio::test]
    async fn seeds_user_message_on_fresh_turn() {
        let store = store_with_messages_table().await;
        seed_turn(&store, &fresh("Generate the Q3 report"))
            .await
            .unwrap();

        let rows = messages::Entity::find().all(&store.db).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].role, "user");
        assert_eq!(rows[0].content.as_deref(), Some("Generate the Q3 report"));
    }

    #[tokio::test]
    async fn does_not_seed_on_resume() {
        let store = store_with_messages_table().await;
        let resume = RunAgentInput {
            run_id: None,
            message: None,
            resume: vec![ResumeItem {
                interrupt_id: "i1".to_string(),
                payload: ResumePayload {
                    approved: true,
                    input: None,
                },
            }],
        };
        seed_turn(&store, &resume).await.unwrap();
        assert_eq!(messages::Entity::find().count(&store.db).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn does_not_seed_empty_message() {
        let store = store_with_messages_table().await;
        let empty = RunAgentInput {
            run_id: None,
            message: None,
            resume: Vec::new(),
        };
        seed_turn(&store, &empty).await.unwrap();
        assert_eq!(messages::Entity::find().count(&store.db).await.unwrap(), 0);
    }

    // ---- End-to-end: dispatch → run loop (stub provider) → task record ----

    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::StreamExt;
    use sea_orm::{ActiveModelTrait, Set};

    use super::{dispatch_run, execute, AgentRegistry, Principal, RunArgs};
    use crate::agui::agent::{Agent, AgentCtx};
    use crate::agui::entities::conversations;
    use crate::agui::hub::run_hub;
    use crate::agui::task::NewTask;
    use crate::agui::task::{self, AgentTask, TaskState};
    use crate::agui::tool::Tools;
    use crate::app::AppContext;
    use crate::config::{AguiConfig, ProviderConfig, ProviderSettings};

    struct Echo;

    #[async_trait::async_trait]
    impl Agent for Echo {
        fn name(&self) -> &str {
            "echo"
        }
        fn model(&self) -> String {
            "stub-model".to_string()
        }
        async fn system_prompt(&self, _ctx: &AgentCtx<'_>) -> crate::Result<String> {
            Ok("You echo.".to_string())
        }
        fn tools(&self) -> Tools {
            Tools::new()
        }
    }

    /// An app context on the stub provider with every agent table created.
    pub(crate) async fn agent_app() -> (AppContext, Arc<AgentRegistry>) {
        let mut ctx = crate::tests_cfg::app::get_app_context().await;
        if let Some(db) = task::tests::postgres_schema().await {
            ctx.db = db;
        }
        // With `AGUI_TEST_SHARED_HUB` set, runs stream through the multi-node
        // hub (over the test cable) instead of the in-process one.
        if std::env::var("AGUI_TEST_SHARED_HUB").is_ok() {
            let cable = crate::agui::hub::test_cable().await;
            let hub: Arc<dyn crate::agui::hub::RunHub> = Arc::new(
                crate::agui::hub::SharedRunHub::new(ctx.db.clone(), Some(cable)),
            );
            ctx.shared_store.insert(hub);
        }
        ctx.config.agui = Some(AguiConfig {
            provider: ProviderConfig::Stub(ProviderSettings::default()),
            hub: Default::default(),
            execution: Default::default(),
        });
        let m = SchemaManager::new(&ctx.db);
        let tables: [(&str, Vec<(&str, ColType)>); 8] = [
            (
                "agent_push_configs",
                vec![
                    ("task_id", ColType::String),
                    ("config_id", ColType::String),
                    ("config", ColType::JsonBinary),
                ],
            ),
            (
                "conversations",
                vec![
                    ("agent_id", ColType::String),
                    ("title", ColType::StringNull),
                    ("mode", ColType::StringNull),
                    ("status", ColType::StringNull),
                    ("active_run_id", ColType::StringNull),
                    ("scope", ColType::JsonBinaryNull),
                    ("metadata", ColType::JsonBinaryNull),
                    ("state", ColType::JsonBinaryNull),
                ],
            ),
            (
                "messages",
                vec![
                    ("conversation_id", ColType::Integer),
                    ("role", ColType::String),
                    ("content", ColType::TextNull),
                    ("parts", ColType::JsonBinaryNull),
                    ("provider", ColType::StringNull),
                    ("model", ColType::StringNull),
                    ("usage", ColType::JsonBinaryNull),
                    ("status", ColType::StringNull),
                    ("run_id", ColType::StringNull),
                ],
            ),
            (
                "tool_calls",
                vec![
                    ("message_id", ColType::Integer),
                    ("tool_call_id", ColType::String),
                    ("name", ColType::String),
                    ("arguments", ColType::JsonBinaryNull),
                    ("status", ColType::String),
                    ("result", ColType::JsonBinaryNull),
                    ("duration_ms", ColType::BigIntegerNull),
                ],
            ),
            (
                "context_items",
                vec![
                    ("conversation_id", ColType::Integer),
                    ("message_id", ColType::IntegerNull),
                    ("kind", ColType::String),
                    ("name", ColType::String),
                    ("reference", ColType::StringNull),
                    ("content", ColType::TextNull),
                    ("metadata", ColType::JsonBinaryNull),
                ],
            ),
            (
                "artifacts",
                vec![
                    ("conversation_id", ColType::Integer),
                    ("name", ColType::String),
                    ("kind", ColType::StringNull),
                    ("content", ColType::TextNull),
                    ("reference", ColType::StringNull),
                    ("tags", ColType::JsonBinaryNull),
                    ("metadata", ColType::JsonBinaryNull),
                    ("version", ColType::IntegerWithDefault(1)),
                    ("task_id", ColType::StringNull),
                ],
            ),
            (
                "memories",
                vec![
                    ("scope", ColType::JsonBinaryNull),
                    ("conversation_id", ColType::IntegerNull),
                    ("kind", ColType::StringNull),
                    ("content", ColType::Text),
                    ("embedding", ColType::JsonBinaryNull),
                    ("metadata", ColType::JsonBinaryNull),
                ],
            ),
            (
                "agent_runs",
                vec![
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
            ),
        ];
        for (name, cols) in tables {
            let mut all = vec![("id", ColType::PkAuto), ("pid", ColType::UuidUniq)];
            all.extend(cols);
            create_table(&m, name, &all, &[]).await.expect(name);
        }
        let mut registry = AgentRegistry::new();
        registry.register(Echo);
        (ctx, Arc::new(registry))
    }

    pub(crate) async fn conversation(ctx: &AppContext, agent: &str) -> conversations::Model {
        conversations::ActiveModel {
            pid: Set(uuid::Uuid::new_v4()),
            agent_id: Set(agent.to_string()),
            scope: Set(Some(serde_json::json!({ "organization_id": 42 }))),
            ..Default::default()
        }
        .insert(&ctx.db)
        .await
        .unwrap()
    }

    /// Dispatch a run and wait for its task to settle.
    async fn run_to_settled(
        ctx: &AppContext,
        registry: &Arc<AgentRegistry>,
        conv: &conversations::Model,
        input: RunAgentInput,
    ) -> AgentTask {
        let run_id = uuid::Uuid::new_v4().to_string();
        let args = RunArgs {
            conversation_pid: conv.pid.to_string(),
            run_id: run_id.clone(),
            input,
            principal: Principal {
                subject: Some("user-1".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        dispatch_run(ctx, registry, conv.id, args).await.unwrap();
        for _ in 0..200 {
            let task = task::get(&ctx.db, &run_id).await.unwrap().unwrap();
            if task.state.is_settled() {
                return task;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("run {run_id} did not settle");
    }

    async fn event_names(ctx: &AppContext, run_id: &str) -> Vec<String> {
        // The in-memory hub keeps a finished run's buffer for a grace period;
        // its live tail stays open, so take only what is already there.
        let stream = run_hub(ctx).subscribe(run_id, 0).await.unwrap();
        let mut names = Vec::new();
        let mut stream =
            stream.take_until(Box::pin(tokio::time::sleep(Duration::from_millis(100))));
        while let Some(ev) = stream.next().await {
            names.push(ev.name);
        }
        names
    }

    async fn active_run(ctx: &AppContext, id: i32) -> Option<String> {
        conversations::Entity::find_by_id(id)
            .one(&ctx.db)
            .await
            .unwrap()
            .unwrap()
            .active_run_id
    }

    #[tokio::test]
    async fn a_dispatched_run_leaves_a_completed_task() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        let task = run_to_settled(&ctx, &registry, &conv, fresh("hello there")).await;

        assert_eq!(task.state, TaskState::Completed);
        // The stub streams its canned reply in chunks; the task holds what was streamed.
        assert!(task
            .result
            .as_deref()
            .unwrap_or_default()
            .starts_with("Hello from"));
        assert_eq!(task.agent.as_deref(), Some("echo"));
        assert_eq!(task.conversation_id, Some(conv.id));
        assert_eq!(task.subject.as_deref(), Some("user-1"));
        assert_eq!(task.scope, conv.scope);
        assert!(task.finished_at.is_some());

        let names = event_names(&ctx, &task.id).await;
        assert_eq!(names.first().map(String::as_str), Some("RUN_STARTED"));
        assert_eq!(names.last().map(String::as_str), Some("RUN_FINISHED"));
        // `execute` clears the active run just after the task settles.
        for _ in 0..40 {
            if active_run(&ctx, conv.id).await.is_none() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("active run was not cleared");
    }

    #[tokio::test]
    async fn a_run_that_cannot_start_fails_its_task_and_ends_the_stream() {
        let (ctx, registry) = agent_app().await;
        // The conversation names an agent the registry does not have.
        let conv = conversation(&ctx, "ghost").await;
        let task = run_to_settled(&ctx, &registry, &conv, fresh("hello")).await;

        assert_eq!(task.state, TaskState::Failed);
        assert!(task.error.is_some());
        assert_eq!(event_names(&ctx, &task.id).await, ["RUN_ERROR"]);
        for _ in 0..40 {
            if active_run(&ctx, conv.id).await.is_none() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("active run was not cleared");
    }

    #[tokio::test]
    async fn an_approval_pauses_the_task_and_the_resume_continues_it() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        // A write intent makes the stub call a (built-in) write tool, which
        // needs approval.
        let paused = run_to_settled(&ctx, &registry, &conv, fresh("create a note")).await;
        assert_eq!(paused.state, TaskState::InputRequired);
        let interrupt = paused.interrupt.clone().expect("pending interrupt");
        let interrupt_id = interrupt["id"].as_str().unwrap().to_string();

        let resume = RunAgentInput {
            run_id: None,
            message: None,
            resume: vec![ResumeItem {
                interrupt_id,
                payload: ResumePayload {
                    approved: false,
                    input: None,
                },
            }],
        };
        let resumed = run_to_settled(&ctx, &registry, &conv, resume).await;
        assert_eq!(resumed.state, TaskState::Completed);

        let closed = task::get(&ctx.db, &paused.id).await.unwrap().unwrap();
        assert_eq!(closed.state, TaskState::Completed);
        assert_eq!(closed.resumed_by.as_deref(), Some(resumed.id.as_str()));
    }

    /// `Echo` under permission rules.
    struct Ruled(crate::agui::PermissionRules);

    #[async_trait::async_trait]
    impl Agent for Ruled {
        fn name(&self) -> &str {
            "ruled"
        }
        fn model(&self) -> String {
            "stub-model".to_string()
        }
        async fn system_prompt(&self, _ctx: &AgentCtx<'_>) -> crate::Result<String> {
            Ok("You echo.".to_string())
        }
        fn tools(&self) -> Tools {
            Tools::new()
        }
        fn authorizer(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn crate::agui::runtime::ToolAuthorizer> {
            Arc::new(self.0.clone())
        }
    }

    /// The write tool the stub reaches for on a write intent: the one `Echo`
    /// pauses on.
    async fn stub_write_tool(ctx: &AppContext, registry: &Arc<AgentRegistry>) -> String {
        let conv = conversation(ctx, "echo").await;
        let paused = run_to_settled(ctx, registry, &conv, fresh("create a note")).await;
        let interrupt = paused.interrupt.expect("pending interrupt");
        interrupt["payload"]["tool_name"]
            .as_str()
            .or_else(|| interrupt["payload"]["name"].as_str())
            .expect("the interrupt names its tool")
            .to_string()
    }

    fn with_ruled(rules: crate::agui::PermissionRules) -> Arc<AgentRegistry> {
        let mut registry = AgentRegistry::new();
        registry.register(Echo);
        registry.register(Ruled(rules));
        Arc::new(registry)
    }

    #[tokio::test]
    async fn an_allow_rule_lets_a_write_tool_run_without_asking() {
        let (ctx, registry) = agent_app().await;
        let tool = stub_write_tool(&ctx, &registry).await;
        let registry = with_ruled(crate::agui::PermissionRules::new().allow(tool));
        let conv = conversation(&ctx, "ruled").await;
        let task = run_to_settled(&ctx, &registry, &conv, fresh("create a note")).await;
        assert_eq!(task.state, TaskState::Completed);
        assert!(task.interrupt.is_none());
    }

    #[tokio::test]
    async fn a_denied_tool_is_not_offered_to_the_model() {
        let (ctx, registry) = agent_app().await;
        let tool = stub_write_tool(&ctx, &registry).await;
        let registry = with_ruled(crate::agui::PermissionRules::new().deny(tool.clone()));
        let conv = conversation(&ctx, "ruled").await;
        let task = run_to_settled(&ctx, &registry, &conv, fresh("create a note")).await;
        // The stub reaches for the first write tool it is offered. Whatever it
        // did, it was not the denied one.
        if let Some(interrupt) = &task.interrupt {
            assert!(!interrupt.to_string().contains(&tool), "{interrupt}");
        }
        let names = event_names(&ctx, &task.id).await;
        assert!(!names.is_empty());
    }

    #[tokio::test]
    async fn only_the_person_who_started_a_run_may_answer_it() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        let paused = run_to_settled(&ctx, &registry, &conv, fresh("create a note")).await;
        let interrupt_id = paused.interrupt.clone().unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        let answer = |subject: &str| RunArgs {
            conversation_pid: conv.pid.to_string(),
            run_id: uuid::Uuid::new_v4().to_string(),
            input: RunAgentInput {
                run_id: None,
                message: None,
                resume: vec![ResumeItem {
                    interrupt_id: interrupt_id.clone(),
                    payload: ResumePayload {
                        approved: true,
                        input: None,
                    },
                }],
            },
            principal: Principal {
                subject: Some(subject.to_string()),
                ..Default::default()
            },
            ..Default::default()
        };

        // Someone else — another user, or an agent acting for one — is refused,
        // and the run stays paused for its owner.
        let err = dispatch_run(&ctx, &registry, conv.id, answer("user-2"))
            .await
            .unwrap_err();
        assert!(
            matches!(&err, crate::Error::CustomError(code, _) if *code == axum::http::StatusCode::FORBIDDEN),
            "{err:?}"
        );
        let still = task::get(&ctx.db, &paused.id).await.unwrap().unwrap();
        assert_eq!(still.state, TaskState::InputRequired);
        assert!(still.interrupt.is_some());

        // The starter (run_to_settled runs as user-1) may.
        dispatch_run(&ctx, &registry, conv.id, answer("user-1"))
            .await
            .unwrap();
    }

    fn run_args(conv: &conversations::Model, run_id: &str, message: &str) -> RunArgs {
        RunArgs {
            conversation_pid: conv.pid.to_string(),
            run_id: run_id.to_string(),
            input: fresh(message),
            principal: Principal::default(),
            ..Default::default()
        }
    }

    fn is_conflict(err: &crate::Error) -> bool {
        matches!(err, crate::Error::CustomError(code, _) if *code == axum::http::StatusCode::CONFLICT)
    }

    #[tokio::test]
    async fn a_conversation_with_a_live_run_refuses_another() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        // A run another node is executing right now.
        let live = NewTask {
            run_id: "live".into(),
            conversation_id: Some(conv.id),
            ..Default::default()
        };
        task::submit(&ctx.db, live).await.unwrap();
        task::claim(&ctx.db, "live").await.unwrap();
        crate::agui::service::set_active_run(&ctx.db, conv.id, Some("live"))
            .await
            .unwrap();

        let err = dispatch_run(&ctx, &registry, conv.id, run_args(&conv, "second", "hi"))
            .await
            .unwrap_err();
        assert!(is_conflict(&err), "{err:?}");
        // Nothing was opened for the refused run, and the live one is untouched.
        assert!(task::get(&ctx.db, "second").await.unwrap().is_none());
        assert_eq!(active_run(&ctx, conv.id).await.as_deref(), Some("live"));
        // Re-posting the live run's own id does not reset it either.
        let err = dispatch_run(&ctx, &registry, conv.id, run_args(&conv, "live", "hi"))
            .await
            .unwrap_err();
        assert!(is_conflict(&err));
        let task = task::get(&ctx.db, "live").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Working);

        // Its node dies. The conversation is usable again and the dead run is failed.
        task::tests::silence(&ctx.db, "live", task::LEASE.as_secs() + 5).await;
        let next = run_to_settled(&ctx, &registry, &conv, fresh("hello again")).await;
        assert_eq!(next.state, TaskState::Completed);
        let dead = task::get(&ctx.db, "live").await.unwrap().unwrap();
        assert_eq!(dead.state, TaskState::Failed);
    }

    #[tokio::test]
    async fn a_job_delivered_twice_runs_once() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        let args = run_args(&conv, "dup", "hello");
        let new = NewTask {
            run_id: "dup".into(),
            conversation_id: Some(conv.id),
            ..Default::default()
        };
        task::submit(&ctx.db, new).await.unwrap();

        let (a, b) = tokio::join!(
            execute(&ctx, &registry, &args, Default::default()),
            execute(&ctx, &registry, &args, Default::default()),
        );
        a.unwrap();
        b.unwrap();
        // And a late third delivery, after it settled.
        execute(&ctx, &registry, &args, Default::default())
            .await
            .unwrap();

        let task = task::get(&ctx.db, "dup").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Completed);
        let rows = messages::Entity::find().all(&ctx.db).await.unwrap();
        let roles: Vec<&str> = rows.iter().map(|m| m.role.as_str()).collect();
        assert_eq!(roles, ["user", "assistant"]);
    }

    /// A job agent: a response schema, no tools.
    struct Rooms;

    #[async_trait::async_trait]
    impl Agent for Rooms {
        fn name(&self) -> &str {
            "rooms"
        }
        fn model(&self) -> String {
            "stub-model".to_string()
        }
        async fn system_prompt(&self, _ctx: &AgentCtx<'_>) -> crate::Result<String> {
            Ok("You list rooms.".to_string())
        }
        fn tools(&self) -> Tools {
            Tools::new()
        }
        fn response_schema(&self, _ctx: &AgentCtx<'_>) -> Option<serde_json::Value> {
            Some(serde_json::json!({ "type": "object" }))
        }
    }

    #[derive(serde::Deserialize, Debug, PartialEq)]
    struct RoomList {
        rooms: Vec<String>,
    }

    #[tokio::test]
    async fn execute_job_runs_on_the_caller_and_returns_the_typed_result() {
        let (mut ctx, _) = agent_app().await;
        // Worker execution with no queue behind it: a run handed to the queue
        // would never execute, so this only passes if the caller drives it.
        if let Some(agui) = ctx.config.agui.as_mut() {
            agui.execution = crate::config::ExecutionConfig::Worker;
        }
        ctx.config.workers.mode = crate::config::WorkerMode::BackgroundQueue;
        ctx.shared_store
            .insert(crate::agui::provider::StubReplies::new().reply(
                "rooms",
                "Here they are:\n```json\n{\"rooms\": [\"Bed 2\",  \"Kitchen\"]}\n```",
            ));
        let mut registry = AgentRegistry::new();
        registry.register(Echo);
        registry.register(Rooms);
        let registry = Arc::new(registry);
        let scope = serde_json::json!({ "organization_id": 7 });

        let found: RoomList = super::execute_job(
            &ctx,
            &registry,
            "rooms",
            crate::agui::provider::multimodal_content(
                "List the rooms.",
                &["data:image/png;base64,AAAA".to_string()],
            ),
            Principal::default(),
            Some(scope.clone()),
            Duration::from_secs(10),
        )
        .await
        .unwrap();
        // The canned reply arrives as written (whitespace inside strings kept).
        assert_eq!(found.rooms, ["Bed 2", "Kitchen"]);

        // The run is recorded like any other, in the given scope.
        let conv = conversations::Entity::find()
            .filter(conversations::Column::AgentId.eq("rooms"))
            .one(&ctx.db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(conv.scope, Some(scope));
        let rows = messages::Entity::find()
            .filter(messages::Column::ConversationId.eq(conv.id))
            .all(&ctx.db)
            .await
            .unwrap();
        assert!(rows[0].content.as_deref().unwrap().contains("image_url"));

        // Another agent still gets the stub's own reply.
        let err = super::execute_job::<RoomList>(
            &ctx,
            &registry,
            "echo",
            "hello",
            Principal::default(),
            None,
            Duration::from_secs(10),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("no JSON"), "{err}");
        // An unknown agent opens nothing.
        let err = super::execute_job::<RoomList>(
            &ctx,
            &registry,
            "ghost",
            "hello",
            Principal::default(),
            None,
            Duration::from_secs(10),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, crate::Error::NotFound), "{err:?}");
    }

    #[tokio::test]
    async fn a_run_cancelled_in_the_queue_never_executes() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        let args = run_args(&conv, "queued", "hello");
        let new = NewTask {
            run_id: "queued".into(),
            conversation_id: Some(conv.id),
            ..Default::default()
        };
        task::submit(&ctx.db, new).await.unwrap();
        run_hub(&ctx).start("queued").await.unwrap();
        crate::agui::service::set_active_run(&ctx.db, conv.id, Some("queued"))
            .await
            .unwrap();
        assert!(task::request_cancel(&ctx.db, "queued").await.unwrap());

        execute(&ctx, &registry, &args, Default::default())
            .await
            .unwrap();
        let task = task::get(&ctx.db, "queued").await.unwrap().unwrap();
        assert_eq!(task.state, TaskState::Canceled);
        assert_eq!(event_names(&ctx, "queued").await, ["RUN_FINISHED"]);
        assert_eq!(messages::Entity::find().count(&ctx.db).await.unwrap(), 0);
        assert_eq!(active_run(&ctx, conv.id).await, None);
    }
}
