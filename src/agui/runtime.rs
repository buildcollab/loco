//! # Reusable agent run-loop
//!
//! [`run_turn`] and [`resume`] drive a streaming agent turn end to end, wiring a
//! [`Provider`] to an app-supplied [`ConversationStore`] (persistence) and
//! [`ToolExecutor`] (tool implementations), emitting [`AgentEvent`]s into an
//! [`EventSink`] as it goes.
//!
//! The loop is deliberately free of any application concepts (no citation
//! parsing, personas, scopes, or concrete tables). Everything app-specific
//! arrives through the traits below; the app does its own post-processing
//! inside its [`ConversationStore::finalize_assistant_message`] implementation.
//!
//! Before each tool call runs, the loop consults an app-supplied
//! [`ToolAuthorizer`], which may [`Allow`](ToolDecision::Allow),
//! [`Deny`](ToolDecision::Deny) (a model-visible refusal), or
//! [`RequireApproval`](ToolDecision::RequireApproval) (force the human-approval
//! interrupt). Pass [`AllowAll`] to keep the built-in write-approval behavior.
//!
//! ## Emitted event sequence
//!
//! ```text
//! RUN_STARTED
//! TEXT_MESSAGE_START
//!   (TEXT_MESSAGE_CONTENT*)
//!   (TOOL_CALL_START TOOL_CALL_ARGS TOOL_CALL_END TOOL_CALL_RESULT)*   // per executed tool
//! TEXT_MESSAGE_END
//! RUN_FINISHED(success)
//! ```
//!
//! A write tool without `auto_approve` short-circuits to
//! `RUN_FINISHED(interrupt)` and leaves a `pending` tool call for [`resume`].

use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures_util::FutureExt;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, instrument, warn};

use crate::agui::agent::{AgentHooks, NoopHooks, RunCtx};
use crate::agui::content::{part_text_cited, redact_for_client, Citation};
use crate::agui::context::ToolContext;
use crate::agui::guardrail::{BudgetLimiter, Guardrail, NoGuardrail, Unlimited};
use crate::agui::protocol::{
    part_text, part_tool_result, part_tool_use, AgentEvent, Interrupt, ResumeItem, RunOutcome,
};
use crate::agui::provider::{
    ChatMessage, Provider, ToolCallReq, ToolKind, ToolSpec, TurnOutcome, Usage,
};
use crate::agui::subagent::{SubagentCtx, SubagentRegistry, SubagentStep};
use crate::agui::transport::EventSink;
use crate::{Error, Result};

/// Name of the `CUSTOM` event that carries model citations to the client:
/// `{"messageId": "...", "citations": [Citation]}` (see
/// [`Citation`](crate::agui::content::Citation) for the fields).
pub const CITATIONS_EVENT: &str = "citations";

/// Key under which a bubbled-up subagent's suspended state is stashed in the
/// parent pending delegation call's arguments (so `resume` can route back).
const SUBAGENT_STATE_KEY: &str = "__subagent_state";

/// Name of the built-in tool whose approval interrupt is answered by the user's
/// free-text `input` on resume (rather than by re-executing the tool).
pub const ASK_USER_TOOL: &str = "ask_user";

/// Handle to a persisted message, identified by its public id (used verbatim in
/// emitted events).
#[derive(Debug, Clone)]
pub struct MessageRef {
    pub id: String,
}

/// Handle to a persisted tool-call record.
#[derive(Debug, Clone)]
pub struct ToolRef {
    pub id: String,
}

/// A tool call awaiting human approval, recovered by [`resume`].
#[derive(Debug, Clone)]
pub struct PendingToolCall {
    pub tool_call_id: String,
    pub name: String,
    pub arguments: Value,
    pub message_id: String,
}

/// App-supplied tool implementations.
#[async_trait::async_trait]
pub trait ToolExecutor: Send + Sync {
    /// The tools available this run (name, schema, read/write kind).
    fn specs(&self) -> Vec<ToolSpec>;

    /// Execute a tool by name, with the run's [`ToolContext`] (app deps,
    /// principal, scope, token resolver, artifact store, custom deps).
    ///
    /// # Errors
    /// Tool failures surface as `Err`; the run-loop records them as an `error`
    /// tool result and continues.
    async fn execute(&self, ctx: &ToolContext, name: &str, args: Value) -> Result<Value>;
}

/// The outcome of an authorization check for a single tool call.
///
/// Returned by [`ToolAuthorizer::authorize`], consulted by the run-loop *before*
/// every tool call — ahead of the built-in [`ToolKind::Write`] +
/// [`RunParams::auto_approve`] approval gate.
#[derive(Debug, Clone)]
pub enum ToolDecision {
    /// Proceed. The call is still subject to the normal write/auto-approve
    /// approval gate afterwards.
    Allow,
    /// Refuse without executing. `reason` is surfaced to the model as the tool
    /// result (`{"denied": true, "reason": ...}`) so it can react and continue.
    Deny { reason: String },
    /// Route into the human-approval interrupt path regardless of the tool's
    /// [`ToolKind`]. `reason` is echoed as the interrupt reason.
    RequireApproval { reason: String },
    /// Proceed without the approval gate, even for a write tool: policy has
    /// already approved this call (see
    /// [`PermissionRules::allow`](crate::agui::permissions::PermissionRules::allow)).
    AllowUnprompted,
}

/// App-supplied per-call authorization for tool calls.
///
/// The run-loop calls [`authorize`](ToolAuthorizer::authorize) for every tool
/// the model requests before it runs. This is the seam for principal/scope
/// checks: the implementor captures whatever request-scoped context it needs
/// (authenticated user, scopes, tenant) at construction — the same injection
/// pattern used by the app's [`ConversationStore`] — since the generic run-loop
/// has no notion of a user.
///
/// Pass [`AllowAll`] to opt out (reproduces the pre-authorization behavior).
#[async_trait::async_trait]
pub trait ToolAuthorizer: Send + Sync {
    /// Decide whether `call` (of the given `kind`) may run.
    ///
    /// # Errors
    /// An `Err` aborts the run (surfaced as `RUN_ERROR`); use [`ToolDecision::Deny`]
    /// for an ordinary, model-visible refusal.
    async fn authorize(&self, call: &ToolCallReq, kind: ToolKind) -> Result<ToolDecision>;

    /// Whether `tool` should be kept from the model altogether — not offered,
    /// and refused if called anyway. Defaults to hiding nothing.
    fn hides(&self, _tool: &str) -> bool {
        false
    }
}

/// A [`ToolAuthorizer`] that permits every call, preserving the behavior from
/// before authorization existed (the built-in write/approval gate still applies).
pub struct AllowAll;

#[async_trait::async_trait]
impl ToolAuthorizer for AllowAll {
    async fn authorize(&self, _call: &ToolCallReq, _kind: ToolKind) -> Result<ToolDecision> {
        Ok(ToolDecision::Allow)
    }
}

/// Forwarding impl so `Box<dyn ToolExecutor>` is a `Sized` [`ToolExecutor`] —
/// needed to store heterogeneous executors (e.g. in a composite or a subagent
/// registry) and still satisfy `run_turn`'s `Sized` generic bounds.
#[async_trait::async_trait]
impl<T: ?Sized + ToolExecutor> ToolExecutor for Box<T> {
    fn specs(&self) -> Vec<ToolSpec> {
        (**self).specs()
    }
    async fn execute(&self, ctx: &ToolContext, name: &str, args: Value) -> Result<Value> {
        (**self).execute(ctx, name, args).await
    }
}

/// Forwarding impl so `Arc<dyn ToolExecutor>` (the shared-owned form the run-loop
/// uses to spawn each tool on its own task) is itself a `ToolExecutor`.
#[async_trait::async_trait]
impl<T: ?Sized + ToolExecutor> ToolExecutor for Arc<T> {
    fn specs(&self) -> Vec<ToolSpec> {
        (**self).specs()
    }
    async fn execute(&self, ctx: &ToolContext, name: &str, args: Value) -> Result<Value> {
        (**self).execute(ctx, name, args).await
    }
}

/// Forwarding impl so `Box<dyn ToolAuthorizer>` is a `Sized` [`ToolAuthorizer`].
#[async_trait::async_trait]
impl<T: ?Sized + ToolAuthorizer> ToolAuthorizer for Box<T> {
    async fn authorize(&self, call: &ToolCallReq, kind: ToolKind) -> Result<ToolDecision> {
        (**self).authorize(call, kind).await
    }
    fn hides(&self, tool: &str) -> bool {
        (**self).hides(tool)
    }
}

/// Forwarding impl so `Arc<dyn ToolAuthorizer>` (the form an app hands the
/// run-loop after resolving a per-agent policy) is itself a [`ToolAuthorizer`].
#[async_trait::async_trait]
impl<T: ?Sized + ToolAuthorizer> ToolAuthorizer for Arc<T> {
    async fn authorize(&self, call: &ToolCallReq, kind: ToolKind) -> Result<ToolDecision> {
        (**self).authorize(call, kind).await
    }
    fn hides(&self, tool: &str) -> bool {
        (**self).hides(tool)
    }
}

/// App-supplied persistence for a single conversation. All ids returned here
/// are public-id strings echoed back in emitted events.
#[async_trait::async_trait]
pub trait ConversationStore: Send + Sync {
    /// Load the prior conversation history the provider should see.
    async fn load_history(&self) -> Result<Vec<ChatMessage>>;

    /// Persist a user message (called by the app before [`run_turn`]).
    async fn append_user_message(&self, text: &str) -> Result<MessageRef>;

    /// Create the assistant message this run will stream into.
    async fn begin_assistant_message(&self, provider: &str, model: &str) -> Result<MessageRef>;

    /// Record a tool call in the given status (e.g. `"pending"`).
    async fn record_tool_call(
        &self,
        msg: &MessageRef,
        call: &ToolCallReq,
        status: &str,
    ) -> Result<ToolRef>;

    /// Mark a recorded tool call complete with its result.
    async fn complete_tool_call(
        &self,
        tool: &ToolRef,
        status: &str,
        result: &Value,
        duration_ms: i64,
    ) -> Result<()>;

    /// Finalize the assistant message with its assembled `parts` blob, usage,
    /// and terminal status (`"complete"`, `"streaming"`, `"errored"`).
    async fn finalize_assistant_message(
        &self,
        msg: &MessageRef,
        parts: Value,
        usage: &Usage,
        status: &str,
    ) -> Result<()>;

    /// Look up a `pending` tool call by its id (the interrupt id).
    async fn find_pending_tool_call(&self, tool_call_id: &str) -> Result<Option<PendingToolCall>>;

    /// Set the conversation's status (`"idle"`, `"responding"`, `"errored"`).
    async fn set_conversation_status(&self, status: &str) -> Result<()>;
}

/// Parameters for a run.
#[derive(Clone)]
pub struct RunParams {
    pub system: String,
    pub run_id: String,
    pub thread_id: String,
    /// The agent id driving the run (surfaced to hooks via [`RunCtx`]).
    pub agent: String,
    /// When `true`, write tools execute without an approval interrupt.
    pub auto_approve: bool,
    /// Maximum provider turns (streaming rounds) before the loop stops.
    pub max_tool_turns: usize,
    /// Optional per-tool-call deadline. Each tool runs on its own task; if it
    /// exceeds this, the task is aborted and the call becomes an `error` result.
    /// `None` = no deadline (still isolated on its own task, aborted on cancel).
    pub tool_timeout: Option<Duration>,
    /// Lifecycle hooks fired around the run / each turn / each tool call.
    /// Defaults to a no-op; a trait object to avoid another run-loop generic.
    pub hooks: Arc<dyn AgentHooks>,
    /// The context handed to every tool call (app deps, principal, scope, token
    /// resolver, artifact store, custom deps). Cloned into each tool's task.
    /// Defaults to a detached context (no app) for subagent / test runs.
    pub tool_ctx: ToolContext,
    /// Inspect/rewrite model input & output, or block the run. Defaults to a
    /// no-op. Applied before each turn (system + history) and after a final
    /// answer (text).
    pub guardrail: Arc<dyn Guardrail>,
    /// Per-turn spend cap keyed on `tool_ctx.scope` + accumulated usage. Defaults
    /// to unlimited.
    pub budget: Arc<dyn BudgetLimiter>,
    /// Cooperative cancellation for an explicit "stop". The loop polls this
    /// between turns and around tool calls, and races it during streaming; on
    /// cancel it persists partial output and finalizes as `"cancelled"`.
    pub cancel: CancellationToken,
}

impl Default for RunParams {
    fn default() -> Self {
        Self {
            system: String::new(),
            run_id: String::new(),
            thread_id: String::new(),
            agent: String::new(),
            auto_approve: false,
            max_tool_turns: 8,
            tool_timeout: None,
            hooks: Arc::new(NoopHooks),
            tool_ctx: ToolContext::default(),
            guardrail: Arc::new(NoGuardrail),
            budget: Arc::new(Unlimited),
            cancel: CancellationToken::new(),
        }
    }
}

impl std::fmt::Debug for RunParams {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunParams")
            .field("system", &self.system)
            .field("run_id", &self.run_id)
            .field("thread_id", &self.thread_id)
            .field("agent", &self.agent)
            .field("auto_approve", &self.auto_approve)
            .field("max_tool_turns", &self.max_tool_turns)
            .field("tool_timeout", &self.tool_timeout)
            .field("cancelled", &self.cancel.is_cancelled())
            .finish_non_exhaustive()
    }
}

/// Outcome of the inner streaming loop.
enum LoopResult {
    /// The model produced a final answer (or the turn budget was exhausted).
    Completed,
    /// The loop paused for approval and already finalized the message + status.
    Interrupted,
    /// The run was cancelled (explicit stop); any partial text is in `parts`.
    Cancelled,
}

/// Result of streaming one provider turn.
enum StreamResult {
    /// The turn assembled normally, with the citations the model attached.
    Completed(TurnOutcome, Vec<Citation>),
    /// The turn was cancelled mid-stream; carries the text streamed so far.
    Cancelled(String),
}

/// Start a fresh agent turn. The app is expected to have persisted the user's
/// message already (so it appears in [`ConversationStore::load_history`]).
///
/// # Errors
/// Propagates provider/store/sink errors. On error, best-effort emits
/// `RUN_ERROR`, sets status `errored`, and finalizes the message as `errored`.
#[instrument(
    target = "loco_rs::agui",
    name = "agui.run_turn",
    skip_all,
    fields(run_id = %params.run_id, thread_id = %params.thread_id, model = %provider.model_id()),
)]
pub async fn run_turn<S, E, P, K, A>(
    store: &S,
    exec: Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
) -> Result<()>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    run_turn_impl(store, exec, provider, sink, params, authz, None).await
}

/// Like [`run_turn`], but delegation tool calls that match a subagent in
/// `subagents` are run as nested agents; a subagent's human-approval need
/// bubbles up as a parent interrupt (see [`crate::agui::subagent`]).
///
/// # Errors
/// As [`run_turn`].
#[instrument(
    target = "loco_rs::agui",
    name = "agui.run_turn_subagents",
    skip_all,
    fields(run_id = %params.run_id, thread_id = %params.thread_id, model = %provider.model_id()),
)]
pub async fn run_turn_with_subagents<S, E, P, K, A>(
    store: &S,
    exec: Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
    subagents: &SubagentRegistry,
) -> Result<()>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    run_turn_impl(store, exec, provider, sink, params, authz, Some(subagents)).await
}

#[allow(clippy::too_many_arguments)]
async fn run_turn_impl<S, E, P, K, A>(
    store: &S,
    exec: Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
    subagents: Option<&SubagentRegistry>,
) -> Result<()>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    // buildcollab: agent run metrics. Records on drop; `finalize_run` sets the
    // outcome, so an early `?` return counts as an error.
    let metrics = crate::metrics::agui::RunGuard::start(&params.agent);
    sink.emit(AgentEvent::RunStarted {
        thread_id: params.thread_id.clone(),
        run_id: params.run_id.clone(),
    })
    .await?;

    let msg = store
        .begin_assistant_message(&provider.provider_name(), &provider.model_id())
        .await?;
    sink.emit(AgentEvent::TextMessageStart {
        message_id: msg.id.clone(),
        role: "assistant".to_string(),
    })
    .await?;

    let mut history = store.load_history().await?;
    let specs = merged_specs(&*exec, subagents);
    let mut parts: Vec<Value> = Vec::new();
    let mut total_usage = Usage::default();

    let ctx = run_ctx(params, provider);
    if let Err(e) = params.hooks.on_run_start(&ctx).await {
        return finalize_run(
            store,
            sink,
            params,
            &ctx,
            &msg,
            &parts,
            &total_usage,
            &metrics,
            Err(e),
        )
        .await;
    }

    let result = run_loop(
        store,
        &exec,
        provider,
        sink,
        params,
        authz,
        subagents,
        &ctx,
        &msg,
        &mut history,
        &mut parts,
        &mut total_usage,
        &specs,
    )
    .await;

    finalize_run(
        store,
        sink,
        params,
        &ctx,
        &msg,
        &parts,
        &total_usage,
        &metrics,
        result,
    )
    .await
}

/// Build the hook context for a run from its params + provider.
fn run_ctx<P: Provider>(params: &RunParams, provider: &P) -> RunCtx {
    RunCtx {
        run_id: params.run_id.clone(),
        thread_id: params.thread_id.clone(),
        agent: params.agent.clone(),
        model: provider.model_id().to_string(),
    }
}

/// The tool specs the provider should see: the executor's tools plus one entry
/// per subagent (so the model can call them). Subagent specs come from the
/// registry; a name collision keeps the executor's spec (first-wins).
fn merged_specs<E: ToolExecutor>(exec: &E, subagents: Option<&SubagentRegistry>) -> Vec<ToolSpec> {
    let mut specs = exec.specs();
    if let Some(reg) = subagents {
        let have: std::collections::BTreeSet<String> =
            specs.iter().map(|s| s.name.clone()).collect();
        for s in reg.specs() {
            if !have.contains(&s.name) {
                specs.push(s);
            }
        }
    }
    specs
}

/// Resume a previously interrupted run by answering its approval gate.
///
/// # Errors
/// Errors if no `pending` tool call matches `item.interrupt_id`, or on
/// provider/store/sink failure (same error handling as [`run_turn`]).
#[instrument(
    target = "loco_rs::agui",
    name = "agui.resume",
    skip_all,
    fields(run_id = %params.run_id, thread_id = %params.thread_id, interrupt_id = %item.interrupt_id),
)]
pub async fn resume<S, E, P, K, A>(
    store: &S,
    exec: Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
    item: &ResumeItem,
) -> Result<()>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    resume_impl(store, exec, provider, sink, params, authz, None, item).await
}

/// Like [`resume`], but if the pending call is a subagent delegation the
/// approval is routed back into the suspended subagent (approval bubble-up).
///
/// # Errors
/// As [`resume`].
#[instrument(
    target = "loco_rs::agui",
    name = "agui.resume_subagents",
    skip_all,
    fields(run_id = %params.run_id, thread_id = %params.thread_id, interrupt_id = %item.interrupt_id),
)]
#[allow(clippy::too_many_arguments)]
pub async fn resume_with_subagents<S, E, P, K, A>(
    store: &S,
    exec: Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
    subagents: &SubagentRegistry,
    item: &ResumeItem,
) -> Result<()>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    resume_impl(
        store,
        exec,
        provider,
        sink,
        params,
        authz,
        Some(subagents),
        item,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn resume_impl<S, E, P, K, A>(
    store: &S,
    exec: Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
    subagents: Option<&SubagentRegistry>,
    item: &ResumeItem,
) -> Result<()>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    let pending = store
        .find_pending_tool_call(&item.interrupt_id)
        .await?
        .ok_or_else(|| Error::string("no pending tool call found for interrupt id"))?;
    // buildcollab: agent run metrics (see `run_turn_impl`)
    let metrics = crate::metrics::agui::RunGuard::start(&params.agent);

    let msg = MessageRef {
        id: pending.message_id.clone(),
    };

    sink.emit(AgentEvent::RunStarted {
        thread_id: params.thread_id.clone(),
        run_id: params.run_id.clone(),
    })
    .await?;
    sink.emit(AgentEvent::TextMessageStart {
        message_id: msg.id.clone(),
        role: "assistant".to_string(),
    })
    .await?;

    let mut history = store.load_history().await?;
    let specs = merged_specs(&*exec, subagents);
    let mut parts: Vec<Value> = Vec::new();
    let mut total_usage = Usage::default();
    let ctx = run_ctx(params, provider);

    let call = ToolCallReq {
        id: pending.tool_call_id.clone(),
        name: pending.name.clone(),
        arguments: pending.arguments.clone(),
    };
    let tref = ToolRef {
        id: pending.tool_call_id.clone(),
    };

    // Subagent-delegation resume: route the approval back into the suspended
    // child, then continue (or bubble again).
    if let Some(agent) = pending
        .arguments
        .get(SUBAGENT_STATE_KEY)
        .and(subagents)
        .and_then(|r| r.get(&pending.name).cloned())
    {
        let reg = subagents.expect("registry present when subagent resolved");
        let state = pending.arguments[SUBAGENT_STATE_KEY].clone();
        let display_call = ToolCallReq {
            id: pending.tool_call_id.clone(),
            name: pending.name.clone(),
            arguments: json!({ "input": pending.arguments.get("input").cloned().unwrap_or(Value::Null) }),
        };
        let subctx = SubagentCtx {
            depth: 1,
            max_depth: reg.max_depth(),
        };
        let child_sink = reg.child_sink();
        let result: Result<LoopResult> = async {
            match catch_panic(
                &pending.name,
                agent.resume_step(state, item.payload.approved, &subctx, child_sink.as_ref()),
            )
            .await
            {
                Ok(SubagentStep::Interrupted { interrupt, state }) => {
                    bubble_subagent_interrupt(
                        store,
                        sink,
                        params,
                        &msg,
                        &display_call,
                        interrupt,
                        state,
                        &mut parts,
                        &total_usage,
                    )
                    .await?;
                    Ok(LoopResult::Interrupted)
                }
                other => {
                    let (status, res) = match other {
                        Ok(SubagentStep::Done(out)) => ("success", json!({ "output": out.text })),
                        Err(e) => ("error", json!({ "error": e.to_string() })),
                        Ok(SubagentStep::Interrupted { .. }) => unreachable!(),
                    };
                    store.complete_tool_call(&tref, status, &res, 0).await?;
                    sink.emit(AgentEvent::ToolCallResult {
                        message_id: msg.id.clone(),
                        tool_call_id: display_call.id.clone(),
                        content: redact_for_client(&res),
                    })
                    .await?;
                    parts.push(part_tool_use(
                        &display_call.id,
                        &display_call.name,
                        &display_call.arguments,
                    ));
                    parts.push(part_tool_result(&display_call.id, status, &res));
                    history.push(ChatMessage {
                        role: "assistant".to_string(),
                        content: String::new(),
                        tool_calls: vec![display_call.clone()],
                        tool_call_id: None,
                        is_error: false,
                        raw_content: None,
                        content_parts: Vec::new(),
                    });
                    history.push(ChatMessage::tool_result_value(
                        &display_call.id,
                        &res,
                        status,
                    ));
                    run_loop(
                        store,
                        &exec,
                        provider,
                        sink,
                        params,
                        authz,
                        subagents,
                        &ctx,
                        &msg,
                        &mut history,
                        &mut parts,
                        &mut total_usage,
                        &specs,
                    )
                    .await
                }
            }
        }
        .await;
        return finalize_run(
            store,
            sink,
            params,
            &ctx,
            &msg,
            &parts,
            &total_usage,
            &metrics,
            result,
        )
        .await;
    }

    let result: Result<LoopResult> = async {
        if item.payload.approved {
            // Defense in depth: re-authorize the approved call. The principal or
            // scope may have changed between the interrupt and the approval, so a
            // human "yes" does not override a `Deny`.
            let kind = specs
                .iter()
                .find(|s| s.name == call.name)
                .map_or(ToolKind::Write, |s| s.kind);
            let (status, result) = if call.name == ASK_USER_TOOL {
                // An `ask_user` interrupt is answered by resume input, not by
                // re-executing the tool: the user's reply becomes its result.
                let answer = item.payload.input.clone().unwrap_or(Value::Null);
                let r = json!({ "answer": answer });
                store.complete_tool_call(&tref, "success", &r, 0).await?;
                ("success", r)
            } else {
                match authz.authorize(&call, kind).await? {
                    ToolDecision::Deny { reason } => {
                        let denied = json!({ "denied": true, "reason": reason });
                        store
                            .complete_tool_call(&tref, "denied", &denied, 0)
                            .await?;
                        ("denied", denied)
                    }
                    // An approved call is already past its approval gate, so treat a
                    // repeated `RequireApproval` as an allow rather than looping.
                    ToolDecision::Allow
                    | ToolDecision::AllowUnprompted
                    | ToolDecision::RequireApproval { .. } => {
                        params.hooks.before_tool(&ctx, &call).await?;
                        let (s, r) = execute_and_record(
                            &exec,
                            store,
                            &tref,
                            &call,
                            &params.tool_ctx,
                            params.tool_timeout,
                            tool_label(&specs, &call.name),
                        )
                        .await?;
                        params.hooks.after_tool(&ctx, &call, &r).await?;
                        (s, r)
                    }
                }
            };
            parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
            sink.emit(AgentEvent::ToolCallResult {
                message_id: msg.id.clone(),
                tool_call_id: call.id.clone(),
                content: redact_for_client(&result),
            })
            .await?;
            parts.push(part_tool_result(&call.id, status, &result));

            // Represent the approved call + its result in history so the model
            // can continue.
            history.push(ChatMessage {
                role: "assistant".to_string(),
                content: String::new(),
                tool_calls: vec![call.clone()],
                tool_call_id: None,
                is_error: false,
                raw_content: None,
                content_parts: Vec::new(),
            });
            history.push(ChatMessage::tool_result_value(&call.id, &result, status));

            run_loop(
                store,
                &exec,
                provider,
                sink,
                params,
                authz,
                subagents,
                &ctx,
                &msg,
                &mut history,
                &mut parts,
                &mut total_usage,
                &specs,
            )
            .await
        } else {
            let denied = json!({ "denied": true });
            store
                .complete_tool_call(&tref, "denied", &denied, 0)
                .await?;
            parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
            parts.push(part_tool_result(&call.id, "denied", &denied));
            sink.emit(AgentEvent::ToolCallResult {
                message_id: msg.id.clone(),
                tool_call_id: call.id.clone(),
                content: denied,
            })
            .await?;
            Ok(LoopResult::Completed)
        }
    }
    .await;

    finalize_run(
        store,
        sink,
        params,
        &ctx,
        &msg,
        &parts,
        &total_usage,
        &metrics,
        result,
    )
    .await
}

/// Shared completion / error handling for both [`run_turn`] and [`resume`].
#[allow(clippy::too_many_arguments)]
async fn finalize_run<S, K>(
    store: &S,
    sink: &K,
    params: &RunParams,
    ctx: &RunCtx,
    msg: &MessageRef,
    parts: &[Value],
    total_usage: &Usage,
    metrics: &crate::metrics::agui::RunGuard,
    result: Result<LoopResult>,
) -> Result<()>
where
    S: ConversationStore,
    K: EventSink,
{
    use crate::metrics::agui::RunResult;
    match &result {
        Ok(LoopResult::Interrupted) => metrics.finish(RunResult::Interrupted),
        Ok(LoopResult::Completed) => metrics.finish(RunResult::Success),
        Ok(LoopResult::Cancelled) => metrics.finish(RunResult::Cancelled),
        Err(_) => metrics.finish(RunResult::Error),
    }
    match result {
        // The interrupt path already finalized the message + status.
        Ok(LoopResult::Interrupted) => Ok(()),
        Ok(LoopResult::Completed) => {
            sink.emit(AgentEvent::TextMessageEnd {
                message_id: msg.id.clone(),
            })
            .await?;
            store
                .finalize_assistant_message(
                    msg,
                    Value::Array(parts.to_vec()),
                    total_usage,
                    "complete",
                )
                .await?;
            store.set_conversation_status("idle").await?;
            sink.emit(AgentEvent::RunFinished {
                thread_id: params.thread_id.clone(),
                run_id: params.run_id.clone(),
                outcome: RunOutcome::Success,
                interrupt: None,
            })
            .await?;
            let _ = params.hooks.on_run_end(ctx).await;
            Ok(())
        }
        // Explicit cancel ("stop"): persist whatever was produced and mark the
        // message/conversation cancelled — distinct from an error.
        Ok(LoopResult::Cancelled) => {
            info!(target: "loco_rs::agui", run_id = %params.run_id, "agent run cancelled");
            let _ = sink
                .emit(AgentEvent::TextMessageEnd {
                    message_id: msg.id.clone(),
                })
                .await;
            store
                .finalize_assistant_message(
                    msg,
                    Value::Array(parts.to_vec()),
                    total_usage,
                    "cancelled",
                )
                .await?;
            store.set_conversation_status("idle").await?;
            sink.emit(AgentEvent::RunFinished {
                thread_id: params.thread_id.clone(),
                run_id: params.run_id.clone(),
                outcome: RunOutcome::Cancelled,
                interrupt: None,
            })
            .await?;
            let _ = params.hooks.on_run_end(ctx).await;
            Ok(())
        }
        Err(e) => {
            error!(target: "loco_rs::agui", error = %e, run_id = %params.run_id, "agent run failed");
            params.hooks.on_error(ctx, &e).await;
            // Best-effort teardown; ignore secondary errors.
            let _ = sink
                .emit(AgentEvent::RunError {
                    message: e.to_string(),
                    code: None,
                })
                .await;
            let _ = store.set_conversation_status("errored").await;
            let _ = store
                .finalize_assistant_message(
                    msg,
                    Value::Array(parts.to_vec()),
                    total_usage,
                    "errored",
                )
                .await;
            Err(e)
        }
    }
}

/// The core streaming loop: stream a turn, handle tools, repeat up to
/// `max_tool_turns`. Does not emit `TEXT_MESSAGE_END` or finalize — the caller
/// ([`finalize_run`]) does, so `run_turn` and `resume` share that logic.
#[allow(clippy::too_many_arguments)]
async fn run_loop<S, E, P, K, A>(
    store: &S,
    exec: &Arc<E>,
    provider: &P,
    sink: &K,
    params: &RunParams,
    authz: &A,
    subagents: Option<&SubagentRegistry>,
    ctx: &RunCtx,
    msg: &MessageRef,
    history: &mut Vec<ChatMessage>,
    parts: &mut Vec<Value>,
    total_usage: &mut Usage,
    specs: &[ToolSpec],
) -> Result<LoopResult>
where
    S: ConversationStore,
    E: ToolExecutor + 'static,
    P: Provider,
    K: EventSink,
    A: ToolAuthorizer,
{
    // The guardrail may rewrite the system prompt, so work on a local copy.
    let mut system = params.system.clone();
    for _turn in 0..params.max_tool_turns.max(1) {
        // Cancellation is cooperative: bail out at each turn boundary.
        if params.cancel.is_cancelled() {
            return Ok(LoopResult::Cancelled);
        }

        // Budget check + input guardrail before spending a provider turn. Both
        // may abort the run with an `Err` (surfaced as `RUN_ERROR`).
        params
            .budget
            .check(params.tool_ctx.scope.as_ref(), total_usage)
            .await?;
        params.guardrail.on_input(&mut system, history).await?;

        params.hooks.before_message(ctx).await?;
        let (outcome, citations) = match stream_one_turn(
            provider,
            sink,
            &system,
            &msg.id,
            history,
            specs,
            &params.cancel,
        )
        .await?
        {
            // Cancelled mid-stream: keep whatever text was produced.
            StreamResult::Cancelled(text) => {
                if !text.is_empty() {
                    parts.push(part_text(&text));
                }
                return Ok(LoopResult::Cancelled);
            }
            StreamResult::Completed(outcome, citations) => (outcome, citations),
        };
        params.hooks.after_message(ctx, &outcome).await?;

        match outcome {
            TurnOutcome::Final { mut text, usage } => {
                total_usage.add(&usage);
                // Output guardrail: moderate/redact the final answer before it is
                // persisted (streamed deltas already went out live).
                params.guardrail.on_output(&mut text).await?;
                if !text.is_empty() {
                    parts.push(part_text_cited(&text, &citations));
                }
                return Ok(LoopResult::Completed);
            }
            TurnOutcome::Tools {
                calls,
                usage,
                partial_text,
                raw_content,
            } => {
                total_usage.add(&usage);
                if !partial_text.is_empty() {
                    parts.push(part_text_cited(&partial_text, &citations));
                }
                // Represent the assistant's tool-call turn in history for the
                // next provider round.
                history.push(ChatMessage {
                    role: "assistant".to_string(),
                    content: partial_text.clone(),
                    tool_calls: calls.clone(),
                    tool_call_id: None,
                    is_error: false,
                    // The provider's own blocks (e.g. thinking) go back unchanged.
                    raw_content,
                    content_parts: Vec::new(),
                });

                for call in &calls {
                    if params.cancel.is_cancelled() {
                        return Ok(LoopResult::Cancelled);
                    }
                    let kind = specs
                        .iter()
                        .find(|s| s.name == call.name)
                        .map_or(ToolKind::Read, |s| s.kind);

                    // Authorization gate — consulted before the built-in
                    // write/auto-approve gate. Decides deny / require-approval /
                    // allow for this specific call and principal.
                    let interrupt_reason = match authz.authorize(call, kind).await? {
                        ToolDecision::Deny { reason } => {
                            // Hard refusal: never execute. Record + surface a
                            // `denied` result the model can see, then move on.
                            debug!(
                                target: "loco_rs::agui",
                                tool = %call.name, %reason, "authz denied tool call"
                            );
                            let denied = json!({ "denied": true, "reason": reason });
                            let tref = store.record_tool_call(msg, call, "denied").await?;
                            store
                                .complete_tool_call(&tref, "denied", &denied, 0)
                                .await?;
                            sink.emit(AgentEvent::ToolCallResult {
                                message_id: msg.id.clone(),
                                tool_call_id: call.id.clone(),
                                content: denied.clone(),
                            })
                            .await?;
                            parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
                            parts.push(part_tool_result(&call.id, "denied", &denied));
                            history.push(ChatMessage::tool_result_with_status(
                                &call.id,
                                &denied.to_string(),
                                "denied",
                            ));
                            continue;
                        }
                        // Force the human-approval path regardless of ToolKind.
                        ToolDecision::RequireApproval { reason } => Some(reason),
                        // Policy approved it: no gate, even for a write.
                        ToolDecision::AllowUnprompted => None,
                        // Allowed: fall back to the built-in write/approval gate.
                        ToolDecision::Allow => {
                            if kind == ToolKind::Write && !params.auto_approve {
                                Some("human_approval".to_string())
                            } else {
                                None
                            }
                        }
                    };

                    if let Some(reason) = interrupt_reason {
                        // Human-approval gate: record pending, interrupt, and
                        // finalize the message as still-streaming.
                        info!(
                            target: "loco_rs::agui",
                            tool = %call.name, %reason, "raising approval interrupt"
                        );
                        store.record_tool_call(msg, call, "pending").await?;
                        parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
                        sink.emit(AgentEvent::RunFinished {
                            thread_id: params.thread_id.clone(),
                            run_id: params.run_id.clone(),
                            outcome: RunOutcome::Interrupt,
                            interrupt: Some(Interrupt {
                                id: call.id.clone(),
                                reason,
                                payload: json!({
                                    "toolCallId": call.id,
                                    "name": call.name,
                                    "arguments": call.arguments,
                                }),
                            }),
                        })
                        .await?;
                        store
                            .finalize_assistant_message(
                                msg,
                                Value::Array(parts.clone()),
                                total_usage,
                                "streaming",
                            )
                            .await?;
                        store.set_conversation_status("responding").await?;
                        return Ok(LoopResult::Interrupted);
                    }

                    // Subagent delegation: run the matching child as a nested
                    // agent. A child's human-approval need bubbles up as a parent
                    // interrupt whose pending call carries the child's suspended
                    // state for `resume` to route back into (see `subagent`).
                    if let Some(agent) = subagents.and_then(|r| r.get(&call.name).cloned()) {
                        let reg = subagents.expect("registry present when agent resolved");
                        emit_tool_call_frames(sink, &msg.id, call).await?;
                        let input = call
                            .arguments
                            .get("input")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let ctx = SubagentCtx {
                            depth: 1,
                            max_depth: reg.max_depth(),
                        };
                        let child_sink = reg.child_sink();
                        match catch_panic(&call.name, agent.start(input, &ctx, child_sink.as_ref()))
                            .await
                        {
                            Ok(SubagentStep::Done(out)) => {
                                let result = json!({ "output": out.text });
                                record_delegation_result(
                                    store, sink, &msg.id, call, "success", &result, parts, history,
                                )
                                .await?;
                            }
                            Ok(SubagentStep::Interrupted { interrupt, state }) => {
                                bubble_subagent_interrupt(
                                    store,
                                    sink,
                                    params,
                                    msg,
                                    call,
                                    interrupt,
                                    state,
                                    parts,
                                    total_usage,
                                )
                                .await?;
                                return Ok(LoopResult::Interrupted);
                            }
                            Err(e) => {
                                let result = json!({ "error": e.to_string() });
                                record_delegation_result(
                                    store, sink, &msg.id, call, "error", &result, parts, history,
                                )
                                .await?;
                            }
                        }
                        continue;
                    }

                    // Read tool, or write tool with auto-approve: execute now.
                    // `before_tool` fires only after authorization allowed it.
                    params.hooks.before_tool(ctx, call).await?;
                    let tref = store.record_tool_call(msg, call, "pending").await?;
                    sink.emit(AgentEvent::ToolCallStart {
                        tool_call_id: call.id.clone(),
                        tool_call_name: call.name.clone(),
                        parent_message_id: msg.id.clone(),
                    })
                    .await?;
                    sink.emit(AgentEvent::ToolCallArgs {
                        tool_call_id: call.id.clone(),
                        delta: call.arguments.to_string(),
                    })
                    .await?;
                    sink.emit(AgentEvent::ToolCallEnd {
                        tool_call_id: call.id.clone(),
                    })
                    .await?;

                    let (status, result) = execute_and_record(
                        exec,
                        store,
                        &tref,
                        call,
                        &params.tool_ctx,
                        params.tool_timeout,
                        tool_label(specs, &call.name),
                    )
                    .await?;
                    params.hooks.after_tool(ctx, call, &result).await?;
                    sink.emit(AgentEvent::ToolCallResult {
                        message_id: msg.id.clone(),
                        tool_call_id: call.id.clone(),
                        content: redact_for_client(&result),
                    })
                    .await?;
                    parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
                    parts.push(part_tool_result(&call.id, status, &result));
                    history.push(ChatMessage::tool_result_value(&call.id, &result, status));
                }
                // Loop again to let the model react to the tool results.
            }
        }
    }
    Ok(LoopResult::Completed)
}

/// Metrics label for a tool call: its name when it is one of the run's tools,
/// `unknown` for a name the model invented (which would otherwise be an
/// unbounded label).
fn tool_label<'a>(specs: &[ToolSpec], name: &'a str) -> &'a str {
    if specs.iter().any(|s| s.name == name) {
        name
    } else {
        "unknown"
    }
}

/// Turn a caught panic payload into a readable message.
fn panic_to_string(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&'static str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// Run a tool (or subagent) future with panic isolation: a panic during polling
/// is caught and returned as `Err` instead of unwinding — and killing — the
/// run-loop. `subject` names the tool for the log line.
///
/// This runs the future on the same task (no `spawn`, so no `Send + 'static`
/// bound), catching only unwinding panics (not `panic = "abort"`).
async fn catch_panic<T>(
    subject: &str,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    match AssertUnwindSafe(fut).catch_unwind().await {
        Ok(res) => res,
        Err(panic) => {
            let msg = panic_to_string(panic.as_ref());
            error!(target: "loco_rs::agui", tool = %subject, panic = %msg, "tool call panicked");
            Err(Error::Message(format!("tool panicked: {msg}")))
        }
    }
}

/// A [`JoinHandle`](tokio::task::JoinHandle) that aborts its task when dropped,
/// so a tool spawned for a run is cancelled if the run-loop unwinds (client
/// disconnect) or the call times out — never left orphaned. Awaiting it yields
/// the task's [`JoinResult`](tokio::task::JoinError).
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<T> std::future::Future for AbortOnDrop<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx)
    }
}

/// Execute a tool **on its own task**, time it, and record completion. Returns
/// the `(status, result)` pair used for events and message parts.
///
/// Isolation: the tool runs via [`tokio::spawn`], so a panic surfaces as a
/// [`JoinError`](tokio::task::JoinError) → `error` result (the loop keeps going),
/// an optional `timeout` aborts a slow tool → `error` result, and dropping the
/// in-flight guard on run-loop cancellation aborts the tool task.
async fn execute_and_record<E, S>(
    exec: &Arc<E>,
    store: &S,
    tref: &ToolRef,
    call: &ToolCallReq,
    tool_ctx: &ToolContext,
    timeout: Option<Duration>,
    // buildcollab: metrics label (the tool name if it is a known tool)
    tool_label: &str,
) -> Result<(&'static str, Value)>
where
    E: ToolExecutor + 'static,
    S: ConversationStore,
{
    let start = Instant::now();
    let handle = tokio::spawn({
        let exec = Arc::clone(exec);
        let name = call.name.clone();
        let args = call.arguments.clone();
        // The tool runs on its own task, so the context must be owned there;
        // `ToolContext` is `Clone` (all-owned/`Arc` fields) for exactly this.
        let ctx = tool_ctx.clone();
        async move { exec.execute(&ctx, &name, args).await }
    });
    let guard = AbortOnDrop(handle);

    let joined = match timeout {
        Some(dur) => tokio::time::timeout(dur, guard).await,
        None => Ok(guard.await),
    };
    let ms = i64::try_from(start.elapsed().as_millis()).unwrap_or(i64::MAX);

    let (status, result) = match joined {
        // Timed out — the guard was dropped, aborting the tool task.
        Err(_elapsed) => {
            warn!(target: "loco_rs::agui", tool = %call.name, duration_ms = ms, "tool call timed out");
            (
                "error",
                json!({ "error": format!("tool timed out after {ms}ms") }),
            )
        }
        // Panicked (or aborted) inside the task.
        Ok(Err(join_err)) => {
            if join_err.is_panic() {
                let msg = panic_to_string(join_err.into_panic().as_ref());
                error!(target: "loco_rs::agui", tool = %call.name, panic = %msg, "tool call panicked");
                ("error", json!({ "error": format!("tool panicked: {msg}") }))
            } else {
                warn!(target: "loco_rs::agui", tool = %call.name, "tool call cancelled");
                ("error", json!({ "error": "tool cancelled" }))
            }
        }
        Ok(Ok(Ok(v))) => ("success", v),
        Ok(Ok(Err(e))) => ("error", json!({ "error": e.to_string() })),
    };

    crate::metrics::agui::record_tool(tool_label, start.elapsed(), status == "success");
    debug!(
        target: "loco_rs::agui",
        tool = %call.name, status, duration_ms = ms, "tool call complete"
    );
    store.complete_tool_call(tref, status, &result, ms).await?;
    Ok((status, result))
}

/// Emit the `TOOL_CALL_START/ARGS/END` frames for a tool (or subagent) call.
async fn emit_tool_call_frames<K: EventSink>(
    sink: &K,
    msg_id: &str,
    call: &ToolCallReq,
) -> Result<()> {
    sink.emit(AgentEvent::ToolCallStart {
        tool_call_id: call.id.clone(),
        tool_call_name: call.name.clone(),
        parent_message_id: msg_id.to_string(),
    })
    .await?;
    sink.emit(AgentEvent::ToolCallArgs {
        tool_call_id: call.id.clone(),
        delta: call.arguments.to_string(),
    })
    .await?;
    sink.emit(AgentEvent::ToolCallEnd {
        tool_call_id: call.id.clone(),
    })
    .await
}

/// Record + surface a completed subagent delegation's result (success or error)
/// and thread it into `parts`/`history` so the parent model reacts to it.
#[allow(clippy::too_many_arguments)]
async fn record_delegation_result<S, K>(
    store: &S,
    sink: &K,
    msg_id: &str,
    call: &ToolCallReq,
    status: &'static str,
    result: &Value,
    parts: &mut Vec<Value>,
    history: &mut Vec<ChatMessage>,
) -> Result<()>
where
    S: ConversationStore,
    K: EventSink,
{
    let tref = store
        .record_tool_call(
            &MessageRef {
                id: msg_id.to_string(),
            },
            call,
            "pending",
        )
        .await?;
    store.complete_tool_call(&tref, status, result, 0).await?;
    sink.emit(AgentEvent::ToolCallResult {
        message_id: msg_id.to_string(),
        tool_call_id: call.id.clone(),
        content: redact_for_client(result),
    })
    .await?;
    parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
    parts.push(part_tool_result(&call.id, status, result));
    history.push(ChatMessage::tool_result_value(&call.id, result, status));
    Ok(())
}

/// Bubble a subagent's approval interrupt up to the parent: persist a `pending`
/// delegation call carrying the child's suspended `state`, emit the parent
/// `RUN_FINISHED(Interrupt)` (keyed by the parent delegation id), and finalize
/// the message as still-streaming.
#[allow(clippy::too_many_arguments)]
async fn bubble_subagent_interrupt<S, K>(
    store: &S,
    sink: &K,
    params: &RunParams,
    msg: &MessageRef,
    call: &ToolCallReq,
    interrupt: Interrupt,
    state: Value,
    parts: &mut Vec<Value>,
    total_usage: &Usage,
) -> Result<()>
where
    S: ConversationStore,
    K: EventSink,
{
    // The pending call is keyed by the parent delegation id and carries the
    // child's suspended state so `resume` can re-enter the subagent.
    let pending_call = ToolCallReq {
        id: call.id.clone(),
        name: call.name.clone(),
        arguments: json!({
            "input": call.arguments.get("input").cloned().unwrap_or(Value::Null),
            SUBAGENT_STATE_KEY: state,
        }),
    };
    store
        .record_tool_call(msg, &pending_call, "pending")
        .await?;
    parts.push(part_tool_use(&call.id, &call.name, &call.arguments));
    sink.emit(AgentEvent::RunFinished {
        thread_id: params.thread_id.clone(),
        run_id: params.run_id.clone(),
        outcome: RunOutcome::Interrupt,
        interrupt: Some(Interrupt {
            id: call.id.clone(), // parent delegation id — the resume key
            reason: interrupt.reason,
            payload: interrupt.payload,
        }),
    })
    .await?;
    store
        .finalize_assistant_message(msg, Value::Array(parts.clone()), total_usage, "streaming")
        .await?;
    store.set_conversation_status("responding").await?;
    info!(target: "loco_rs::agui", subagent = %call.name, "subagent approval interrupt bubbled up");
    Ok(())
}

/// Stream a single provider turn, forwarding text deltas to the sink as
/// `TEXT_MESSAGE_CONTENT`, and return the assembled outcome.
///
/// Tool-call UI events are intentionally *not* forwarded from the raw delta
/// stream — they are emitted once from the caller after assembly, so the
/// human-approval gate can decide whether a tool call is streamed to the client
/// or converted into an interrupt.
async fn stream_one_turn<P, K>(
    provider: &P,
    sink: &K,
    system: &str,
    msg_id: &str,
    history: &[ChatMessage],
    specs: &[ToolSpec],
    cancel: &CancellationToken,
) -> Result<StreamResult>
where
    P: Provider,
    K: EventSink,
{
    use crate::agui::provider::AgentDelta;

    let (dtx, mut drx) = tokio::sync::mpsc::channel::<AgentDelta>(64);
    // Accumulate streamed text out-of-band so a mid-stream cancel can still
    // persist the partial assistant message (the assembled `TurnOutcome` is lost
    // when the provider future is dropped on cancel).
    let streamed = Arc::new(std::sync::Mutex::new(String::new()));
    // The citations the model attached, in order (Anthropic only).
    let cited = Arc::new(std::sync::Mutex::new(Vec::<Citation>::new()));

    let provider_fut = async move {
        let r = provider.stream_turn(system, history, specs, &dtx).await;
        // Drop the sender so the forwarder's recv loop terminates.
        drop(dtx);
        r
    };

    let streamed_fwd = Arc::clone(&streamed);
    let cited_fwd = Arc::clone(&cited);
    let forward_fut = async move {
        while let Some(delta) = drx.recv().await {
            match delta {
                AgentDelta::TextDelta(text) => {
                    {
                        streamed_fwd
                            .lock()
                            .expect("streamed text mutex")
                            .push_str(&text);
                    }
                    sink.emit(AgentEvent::TextMessageContent {
                        message_id: msg_id.to_string(),
                        delta: text,
                    })
                    .await?;
                }
                // The model's reasoning streams as a distinct THINKING event so
                // the UI can show the plan/work without it entering the answer.
                AgentDelta::ReasoningDelta(text) => {
                    sink.emit(AgentEvent::ThinkingContent {
                        message_id: msg_id.to_string(),
                        delta: text,
                    })
                    .await?;
                }
                // A citation reaches the client as a `citations` CUSTOM event
                // (one citation per event) and is kept for the persisted part.
                AgentDelta::Citation(citation) => {
                    sink.emit(AgentEvent::Custom {
                        name: CITATIONS_EVENT.to_string(),
                        value: json!({
                            "messageId": msg_id,
                            "citations": [citation],
                        }),
                    })
                    .await?;
                    cited_fwd.lock().expect("citations mutex").push(citation);
                }
                _ => {}
            }
        }
        Ok::<(), Error>(())
    };

    let combined = async move {
        let (out_res, fwd_res) = tokio::join!(provider_fut, forward_fut);
        // Surface a sink error as the abort signal first.
        fwd_res?;
        out_res
    };

    // buildcollab: LLM request metrics
    let model = provider.model_id();
    let started = Instant::now();

    // Race the turn against an explicit stop. `biased` prefers normal
    // completion when both are ready.
    let result: Result<StreamResult> = tokio::select! {
        biased;
        res = combined => res.map(|outcome| {
            let citations = std::mem::take(&mut *cited.lock().expect("citations mutex"));
            StreamResult::Completed(outcome, citations)
        }),
        () = cancel.cancelled() => {
            let text = streamed.lock().expect("streamed text mutex").clone();
            Ok(StreamResult::Cancelled(text))
        }
    };
    match &result {
        Ok(StreamResult::Completed(
            TurnOutcome::Final { usage, .. } | TurnOutcome::Tools { usage, .. },
            _,
        )) => crate::metrics::agui::record_llm(&model, started.elapsed(), "ok", Some(usage)),
        Ok(StreamResult::Cancelled(_)) => {
            crate::metrics::agui::record_llm(&model, started.elapsed(), "cancelled", None);
        }
        Err(_) => crate::metrics::agui::record_llm(&model, started.elapsed(), "error", None),
    }
    result
}

#[cfg(all(test, feature = "agui"))]
mod tests {
    use super::*;
    use crate::agui::protocol::{ResumeItem, ResumePayload};
    use crate::agui::provider::{AgentDelta, StubProvider};
    use crate::agui::subagent::LocalSubagent;
    use std::sync::{Arc, Mutex};

    // ----- fakes -------------------------------------------------------------

    #[derive(Default)]
    struct SinkState {
        events: Vec<AgentEvent>,
    }

    #[derive(Clone, Default)]
    struct VecSink(Arc<Mutex<SinkState>>);

    impl VecSink {
        fn names(&self) -> Vec<String> {
            self.0
                .lock()
                .unwrap()
                .events
                .iter()
                .map(|e| e.event_name().to_string())
                .collect()
        }
        fn events(&self) -> Vec<AgentEvent> {
            self.0.lock().unwrap().events.clone()
        }
    }

    #[async_trait::async_trait]
    impl EventSink for VecSink {
        async fn emit(&self, ev: AgentEvent) -> Result<()> {
            self.0.lock().unwrap().events.push(ev);
            Ok(())
        }
    }

    struct ToolRecord {
        tool_call_id: String,
        name: String,
        arguments: Value,
        message_id: String,
        status: String,
    }

    #[derive(Default)]
    struct StoreState {
        history: Vec<ChatMessage>,
        msg_counter: usize,
        tools: Vec<ToolRecord>,
        status: String,
        finalized: Vec<(String, String)>, // (message_id, status)
        parts: Value,                     // the last finalized `parts`
    }

    #[derive(Clone, Default)]
    struct FakeStore(Arc<Mutex<StoreState>>);

    impl FakeStore {
        fn with_user(msg: &str) -> Self {
            let s = Self::default();
            s.0.lock()
                .unwrap()
                .history
                .push(ChatMessage::text("user", msg));
            s
        }
        fn status(&self) -> String {
            self.0.lock().unwrap().status.clone()
        }
        fn tool_status(&self, id: &str) -> Option<String> {
            self.0
                .lock()
                .unwrap()
                .tools
                .iter()
                .find(|t| t.tool_call_id == id)
                .map(|t| t.status.clone())
        }
    }

    #[async_trait::async_trait]
    impl ConversationStore for FakeStore {
        async fn load_history(&self) -> Result<Vec<ChatMessage>> {
            Ok(self.0.lock().unwrap().history.clone())
        }
        async fn append_user_message(&self, text: &str) -> Result<MessageRef> {
            let mut s = self.0.lock().unwrap();
            s.history.push(ChatMessage::text("user", text));
            s.msg_counter += 1;
            Ok(MessageRef {
                id: format!("umsg_{}", s.msg_counter),
            })
        }
        async fn begin_assistant_message(&self, _p: &str, _m: &str) -> Result<MessageRef> {
            let mut s = self.0.lock().unwrap();
            s.msg_counter += 1;
            Ok(MessageRef {
                id: format!("msg_{}", s.msg_counter),
            })
        }
        async fn record_tool_call(
            &self,
            msg: &MessageRef,
            call: &ToolCallReq,
            status: &str,
        ) -> Result<ToolRef> {
            let mut s = self.0.lock().unwrap();
            s.tools.push(ToolRecord {
                tool_call_id: call.id.clone(),
                name: call.name.clone(),
                arguments: call.arguments.clone(),
                message_id: msg.id.clone(),
                status: status.to_string(),
            });
            Ok(ToolRef {
                id: call.id.clone(),
            })
        }
        async fn complete_tool_call(
            &self,
            tool: &ToolRef,
            status: &str,
            _result: &Value,
            _ms: i64,
        ) -> Result<()> {
            let mut s = self.0.lock().unwrap();
            if let Some(t) = s.tools.iter_mut().find(|t| t.tool_call_id == tool.id) {
                t.status = status.to_string();
            }
            Ok(())
        }
        async fn finalize_assistant_message(
            &self,
            msg: &MessageRef,
            parts: Value,
            _usage: &Usage,
            status: &str,
        ) -> Result<()> {
            let mut s = self.0.lock().unwrap();
            s.finalized.push((msg.id.clone(), status.to_string()));
            s.parts = parts;
            Ok(())
        }
        async fn find_pending_tool_call(
            &self,
            tool_call_id: &str,
        ) -> Result<Option<PendingToolCall>> {
            let s = self.0.lock().unwrap();
            Ok(s.tools
                .iter()
                .find(|t| t.tool_call_id == tool_call_id && t.status == "pending")
                .map(|t| PendingToolCall {
                    tool_call_id: t.tool_call_id.clone(),
                    name: t.name.clone(),
                    arguments: t.arguments.clone(),
                    message_id: t.message_id.clone(),
                }))
        }
        async fn set_conversation_status(&self, status: &str) -> Result<()> {
            self.0.lock().unwrap().status = status.to_string();
            Ok(())
        }
    }

    struct FakeExec;

    #[async_trait::async_trait]
    impl ToolExecutor for FakeExec {
        fn specs(&self) -> Vec<ToolSpec> {
            vec![
                ToolSpec {
                    name: "lookup".to_string(),
                    description: "read data".to_string(),
                    parameters: json!({"type": "object"}),
                    kind: ToolKind::Read,
                },
                ToolSpec {
                    name: "save_note".to_string(),
                    description: "write data".to_string(),
                    parameters: json!({"type": "object"}),
                    kind: ToolKind::Write,
                },
            ]
        }
        async fn execute(&self, _ctx: &ToolContext, name: &str, _args: Value) -> Result<Value> {
            Ok(json!({ "ok": name }))
        }
    }

    /// Denies every call with a fixed reason.
    struct DenyAll;
    #[async_trait::async_trait]
    impl ToolAuthorizer for DenyAll {
        async fn authorize(&self, _call: &ToolCallReq, _kind: ToolKind) -> Result<ToolDecision> {
            Ok(ToolDecision::Deny {
                reason: "not permitted".to_string(),
            })
        }
    }

    /// Forces the approval path for every call, regardless of ToolKind.
    struct RequireApprovalAll;
    #[async_trait::async_trait]
    impl ToolAuthorizer for RequireApprovalAll {
        async fn authorize(&self, _call: &ToolCallReq, _kind: ToolKind) -> Result<ToolDecision> {
            Ok(ToolDecision::RequireApproval {
                reason: "needs_review".to_string(),
            })
        }
    }

    fn params(auto_approve: bool) -> RunParams {
        RunParams {
            system: "you are a test agent".to_string(),
            run_id: "run1".to_string(),
            thread_id: "thread1".to_string(),
            auto_approve,
            max_tool_turns: 5,
            tool_timeout: None,
            ..Default::default()
        }
    }

    /// Shared ordered log for hook / authorization tests.
    #[derive(Clone, Default)]
    struct EventLog(Arc<Mutex<Vec<String>>>);
    impl EventLog {
        fn push(&self, s: &str) {
            self.0.lock().unwrap().push(s.to_string());
        }
        fn entries(&self) -> Vec<String> {
            self.0.lock().unwrap().clone()
        }
    }

    struct RecordingHooks(EventLog);
    #[async_trait::async_trait]
    impl AgentHooks for RecordingHooks {
        async fn on_run_start(&self, _c: &RunCtx) -> Result<()> {
            self.0.push("on_run_start");
            Ok(())
        }
        async fn on_run_end(&self, _c: &RunCtx) -> Result<()> {
            self.0.push("on_run_end");
            Ok(())
        }
        async fn before_message(&self, _c: &RunCtx) -> Result<()> {
            self.0.push("before_message");
            Ok(())
        }
        async fn after_message(&self, _c: &RunCtx, _o: &TurnOutcome) -> Result<()> {
            self.0.push("after_message");
            Ok(())
        }
        async fn before_tool(&self, _c: &RunCtx, _call: &ToolCallReq) -> Result<()> {
            self.0.push("before_tool");
            Ok(())
        }
        async fn after_tool(&self, _c: &RunCtx, _call: &ToolCallReq, _r: &Value) -> Result<()> {
            self.0.push("after_tool");
            Ok(())
        }
    }

    struct RecordingAuthorizer(EventLog);
    #[async_trait::async_trait]
    impl ToolAuthorizer for RecordingAuthorizer {
        async fn authorize(&self, _call: &ToolCallReq, _kind: ToolKind) -> Result<ToolDecision> {
            self.0.push("authorize");
            Ok(ToolDecision::Allow)
        }
    }

    // ----- tests -------------------------------------------------------------

    #[tokio::test]
    async fn hooks_fire_in_order_and_after_authorization() {
        let store = FakeStore::with_user("please update the note");
        let sink = VecSink::default();
        // Tool call on turn 1, final answer on turn 2.
        let provider = StubProvider::new();
        let log = EventLog::default();
        let p = RunParams {
            system: "s".to_string(),
            run_id: "r".to_string(),
            thread_id: "t".to_string(),
            agent: "tester".to_string(),
            auto_approve: true,
            max_tool_turns: 5,
            tool_timeout: None,
            hooks: Arc::new(RecordingHooks(log.clone())),
            ..Default::default()
        };
        // Boxed authorizer exercises the `Arc<dyn ToolAuthorizer>` forwarding.
        let authz: Arc<dyn ToolAuthorizer> = Arc::new(RecordingAuthorizer(log.clone()));

        run_turn(&store, Arc::new(FakeExec), &provider, &sink, &p, &authz)
            .await
            .unwrap();

        let e = log.entries();
        assert_eq!(e.first().unwrap(), "on_run_start");
        assert_eq!(e.last().unwrap(), "on_run_end");
        let pos = |name: &str| e.iter().position(|x| x == name).unwrap();
        // Authorization decides before the tool hooks fire.
        assert!(pos("authorize") < pos("before_tool"));
        // before_tool is immediately followed by after_tool.
        assert_eq!(pos("after_tool"), pos("before_tool") + 1);
        // Each turn brackets its message hooks.
        assert!(pos("before_message") < pos("after_message"));
    }

    #[tokio::test]
    async fn hub_backed_run_streams_to_subscriber() {
        use crate::agui::hub::{HubSink, InMemoryRunHub, RunHub};
        use futures_util::StreamExt;

        let store = FakeStore::with_user("hello");
        let provider = StubProvider::with_reply("hi there");
        let hub: Arc<dyn RunHub> = Arc::new(InMemoryRunHub::default());
        let handle = hub.start("run1").await.unwrap();

        // Drive the run into the hub (as the generated controller does).
        let sink = HubSink::new(hub.clone(), "run1");
        let mut p = params(false);
        p.run_id = "run1".to_string();
        p.cancel = handle.cancel.clone();
        run_turn(&store, Arc::new(FakeExec), &provider, &sink, &p, &AllowAll)
            .await
            .unwrap();
        hub.finish("run1").await.unwrap();

        // Replay the run from the start; the client stops on the terminal event.
        let mut stream = hub.subscribe("run1", 0).await.unwrap();
        let mut names = Vec::new();
        while let Some(ev) = stream.next().await {
            let terminal = ev.name == "RUN_FINISHED";
            names.push(ev.name);
            if terminal {
                break;
            }
        }
        assert_eq!(names.first().unwrap(), "RUN_STARTED");
        assert_eq!(names.last().unwrap(), "RUN_FINISHED");
    }

    #[tokio::test]
    async fn cancelled_run_finalizes_as_cancelled() {
        let store = FakeStore::with_user("hello");
        let sink = VecSink::default();
        let provider = StubProvider::with_reply("hi there");
        let p = params(false);
        // Cancel up front: the loop bails at the first turn boundary.
        p.cancel.cancel();

        run_turn(&store, Arc::new(FakeExec), &provider, &sink, &p, &AllowAll)
            .await
            .unwrap();

        assert_eq!(store.status(), "idle");
        match sink.events().into_iter().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Cancelled));
            }
            other => panic!("expected RUN_FINISHED, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn happy_text_path_event_order() {
        let store = FakeStore::with_user("just chatting please");
        let sink = VecSink::default();
        let provider = StubProvider::with_reply("hi there friend");

        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(false),
            &AllowAll,
        )
        .await
        .unwrap();

        let names = sink.names();
        assert_eq!(names.first().unwrap(), "RUN_STARTED");
        assert_eq!(names[1], "TEXT_MESSAGE_START");
        assert!(names.contains(&"TEXT_MESSAGE_CONTENT".to_string()));
        assert!(!names.contains(&"TOOL_CALL_START".to_string()));
        assert_eq!(names[names.len() - 2], "TEXT_MESSAGE_END");
        assert_eq!(names.last().unwrap(), "RUN_FINISHED");
        assert_eq!(store.status(), "idle");
    }

    /// The model's own content blocks (e.g. thinking) reach the next request
    /// unchanged, and a failed tool's result is flagged as an error.
    #[tokio::test]
    async fn raw_content_and_tool_errors_reach_the_next_turn() {
        struct Recording {
            seen: Arc<Mutex<Vec<Vec<ChatMessage>>>>,
        }
        #[async_trait::async_trait]
        impl Provider for Recording {
            fn model_id(&self) -> String {
                "rec".to_string()
            }
            async fn run_turn(
                &self,
                _s: &str,
                _h: &[ChatMessage],
                _t: &[ToolSpec],
            ) -> Result<TurnOutcome> {
                unreachable!("streaming only")
            }
            async fn stream_turn(
                &self,
                _system: &str,
                history: &[ChatMessage],
                _tools: &[ToolSpec],
                _tx: &tokio::sync::mpsc::Sender<AgentDelta>,
            ) -> Result<TurnOutcome> {
                let first = {
                    let mut seen = self.seen.lock().unwrap();
                    seen.push(history.to_vec());
                    seen.len() == 1
                };
                if first {
                    Ok(TurnOutcome::Tools {
                        calls: vec![ToolCallReq {
                            id: "t1".to_string(),
                            name: "no_such_tool".to_string(),
                            arguments: json!({}),
                        }],
                        usage: Usage::default(),
                        partial_text: "looking".to_string(),
                        raw_content: Some(json!([
                            { "type": "thinking", "thinking": "t", "signature": "S" },
                            { "type": "text", "text": "looking" },
                        ])),
                    })
                } else {
                    Ok(TurnOutcome::Final {
                        text: "done".to_string(),
                        usage: Usage::default(),
                    })
                }
            }
        }

        struct Failing;
        #[async_trait::async_trait]
        impl ToolExecutor for Failing {
            fn specs(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: "no_such_tool".to_string(),
                    description: "always fails".to_string(),
                    parameters: json!({"type": "object"}),
                    kind: ToolKind::Read,
                }]
            }
            async fn execute(&self, _c: &ToolContext, _n: &str, _a: Value) -> Result<Value> {
                Err(Error::string("boom"))
            }
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        let provider = Recording { seen: seen.clone() };
        run_turn(
            &FakeStore::with_user("go"),
            Arc::new(Failing),
            &provider,
            &VecSink::default(),
            &params(true),
            &AllowAll,
        )
        .await
        .unwrap();

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        let second = &seen[1];
        let assistant = second.iter().find(|m| m.role == "assistant").unwrap();
        assert_eq!(
            assistant.raw_content.as_ref().unwrap()[0]["signature"],
            "S",
            "thinking block is replayed as received"
        );
        let result = second.iter().find(|m| m.role == "tool").unwrap();
        assert!(
            result.is_error,
            "a failed tool's result is marked as an error"
        );
    }

    /// A tool returns a document; the model sees it as content parts, the
    /// browser sees a redacted result, and the citations the model attaches are
    /// streamed as a `citations` event and persisted on the text part.
    #[tokio::test]
    async fn documents_citations_and_redaction_through_the_run_loop() {
        use crate::agui::content::{tool_output, Citation, CitationIndex, ContentPart, IndexEntry};

        struct Cites {
            seen: Arc<Mutex<Vec<Vec<ChatMessage>>>>,
        }
        #[async_trait::async_trait]
        impl Provider for Cites {
            fn model_id(&self) -> String {
                "cites".to_string()
            }
            async fn run_turn(
                &self,
                _: &str,
                _: &[ChatMessage],
                _: &[ToolSpec],
            ) -> Result<TurnOutcome> {
                unreachable!()
            }
            async fn stream_turn(
                &self,
                _system: &str,
                history: &[ChatMessage],
                _tools: &[ToolSpec],
                tx: &tokio::sync::mpsc::Sender<AgentDelta>,
            ) -> Result<TurnOutcome> {
                let first = {
                    let mut seen = self.seen.lock().unwrap();
                    seen.push(history.to_vec());
                    seen.len() == 1
                };
                if first {
                    return Ok(TurnOutcome::Tools {
                        calls: vec![ToolCallReq {
                            id: "t1".to_string(),
                            name: "read_document".to_string(),
                            arguments: json!({}),
                        }],
                        usage: Usage::default(),
                        partial_text: String::new(),
                        raw_content: None,
                    });
                }
                let index = CitationIndex {
                    documents: vec![IndexEntry {
                        title: Some("Spec".into()),
                        reference: Some("attachment:a1".into()),
                    }],
                    ..CitationIndex::default()
                };
                let c: Citation = index
                    .citation(&json!({
                        "type": "page_location", "cited_text": "x", "document_index": 0,
                        "document_title": "Spec", "start_page_number": 3, "end_page_number": 4,
                    }))
                    .unwrap();
                let _ = tx.send(AgentDelta::TextDelta("see p3".into())).await;
                let _ = tx.send(AgentDelta::Citation(c)).await;
                Ok(TurnOutcome::Final {
                    text: "see p3".to_string(),
                    usage: Usage::default(),
                })
            }
        }

        struct Docs;
        #[async_trait::async_trait]
        impl ToolExecutor for Docs {
            fn specs(&self) -> Vec<ToolSpec> {
                vec![ToolSpec {
                    name: "read_document".to_string(),
                    description: "reads".to_string(),
                    parameters: json!({"type": "object"}),
                    kind: ToolKind::Read,
                }]
            }
            async fn execute(&self, _c: &ToolContext, _n: &str, _a: Value) -> Result<Value> {
                Ok(tool_output(
                    json!({ "title": "Spec", "pages": 5 }),
                    [ContentPart::file_document("file_secret", "Spec")
                        .with_reference("attachment:a1")
                        .with_fallback_text("page text")],
                ))
            }
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        let store = FakeStore::with_user("what does the spec say?");
        let sink = VecSink::default();
        run_turn(
            &store,
            Arc::new(Docs),
            &Cites { seen: seen.clone() },
            &sink,
            &params(true),
            &AllowAll,
        )
        .await
        .unwrap();

        // The provider's second request carries the document as a content part.
        let second = &seen.lock().unwrap()[1];
        let tool = second.iter().find(|m| m.role == "tool").unwrap();
        assert_eq!(tool.content_parts.len(), 1);
        assert_eq!(tool.content, r#"{"pages":5,"title":"Spec"}"#);
        assert!(!tool.content.contains("file_secret"));

        // The browser never sees the file id or the extracted text.
        let events = sink.events();
        let result = events
            .iter()
            .find_map(|e| match e {
                AgentEvent::ToolCallResult { content, .. } => Some(content.clone()),
                _ => None,
            })
            .unwrap();
        assert!(!result.to_string().contains("file_secret"));
        assert!(!result.to_string().contains("page text"));
        assert_eq!(result["_content"][0]["reference"], "attachment:a1");

        // Citations stream as a CUSTOM event and persist on the text part.
        let cite = events
            .iter()
            .find_map(|e| match e {
                AgentEvent::Custom { name, value } if name == CITATIONS_EVENT => {
                    Some(value.clone())
                }
                _ => None,
            })
            .expect("citations event");
        assert_eq!(cite["citations"][0]["reference"], "attachment:a1");
        assert_eq!(cite["citations"][0]["startPage"], 3);
        let parts = store.0.lock().unwrap().parts.clone();
        let text_part = parts
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["type"] == "text")
            .unwrap();
        assert_eq!(text_part["citations"][0]["startPage"], 3);
        // The persisted tool result keeps the content so the next run can replay it.
        let persisted = parts
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["type"] == "tool_result")
            .unwrap();
        let replay = crate::agui::provider::history_from_parts([(
            "assistant".to_string(),
            Some(parts.clone()),
            None,
        )]);
        assert_eq!(
            persisted["content"]["_content"][0]["source"]["file_id"],
            "file_secret"
        );
        assert_eq!(
            replay
                .iter()
                .find(|m| m.role == "tool")
                .unwrap()
                .content_parts
                .len(),
            1
        );
    }

    // buildcollab: agent run metrics
    #[tokio::test]
    async fn run_records_runs_llm_tokens_and_tools() {
        use crate::metrics::registry::registry;

        let store = FakeStore::with_user("please update the note");
        let sink = VecSink::default();
        let provider = StubProvider::new();
        let mut p = params(true);
        p.agent = "metrics-agent".to_string();

        run_turn(&store, Arc::new(FakeExec), &provider, &sink, &p, &AllowAll)
            .await
            .unwrap();

        let out = registry().render();
        // The stub reports 1 input + 1 output token per turn; this run takes
        // two turns (tool call, then the answer). Other tests share the
        // registry, so assert lower bounds.
        let counter = |prefix: &str| -> u64 {
            out.lines()
                .find(|l| l.starts_with(prefix))
                .unwrap_or_else(|| panic!("missing {prefix}"))
                .rsplit(' ')
                .next()
                .unwrap()
                .parse()
                .unwrap()
        };
        assert!(counter("loco_agui_tokens_total{model=\"stub-model\",kind=\"input\"}") >= 2);
        assert!(counter("loco_agui_tokens_total{model=\"stub-model\",kind=\"output\"}") >= 2);
        assert!(counter("loco_agui_llm_requests_total{model=\"stub-model\",outcome=\"ok\"}") >= 2);
        assert_eq!(
            counter("loco_agui_runs_total{agent=\"metrics-agent\",outcome=\"success\"}"),
            1
        );
        assert!(counter("loco_agui_tool_calls_total{tool=\"save_note\",outcome=\"ok\"}") >= 1);
        assert!(out.contains(
            "loco_agui_run_duration_seconds_count{agent=\"metrics-agent\",outcome=\"success\"} 1"
        ));
    }

    // buildcollab: agent run metrics
    #[tokio::test]
    async fn cancelled_and_errored_runs_have_their_own_outcome() {
        use crate::metrics::registry::registry;

        let store = FakeStore::with_user("hello");
        let sink = VecSink::default();
        let mut p = params(false);
        p.agent = "metrics-cancel".to_string();
        p.cancel.cancel();
        run_turn(
            &store,
            Arc::new(FakeExec),
            &StubProvider::new(),
            &sink,
            &p,
            &AllowAll,
        )
        .await
        .unwrap();
        assert!(registry()
            .render()
            .contains("loco_agui_runs_total{agent=\"metrics-cancel\",outcome=\"cancelled\"} 1"));
    }

    // buildcollab: a tool name the model invented must not become a label
    #[test]
    fn unknown_tools_share_one_label() {
        let specs = FakeExec.specs();
        assert_eq!(tool_label(&specs, "lookup"), "lookup");
        assert_eq!(tool_label(&specs, "rm_rf_slash"), "unknown");
    }

    #[tokio::test]
    async fn auto_approved_tool_path() {
        let store = FakeStore::with_user("please update the note");
        let sink = VecSink::default();
        let provider = StubProvider::new();

        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(true),
            &AllowAll,
        )
        .await
        .unwrap();

        let names = sink.names();
        assert_eq!(names[0], "RUN_STARTED");
        assert!(names.contains(&"TOOL_CALL_START".to_string()));
        assert!(names.contains(&"TOOL_CALL_ARGS".to_string()));
        assert!(names.contains(&"TOOL_CALL_END".to_string()));
        assert!(names.contains(&"TOOL_CALL_RESULT".to_string()));
        assert_eq!(names.last().unwrap(), "RUN_FINISHED");
        // Success (not interrupt).
        match sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected RunFinished"),
        }
        assert_eq!(store.status(), "idle");
    }

    #[tokio::test]
    async fn write_tool_interrupts_and_records_pending() {
        let store = FakeStore::with_user("please write a note");
        let sink = VecSink::default();
        let provider = StubProvider::new();

        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(false),
            &AllowAll,
        )
        .await
        .unwrap();

        // Ends in an interrupt.
        match sink.events().last().unwrap() {
            AgentEvent::RunFinished {
                outcome, interrupt, ..
            } => {
                assert!(matches!(outcome, RunOutcome::Interrupt));
                assert_eq!(interrupt.as_ref().unwrap().reason, "human_approval");
            }
            _ => panic!("expected interrupt RunFinished"),
        }
        assert_eq!(store.status(), "responding");
        assert_eq!(
            store.tool_status("call_stub_save_note").as_deref(),
            Some("pending")
        );
    }

    #[tokio::test]
    async fn resume_approved_continues_to_success() {
        let store = FakeStore::with_user("please write a note");
        let sink = VecSink::default();
        let provider = StubProvider::new();

        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(false),
            &AllowAll,
        )
        .await
        .unwrap();
        assert_eq!(store.status(), "responding");

        let resume_sink = VecSink::default();
        let item = ResumeItem {
            interrupt_id: "call_stub_save_note".to_string(),
            payload: ResumePayload {
                approved: true,
                input: None,
            },
        };
        resume(
            &store,
            Arc::new(FakeExec),
            &provider,
            &resume_sink,
            &params(false),
            &AllowAll,
            &item,
        )
        .await
        .unwrap();

        let names = resume_sink.names();
        assert!(names.contains(&"TOOL_CALL_RESULT".to_string()));
        assert_eq!(names.last().unwrap(), "RUN_FINISHED");
        match resume_sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected RunFinished"),
        }
        assert_eq!(store.status(), "idle");
        assert_eq!(
            store.tool_status("call_stub_save_note").as_deref(),
            Some("success")
        );
    }

    #[tokio::test]
    async fn resume_denied_ends_denied() {
        let store = FakeStore::with_user("please write a note");
        let sink = VecSink::default();
        let provider = StubProvider::new();

        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(false),
            &AllowAll,
        )
        .await
        .unwrap();

        let resume_sink = VecSink::default();
        let item = ResumeItem {
            interrupt_id: "call_stub_save_note".to_string(),
            payload: ResumePayload {
                approved: false,
                input: None,
            },
        };
        resume(
            &store,
            Arc::new(FakeExec),
            &provider,
            &resume_sink,
            &params(false),
            &AllowAll,
            &item,
        )
        .await
        .unwrap();

        let names = resume_sink.names();
        assert!(names.contains(&"TOOL_CALL_RESULT".to_string()));
        assert_eq!(names.last().unwrap(), "RUN_FINISHED");
        assert_eq!(store.status(), "idle");
        assert_eq!(
            store.tool_status("call_stub_save_note").as_deref(),
            Some("denied")
        );
    }

    #[tokio::test]
    async fn authz_deny_refuses_without_executing() {
        let store = FakeStore::with_user("please write a note");
        let sink = VecSink::default();
        let provider = StubProvider::new();

        // auto_approve = true so the *only* thing that can stop execution is the
        // authorizer, not the built-in write gate.
        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(true),
            &DenyAll,
        )
        .await
        .unwrap();

        let names = sink.names();
        // Never executed: no TOOL_CALL_START/ARGS/END were emitted.
        assert!(!names.contains(&"TOOL_CALL_START".to_string()));
        // But the refusal is surfaced to the model as a tool result.
        assert!(names.contains(&"TOOL_CALL_RESULT".to_string()));
        // The run still completes successfully (deny is not an interrupt).
        match sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected RunFinished"),
        }
        assert_eq!(store.status(), "idle");
        assert_eq!(
            store.tool_status("call_stub_save_note").as_deref(),
            Some("denied")
        );
        // The emitted result carries the denial marker + reason.
        let denied_content = sink.events().into_iter().find_map(|e| match e {
            AgentEvent::ToolCallResult { content, .. } => Some(content),
            _ => None,
        });
        let content = denied_content.expect("a TOOL_CALL_RESULT");
        assert_eq!(content["denied"], json!(true));
        assert_eq!(content["reason"], json!("not permitted"));
    }

    #[tokio::test]
    async fn authz_require_approval_overrides_auto_approve() {
        let store = FakeStore::with_user("please write a note");
        let sink = VecSink::default();
        let provider = StubProvider::new();

        // With auto_approve = true the built-in gate would execute the write tool
        // outright; RequireApproval must still force the interrupt.
        run_turn(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(true),
            &RequireApprovalAll,
        )
        .await
        .unwrap();

        match sink.events().last().unwrap() {
            AgentEvent::RunFinished {
                outcome, interrupt, ..
            } => {
                assert!(matches!(outcome, RunOutcome::Interrupt));
                assert_eq!(interrupt.as_ref().unwrap().reason, "needs_review");
            }
            _ => panic!("expected interrupt RunFinished"),
        }
        assert_eq!(store.status(), "responding");
        assert_eq!(
            store.tool_status("call_stub_save_note").as_deref(),
            Some("pending")
        );
    }

    // ----- Stage 3: subagent approval bubble-up -----------------------------

    /// A parent provider that delegates to `tool` on the first (user) turn and
    /// returns a final answer once a tool result is in history.
    struct DelegatingProvider {
        tool: String,
    }
    #[async_trait::async_trait]
    impl Provider for DelegatingProvider {
        fn model_id(&self) -> String {
            "parent-model".to_string()
        }
        async fn run_turn(
            &self,
            _s: &str,
            _h: &[ChatMessage],
            _t: &[ToolSpec],
        ) -> Result<TurnOutcome> {
            unreachable!("streaming only in this test")
        }
        async fn stream_turn(
            &self,
            _system: &str,
            history: &[ChatMessage],
            _tools: &[ToolSpec],
            tx: &tokio::sync::mpsc::Sender<AgentDelta>,
        ) -> Result<TurnOutcome> {
            let last_is_user = history.last().map(|m| m.role == "user").unwrap_or(false);
            if last_is_user {
                Ok(TurnOutcome::Tools {
                    calls: vec![ToolCallReq {
                        id: "del_1".to_string(),
                        name: self.tool.clone(),
                        arguments: json!({ "input": "please update the record" }),
                    }],
                    usage: Usage::default(),
                    partial_text: String::new(),
                    raw_content: None,
                })
            } else {
                let _ = tx.send(AgentDelta::TextDelta("all done".to_string())).await;
                Ok(TurnOutcome::Final {
                    text: "all done".to_string(),
                    usage: Usage::default(),
                })
            }
        }
    }

    // The subagent's own local write tool.
    struct WriteExec;
    #[async_trait::async_trait]
    impl ToolExecutor for WriteExec {
        fn specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "save".to_string(),
                description: "save".to_string(),
                parameters: json!({"type": "object"}),
                kind: ToolKind::Write,
            }]
        }
        async fn execute(&self, _ctx: &ToolContext, name: &str, _args: Value) -> Result<Value> {
            Ok(json!({ "saved": name }))
        }
    }

    fn worker_registry() -> SubagentRegistry {
        let mut reg = SubagentRegistry::default();
        reg.register(LocalSubagent {
            name: "worker".to_string(),
            description: "does work with a write tool".to_string(),
            system: "you are a worker".to_string(),
            provider: StubProvider::new(),
            exec: Arc::new(WriteExec),
            authz: AllowAll,
            max_tool_turns: 4,
        });
        reg
    }

    #[tokio::test]
    async fn subagent_write_bubbles_up_and_resumes_to_success() {
        let store = FakeStore::with_user("delegate please");
        let sink = VecSink::default();
        let provider = DelegatingProvider {
            tool: "worker".to_string(),
        };
        let reg = worker_registry();

        // 1) Parent delegates → subagent's write tool interrupts → bubbles up.
        run_turn_with_subagents(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(false),
            &AllowAll,
            &reg,
        )
        .await
        .unwrap();

        match sink.events().last().unwrap() {
            AgentEvent::RunFinished {
                outcome, interrupt, ..
            } => {
                assert!(matches!(outcome, RunOutcome::Interrupt));
                let itr = interrupt.as_ref().unwrap();
                assert_eq!(itr.reason, "subagent_approval");
                assert_eq!(itr.id, "del_1"); // keyed by the parent delegation id
            }
            _ => panic!("expected a bubbled subagent interrupt"),
        }
        assert_eq!(store.status(), "responding");
        assert_eq!(store.tool_status("del_1").as_deref(), Some("pending"));

        // 2) Approve → resume routes into the child, which completes; the parent
        // then continues to a successful finish.
        let resume_sink = VecSink::default();
        let item = ResumeItem {
            interrupt_id: "del_1".to_string(),
            payload: ResumePayload {
                approved: true,
                input: None,
            },
        };
        resume_with_subagents(
            &store,
            Arc::new(FakeExec),
            &provider,
            &resume_sink,
            &params(false),
            &AllowAll,
            &reg,
            &item,
        )
        .await
        .unwrap();

        let names = resume_sink.names();
        assert!(names.contains(&"TOOL_CALL_RESULT".to_string()));
        match resume_sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected success after resume"),
        }
        assert_eq!(store.status(), "idle");
        assert_eq!(store.tool_status("del_1").as_deref(), Some("success"));
    }

    #[tokio::test]
    async fn subagent_denied_resume_still_finishes() {
        let store = FakeStore::with_user("delegate please");
        let sink = VecSink::default();
        let provider = DelegatingProvider {
            tool: "worker".to_string(),
        };
        let reg = worker_registry();

        run_turn_with_subagents(
            &store,
            Arc::new(FakeExec),
            &provider,
            &sink,
            &params(false),
            &AllowAll,
            &reg,
        )
        .await
        .unwrap();
        assert_eq!(store.status(), "responding");

        // Deny the subagent's write; the child records the denial and finishes,
        // and the parent run completes.
        let resume_sink = VecSink::default();
        let item = ResumeItem {
            interrupt_id: "del_1".to_string(),
            payload: ResumePayload {
                approved: false,
                input: None,
            },
        };
        resume_with_subagents(
            &store,
            Arc::new(FakeExec),
            &provider,
            &resume_sink,
            &params(false),
            &AllowAll,
            &reg,
            &item,
        )
        .await
        .unwrap();

        match resume_sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected success after denied resume"),
        }
        assert_eq!(store.status(), "idle");
        assert_eq!(store.tool_status("del_1").as_deref(), Some("success"));
    }

    // ----- panic isolation ---------------------------------------------------

    /// A tool that panics when executed.
    struct PanicExec;
    #[async_trait::async_trait]
    impl ToolExecutor for PanicExec {
        fn specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "boom".to_string(),
                description: "panics".to_string(),
                parameters: json!({"type": "object"}),
                kind: ToolKind::Read,
            }]
        }
        async fn execute(&self, _ctx: &ToolContext, _name: &str, _args: Value) -> Result<Value> {
            panic!("kaboom");
        }
    }

    #[tokio::test]
    async fn tool_panic_is_isolated_as_error_and_run_continues() {
        let store = FakeStore::with_user("go");
        let sink = VecSink::default();
        let provider = DelegatingProvider {
            tool: "boom".to_string(),
        };

        // (A "thread panicked at 'kaboom'" line on stderr here is expected — it's
        // the caught panic; the run still completes successfully.)
        run_turn(
            &store,
            Arc::new(PanicExec),
            &provider,
            &sink,
            &params(true),
            &AllowAll,
        )
        .await
        .unwrap();

        // The run finished successfully despite the panicking tool.
        match sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected a successful RunFinished"),
        }
        // The panic surfaced as an `error` tool result, not a crash.
        let content = sink
            .events()
            .into_iter()
            .find_map(|e| match e {
                AgentEvent::ToolCallResult { content, .. } => Some(content),
                _ => None,
            })
            .expect("a TOOL_CALL_RESULT");
        assert!(content.get("error").is_some());
        assert_eq!(store.tool_status("del_1").as_deref(), Some("error"));
    }

    /// A tool that sleeps longer than any test timeout.
    struct SlowExec;
    #[async_trait::async_trait]
    impl ToolExecutor for SlowExec {
        fn specs(&self) -> Vec<ToolSpec> {
            vec![ToolSpec {
                name: "slow".to_string(),
                description: "sleeps".to_string(),
                parameters: json!({"type": "object"}),
                kind: ToolKind::Read,
            }]
        }
        async fn execute(&self, _ctx: &ToolContext, _name: &str, _args: Value) -> Result<Value> {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(json!({ "ok": true }))
        }
    }

    #[tokio::test]
    async fn tool_timeout_aborts_and_yields_error() {
        let store = FakeStore::with_user("go");
        let sink = VecSink::default();
        let provider = DelegatingProvider {
            tool: "slow".to_string(),
        };
        let mut p = params(true);
        p.tool_timeout = Some(Duration::from_millis(20));

        run_turn(&store, Arc::new(SlowExec), &provider, &sink, &p, &AllowAll)
            .await
            .unwrap();

        // The slow tool was aborted at the deadline; the run still finished.
        match sink.events().last().unwrap() {
            AgentEvent::RunFinished { outcome, .. } => {
                assert!(matches!(outcome, RunOutcome::Success));
            }
            _ => panic!("expected a successful RunFinished"),
        }
        let content = sink
            .events()
            .into_iter()
            .find_map(|e| match e {
                AgentEvent::ToolCallResult { content, .. } => Some(content),
                _ => None,
            })
            .expect("a TOOL_CALL_RESULT");
        assert!(content["error"].as_str().unwrap().contains("timed out"));
        assert_eq!(store.tool_status("del_1").as_deref(), Some("error"));
    }
}
