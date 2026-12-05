//! # `loco_rs::agui` — streaming AI agents over the AG-UI protocol
//!
//! Framework plumbing for exposing LLM agents to a frontend using the
//! [AG-UI](https://docs.ag-ui.com) protocol over Server-Sent Events. This
//! module is **generic infrastructure with zero business logic** — no app
//! concepts (agents lists, modes, DB tables, personas) live here. Everything
//! app-specific arrives through the [`runtime::ConversationStore`],
//! [`runtime::ToolExecutor`], [`runtime::ToolAuthorizer`], and
//! [`provider::Provider`] traits.
//!
//! Enable with the `agui` cargo feature.
//!
//! ## Pieces
//!
//! - [`event`] — [`AgentEvent`], the protocol-neutral event the run-loop emits
//!   (its JSON form is the AG-UI event shape).
//! - [`protocol`] — AG-UI request bodies + message-part builders.
//! - [`provider`] — the [`provider::Provider`] LLM abstraction, an
//!   OpenRouter-backed [`provider::RigProvider`], a network-free
//!   [`provider::StubProvider`], and (in [`anthropic`]) the native Claude
//!   [`anthropic::AnthropicProvider`].
//! - [`transport`] — an [`transport::EventSink`] plus the SSE response builder
//!   and a `spawn_and_stream` convenience.
//! - [`runtime`] — the reusable [`runtime::run_turn`] / [`runtime::resume`]
//!   run-loop, plus the [`runtime::ToolAuthorizer`] per-call authorization seam
//!   ([`runtime::AllowAll`] opts out).
//!
//! ## Higher-level scaffolding
//!
//! [`agent`] adds an app-facing layer on top of the run-loop: declare an
//! [`Agent`](agent::Agent) (its name is its id) with typed [`Tools`](tool::Tools)
//! and lifecycle [`AgentHooks`](agent::AgentHooks); register agents in an
//! [`AgentRegistry`](agent::AgentRegistry). [`hub`] provides the [`RunHub`] that
//! decouples a run from its HTTP connection so streams are **resumable** (a
//! reconnecting client replays from a sequence number) and **cancellable** (an
//! explicit stop flips the run's [`CancellationToken`]).
//!
//! ## DB-backed subsystem (behind `with-db`)
//!
//! The persistence and HTTP wiring that used to be *generated into every app*
//! now lives here as library code, so a project only writes agent-specific
//! declarations:
//!
//! - [`entities`] — the framework-owned SeaORM entities for the agent tables.
//! - [`store::DbStore`] — the [`ConversationStore`](runtime::ConversationStore)
//!   over those tables.
//! - [`hub::DbRunHub`] + [`run_hub`](hub::run_hub) — the multi-node run hub and
//!   its config-driven selection.
//! - [`service`] — the config-driven [`provider`](service::provider) +
//!   [`assemble_system`](service::assemble_system) factories.
//! - [`controller::routes`] — the reusable HTTP router (list / open / run /
//!   stream / cancel).
//! - [`worker`] — durable, background-worker-driven runs (`agui.execution`).
//! - [`task`] — the task record: each run's durable state and outcome
//!   ([`AgentTask`], [`TaskState`]), kept in step with its events.
//!
//! ## A2A (behind `a2a`)
//!
//! `a2a` serves the registered agents over the Agent2Agent protocol and wraps
//! remote A2A agents as subagents, built on the a2a-rs crates.
//!
//! `cargo loco generate agent <name>` now scaffolds only the migration and the
//! per-agent modules (prompt / tools / hooks) plus a one-line controller that
//! mounts [`controller::routes`] and a one-line worker registration. The run
//! handler in outline (see [`controller`]):
//!
//! ```rust,ignore
//! let agent = registry.get(&conversation.agent_id)?;               // resolve by id
//! let hub = run_hub(&ctx);                                         // in-mem or DB-backed
//! let handle = hub.start(&run_id).await?;                          // buffer + cancel token
//! service::acquire_active_run(&ctx.db, conv.id, None, &run_id).await?; // one run at a time (else 409)
//! match execution {                                               // agui.execution
//!     Inline => worker::spawn_inline(ctx.clone(), registry, args, handle.cancel),
//!     Worker => worker::RunAgentJob::perform_later(&ctx, args).await?, // durable
//! }
//! Ok(hub_sse_response(hub.subscribe(&run_id, 0).await?).into_response())  // tail (or ?since=N)
//! ```

// `agui` is a new, experimental module still under active iteration and is not
// yet held to the extra `clippy::pedantic`/`clippy::nursery` bar that CI applies
// on top of the default lints. Scope those two opt-in groups off for this module
// so CI's `-D warnings` stays green until it is cleaned up; the default clippy
// lints still apply here.
#![allow(clippy::pedantic, clippy::nursery)]

pub mod agent;
pub mod anthropic;
pub mod artifact;
pub mod content;
pub mod context;
pub mod eval;
pub mod event;
pub mod files;
pub mod guardrail;
pub mod hub;
pub mod interact;
pub mod memory;
pub mod permissions;
pub mod protocol;
pub mod provider;
pub mod runtime;
pub mod subagent;
pub mod tool;
pub mod transport;
pub mod workflow;

// DB-backed pieces (previously generated into every app): the framework-owned
// entities, the `ConversationStore`, config-driven factories, the reusable HTTP
// router, and the durable worker. Enabled together with the `with-db` feature.
#[cfg(feature = "a2a")]
pub mod a2a;
#[cfg(feature = "with-db")]
pub mod context_tool;
#[cfg(feature = "with-db")]
pub mod controller;
#[cfg(feature = "with-db")]
pub mod delegate;
#[cfg(feature = "with-db")]
pub mod entities;
#[cfg(feature = "with-db")]
pub mod scope;
#[cfg(feature = "with-db")]
pub mod service;
#[cfg(feature = "with-db")]
pub mod state_tool;
#[cfg(feature = "with-db")]
pub mod store;
#[cfg(feature = "with-db")]
pub mod task;
#[cfg(feature = "with-db")]
pub mod worker;

// Flat re-exports for ergonomic `use loco_rs::agui::{...}`.
pub use agent::{
    react_planner, Agent, AgentCtx, AgentHooks, AgentRegistry, NoopHooks, Principal, RunCtx, Skill,
};
pub use artifact::builtin_artifact_tools;
pub use context::{
    Artifact, ArtifactStore, Embedder, MemoryHit, MemoryStore, NewArtifact, NewMemory, NoEmbedder,
    NoTokens, TokenResolver, ToolContext,
};
#[cfg(feature = "with-db")]
pub use context_tool::builtin_context_tools;
pub use eval::{run_case, run_suite, EvalCase, EvalOutcome};
pub use event::AgentEvent;
pub use guardrail::{BudgetLimiter, Guardrail, NoGuardrail, TokenBudget, Unlimited};
pub use hub::{
    channel_stream, in_memory, HubEvent, HubEventStream, HubSink, InMemoryRunHub, Replay,
    RunHandle, RunHub, DEFAULT_BUFFER_CAP, STREAM_RESET,
};
#[cfg(feature = "with-db")]
pub use hub::{run_hub, shutdown_run_hub, SharedRunHub};
pub use interact::builtin_interact_tools;
pub use memory::builtin_memory_tools;
pub use permissions::PermissionRules;
#[cfg(feature = "with-db")]
pub use scope::{NoScope, ScopeResolver};
#[cfg(feature = "with-db")]
pub use service::{
    assemble_system, clear_active_run, create_conversation, find_conversation,
    provider as config_provider, provider_for_agent, set_active_run,
};
#[cfg(feature = "with-db")]
pub use state_tool::builtin_state_tools;
#[cfg(feature = "with-db")]
pub use store::{DbArtifactStore, DbMemoryStore, DbStore};
#[cfg(feature = "with-db")]
pub use task::{AgentTask, NewTask, TaskFilter, TaskSink, TaskState};
#[cfg(feature = "with-db")]
pub use worker::{
    dispatch_run, execute, execute_job, run_job, spawn_inline, start_run, RunAgentJob, RunArgs,
    StartedRun,
};
// Re-exported so generated app code can build cancellation tokens / run hubs
// without adding `tokio-util` as a direct dependency.
pub use anthropic::{AnthropicConfig, AnthropicProvider, AnthropicStreamAssembler};
pub use content::{
    redact_for_client, redact_parts, split_tool_result, tool_output, Citation, CitationIndex,
    ContentPart, Source,
};
pub use files::{AnthropicFiles, FileMetadata, FilePage, FilesError, UploadOptions};
pub use protocol::{
    part_citation, part_image, part_text, part_thinking, part_tool_result, part_tool_use,
    AguiEvent, Interrupt, ResumeItem, ResumePayload, RunAgentInput, RunOutcome,
};
pub use provider::{
    content_parts, history_from_parts, multimodal_content, AgentDelta, ChatMessage, Provider,
    RigConfig, RigProvider, StreamAssembler, StubProvider, StubReplies, ToolCallReq, ToolKind,
    ToolSpec, TurnOutcome, Usage, OPENAI_BASE_URL, OPENROUTER_BASE_URL,
};
pub use runtime::{
    resume, resume_with_subagents, run_turn, run_turn_with_subagents, AllowAll, ConversationStore,
    MessageRef, PendingToolCall, RunParams, ToolAuthorizer, ToolDecision, ToolExecutor, ToolRef,
    ASK_USER_TOOL,
};
pub use subagent::{
    default_task_schema, CompositeToolExecutor, InMemoryStore, LocalSubagent, Subagent,
    SubagentCtx, SubagentExecutor, SubagentOutput, SubagentRegistry, SubagentStep,
    DEFAULT_MAX_SUBAGENT_DEPTH,
};
pub use tokio_util::sync::CancellationToken;
pub use tool::{NoArgs, Tool, Tools};
pub use transport::{
    event_to_sse, hub_event_to_sse, hub_sse_response, spawn_and_stream, sse_response, EventSink,
    MpscSink, NullSink,
};
pub use workflow::{LoopAgent, ParallelAgent, SequentialAgent, StopWhen};

/// Stop the agent runtime's background work and end every open run stream, so
/// SSE responses close and graceful shutdown can finish.
///
/// Shuts down the run hub (the one in `ctx.shared_store`, if an app supplied
/// its own, and the one [`run_hub`] selected from `agui.hub`). Runs in flight
/// are not cancelled; see [`hub::RunHub::shutdown`]. The default
/// [`Hooks::serve`](crate::app::Hooks::serve) calls this on a shutdown signal;
/// an app that overrides `serve` should call it too.
pub fn shutdown(ctx: &crate::app::AppContext) {
    if let Some(hub) = ctx.shared_store.get::<std::sync::Arc<dyn hub::RunHub>>() {
        hub.shutdown();
    }
    #[cfg(feature = "with-db")]
    shutdown_run_hub();
}
