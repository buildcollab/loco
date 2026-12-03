//! # Agents, a registry, and lifecycle hooks
//!
//! Higher-level, app-facing scaffolding on top of the generic run-loop. An
//! [`Agent`] bundles everything the controller needs to drive one assistant:
//! its identity (the declared **name is its id**), model, system-prompt
//! assembly, typed [`Tools`], lifecycle [`AgentHooks`], and per-call
//! authorization. Register agents in an [`AgentRegistry`] and resolve them by
//! id.
//!
//! Hooks mirror the OpenAI Agents SDK `RunHooks`/`AgentHooks`: observation and
//! side-effect insertion points around the run, each LLM turn, and each tool
//! call. They are **not** the security seam — [`ToolAuthorizer`] still decides
//! whether a call may run (and runs first); [`AgentHooks::before_tool`] fires
//! only after a call is authorized.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use serde_json::Value;

use crate::agui::context::{Embedder, NoEmbedder, NoTokens, TokenResolver};
use crate::agui::guardrail::{BudgetLimiter, Guardrail, NoGuardrail, Unlimited};
use crate::agui::provider::{ToolCallReq, TurnOutcome};
use crate::agui::runtime::{AllowAll, ToolAuthorizer};
use crate::agui::tool::Tools;
use crate::app::AppContext;
use crate::{Error, Result};

/// The authenticated principal driving a run, captured request-side and handed
/// to prompt assembly / authorization. Kept minimal and app-agnostic.
///
/// Serializable so it can be carried on a durable
/// [worker job](crate::agui::worker) payload when a run is enqueued.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct Principal {
    /// The authenticated subject — the JWT `pid` (loco's user public id) when
    /// extracted from a bearer token, else `None` (anonymous). This is the one
    /// identity field lifted out of `claims` so an app can attribute a run to a
    /// user without re-parsing the token or duplicating it into a custom claim.
    #[serde(default)]
    pub subject: Option<String>,
    /// Scopes/permissions the caller holds (e.g. from a JWT `scopes` claim).
    pub scopes: Vec<String>,
    /// Raw claims / app-defined context for richer policies.
    pub claims: Value,
}

impl Principal {
    /// Whether the principal holds `scope`.
    #[must_use]
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == scope)
    }
}

/// Request-scoped context handed to an [`Agent`] for prompt assembly and
/// authorization. Carries the app context (for DB access), the conversation
/// thread id, its mode, and the principal.
pub struct AgentCtx<'a> {
    /// The application context (DB, config, cable, ...).
    pub app: &'a AppContext,
    /// Public id of the conversation (AG-UI `thread_id`).
    pub thread_id: String,
    /// Numeric id of the conversation (for store/artifact scoping).
    pub conversation_id: i64,
    /// Selected conversation mode, if any.
    pub mode: Option<String>,
    /// The authenticated caller.
    pub principal: Principal,
    /// The persisted tenancy value (org/project/...), read from the conversation
    /// row. `None` when the conversation is unscoped. Threaded into the
    /// [`ToolContext`](crate::agui::context::ToolContext) for scoping/billing.
    pub scope: Option<serde_json::Value>,
    /// App-defined custom dependencies, built by [`Agent::extensions`] on the
    /// executing node and forwarded onto the
    /// [`ToolContext`](crate::agui::context::ToolContext). Downcast with
    /// [`ToolContext::ext`](crate::agui::context::ToolContext::ext).
    pub extensions: Arc<dyn std::any::Any + Send + Sync>,
}

/// Lightweight, app-agnostic context passed to [`AgentHooks`] from inside the
/// run-loop. Hooks that need heavier dependencies (DB, user) capture them at
/// construction — the same injection pattern as [`ToolAuthorizer`] and
/// [`ConversationStore`](crate::agui::runtime::ConversationStore).
#[derive(Debug, Clone)]
pub struct RunCtx {
    /// The run id (AG-UI `run_id`).
    pub run_id: String,
    /// The conversation id (AG-UI `thread_id`).
    pub thread_id: String,
    /// The agent id (== [`Agent::name`]).
    pub agent: String,
    /// The model driving this run.
    pub model: String,
}

/// Something an agent can do, as advertised to other agents and clients (e.g.
/// on an A2A agent card). Purely descriptive: it does not change how the agent
/// runs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Skill {
    /// Stable identifier, unique within the agent.
    pub id: String,
    /// Human-readable name.
    pub name: String,
    /// What the skill does and when to use it.
    pub description: String,
    /// Keywords for discovery. At least one.
    pub tags: Vec<String>,
    /// Example prompts.
    pub examples: Vec<String>,
}

/// Lifecycle callbacks around a run. Every method defaults to a no-op, so
/// implementors override only what they need.
///
/// Firing order within a run:
/// `on_run_start` → (`before_message` → `after_message`, with
/// `before_tool`/`after_tool` around each executed tool call in between)* →
/// `on_run_end`. `on_error` fires if the run terminates with an error.
#[async_trait]
pub trait AgentHooks: Send + Sync {
    /// Before the run's first LLM turn.
    async fn on_run_start(&self, _ctx: &RunCtx) -> Result<()> {
        Ok(())
    }
    /// After the run reaches a terminal (non-interrupt) state.
    async fn on_run_end(&self, _ctx: &RunCtx) -> Result<()> {
        Ok(())
    }
    /// Before each LLM turn (provider streaming round).
    async fn before_message(&self, _ctx: &RunCtx) -> Result<()> {
        Ok(())
    }
    /// After each LLM turn, with the assembled outcome.
    async fn after_message(&self, _ctx: &RunCtx, _outcome: &TurnOutcome) -> Result<()> {
        Ok(())
    }
    /// Immediately before an (authorized) tool call executes.
    async fn before_tool(&self, _ctx: &RunCtx, _call: &ToolCallReq) -> Result<()> {
        Ok(())
    }
    /// Immediately after a tool call returns its result.
    async fn after_tool(&self, _ctx: &RunCtx, _call: &ToolCallReq, _result: &Value) -> Result<()> {
        Ok(())
    }
    /// The run failed. Advisory only — the loop has already surfaced `RUN_ERROR`.
    async fn on_error(&self, _ctx: &RunCtx, _err: &Error) {}
}

/// A ready-made ReAct-style planning instruction for [`Agent::planner`]: reason
/// about the goal and the data to gather before acting, using tools to fill gaps.
#[must_use]
pub fn react_planner() -> String {
    "Before answering, briefly plan: restate the goal, list what information you \
     need and which tools/sources can provide it, then gather it step by step \
     (calling tools as needed) before writing your final answer."
        .to_string()
}

/// A no-op [`AgentHooks`] — the default when an agent declares none.
pub struct NoopHooks;

#[async_trait]
impl AgentHooks for NoopHooks {}

/// A code-declared agent. The declared [`name`](Agent::name) is the agent's id
/// — it is stored on the conversation and used to resolve the agent from the
/// [`AgentRegistry`].
#[async_trait]
pub trait Agent: Send + Sync {
    /// Stable id / registry key for this agent.
    fn name(&self) -> &str;

    /// Human-readable description (surfaced when listing agents).
    fn description(&self) -> &str {
        ""
    }

    /// Whether `answerer` may answer an interrupt (approve or deny a tool call,
    /// or reply to a question) of a run that `starter` started. The default
    /// lets only the person who started the run answer it — a run nobody
    /// identifiable started (a headless job) can be answered by anyone who can
    /// reach it.
    ///
    /// An approval is consent to act on someone's behalf, so it is tied to a
    /// person here rather than to whoever can send a message: another user, or
    /// another agent talking to this one, cannot approve its writes. Override
    /// to widen it (say, to a project's managers).
    fn may_answer(&self, starter: Option<&str>, answerer: &Principal) -> bool {
        match starter {
            Some(starter) => answerer.subject.as_deref() == Some(starter),
            None => true,
        }
    }

    /// The other registered agents this agent may delegate to, by name. Each
    /// becomes a tool the model can call with a task; the delegate then runs as
    /// a run of its own — a fresh context, its own tools and limits, its own
    /// task record linked to this one — and only its final answer comes back.
    /// Defaults to none.
    fn subagents(&self, _ctx: &AgentCtx<'_>) -> Vec<String> {
        Vec::new()
    }

    /// The skills this agent advertises. Defaults to a single skill built from
    /// its [`name`](Agent::name) and [`description`](Agent::description).
    fn skills(&self) -> Vec<Skill> {
        vec![Skill {
            id: self.name().to_string(),
            name: self.name().to_string(),
            description: self.description().to_string(),
            tags: vec![self.name().to_string()],
            examples: Vec::new(),
        }]
    }

    /// Default model id for this agent (config may override).
    fn model(&self) -> String;

    /// Assemble the system prompt for a run.
    ///
    /// # Errors
    /// Propagates any error while gathering prompt material (e.g. DB reads).
    async fn system_prompt(&self, ctx: &AgentCtx<'_>) -> Result<String>;

    /// An optional JSON Schema constraining the model's final answer (structured
    /// output). When set, the run sends it as the provider `response_format`, so
    /// the agent returns a validated JSON object — ideal for report generation.
    fn response_schema(&self, _ctx: &AgentCtx<'_>) -> Option<serde_json::Value> {
        None
    }

    /// [`response_schema`](Agent::response_schema) as JSON text, sent to the
    /// model as written. Override this one instead when the order of the
    /// schema's properties matters: models tend to write an answer's fields in
    /// the order the schema lists them, and a `serde_json::Value` sorts its
    /// keys. Defaults to `response_schema`, serialized.
    fn response_schema_text(&self, ctx: &AgentCtx<'_>) -> Option<String> {
        self.response_schema(ctx).map(|schema| schema.to_string())
    }

    /// Extra top-level fields sent with each of this agent's model requests,
    /// as a JSON object — sampling (`{"temperature": 0}`) or provider options
    /// (OpenRouter `plugins`). Fields the runtime sets itself (`model`,
    /// `messages`, `tools`, `response_format`, streaming) are not overridden.
    /// Defaults to none.
    fn extra_body(&self, _ctx: &AgentCtx<'_>) -> Option<serde_json::Value> {
        None
    }

    /// An optional planning instruction appended to the system prompt — e.g. a
    /// ReAct "think step by step, then act" directive that makes multi-step data
    /// collation more reliable. Returns `None` (no planner) by default;
    /// [`react_planner`] is a ready-made instruction.
    fn planner(&self, _ctx: &AgentCtx<'_>) -> Option<String> {
        None
    }

    /// The typed tools this agent exposes.
    fn tools(&self) -> Tools;

    /// Lifecycle hooks for this agent (defaults to no-op).
    fn hooks(&self) -> Arc<dyn AgentHooks> {
        Arc::new(NoopHooks)
    }

    /// Per-call authorization policy (defaults to allow-all; the built-in
    /// write/approval gate still applies).
    fn authorizer(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn ToolAuthorizer> {
        Arc::new(AllowAll)
    }

    /// The token resolver this agent's tools use to obtain access tokens for
    /// external services (defaults to [`NoTokens`]). Built on the executing node
    /// from `ctx` so long-running / worker runs mint fresh tokens rather than
    /// replaying a captured (expired) one.
    fn token_resolver(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn TokenResolver> {
        Arc::new(NoTokens)
    }

    /// The embedder backing this agent's long-term memory search (defaults to
    /// [`NoEmbedder`], i.e. lexical ranking). Return an embedder that calls your
    /// embedding model to enable semantic (cosine) retrieval.
    fn embedder(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn Embedder> {
        Arc::new(NoEmbedder)
    }

    /// The guardrail applied around each turn — inspect/rewrite the model input
    /// and output, or block the run (defaults to a no-op [`NoGuardrail`]).
    fn guardrail(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn Guardrail> {
        Arc::new(NoGuardrail)
    }

    /// The per-turn budget limiter (defaults to [`Unlimited`]). Cap spend per
    /// tenant/run using the run's scope + accumulated usage.
    fn budget(&self, _ctx: &AgentCtx<'_>) -> Arc<dyn BudgetLimiter> {
        Arc::new(Unlimited)
    }

    /// App-defined custom dependencies to place on the run's
    /// [`ToolContext`](crate::agui::context::ToolContext). Return your own deps
    /// struct as `Arc<dyn Any + Send + Sync>`; tools recover it with
    /// [`ToolContext::ext`](crate::agui::context::ToolContext::ext). Defaults to
    /// an empty unit. Built on the executing node, so it is multi-node safe (no
    /// value crosses a serialized job payload).
    fn extensions(
        &self,
        _app: &AppContext,
        _principal: &Principal,
    ) -> Arc<dyn std::any::Any + Send + Sync> {
        Arc::new(())
    }
}

/// A registry mapping agent id → [`Agent`]. Built once at startup and shared.
#[derive(Default, Clone)]
pub struct AgentRegistry {
    agents: HashMap<String, Arc<dyn Agent>>,
}

impl AgentRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an agent under its [`name`](Agent::name).
    pub fn register<A: Agent + 'static>(&mut self, agent: A) -> &mut Self {
        self.agents
            .insert(agent.name().to_string(), Arc::new(agent));
        self
    }

    /// Resolve an agent by id.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn Agent>> {
        self.agents.get(name).cloned()
    }

    /// All registered agent ids.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.agents.keys().cloned().collect()
    }

    /// All registered agents.
    #[must_use]
    pub fn all(&self) -> Vec<Arc<dyn Agent>> {
        self.agents.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::Principal;
    use serde_json::json;

    #[test]
    fn principal_subject_roundtrips_and_defaults() {
        // A durable worker-job payload enqueued before `subject` existed omits
        // the field; `#[serde(default)]` must still decode it (as `None`) so
        // in-flight jobs survive the upgrade.
        let legacy: Principal =
            serde_json::from_value(json!({ "scopes": ["a"], "claims": {} })).unwrap();
        assert_eq!(legacy.subject, None);
        assert_eq!(legacy.scopes, vec!["a".to_string()]);

        let p = Principal {
            subject: Some("user-1".to_string()),
            scopes: vec![],
            claims: json!({}),
        };
        let back: Principal = serde_json::from_value(serde_json::to_value(&p).unwrap()).unwrap();
        assert_eq!(back.subject.as_deref(), Some("user-1"));
    }
}
