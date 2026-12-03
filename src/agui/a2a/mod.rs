//! # A2A — the Agent2Agent protocol for `agui` agents
//!
//! Exposes the agents in an [`AgentRegistry`] to other agents and A2A clients
//! over the [A2A protocol](https://a2a-protocol.org) (v1.0), and lets a run
//! call remote A2A agents. Built on the
//! [a2a-rs](https://github.com/a2aproject/a2a-rs) crates, which supply the
//! protocol types, the JSON-RPC and HTTP+JSON bindings, the request handler's
//! protocol rules, the agent-card endpoint and push delivery.
//!
//! Enable with the `a2a` cargo feature.
//!
//! ## Serving agents
//!
//! [`router`] builds an axum router with one A2A interface per agent, to merge
//! into the app in `Hooks::after_routes`:
//!
//! ```rust,ignore
//! async fn after_routes(router: AxumRouter, ctx: &AppContext) -> Result<AxumRouter> {
//!     let a2a = loco_rs::agui::a2a::router(
//!         ctx,
//!         Arc::new(crate::agents::registry()),
//!         A2aOptions::new("https://app.example.com").scope(Arc::new(crate::agents::MyScope)),
//!     );
//!     Ok(router.merge(a2a))
//! }
//! ```
//!
//! For an agent named `support` that serves, under `/a2a/support`:
//!
//! | Path                              | What                                    |
//! |-----------------------------------|-----------------------------------------|
//! | `/.well-known/agent-card.json`    | the agent card (public)                 |
//! | `/jsonrpc`                        | the JSON-RPC 2.0 binding                |
//! | `/message:send`, `/tasks/...`     | the HTTP+JSON binding                   |
//!
//! ## How it maps
//!
//! | A2A              | Here                                                        |
//! |------------------|-------------------------------------------------------------|
//! | context          | a conversation (its `pid` is the `contextId`)               |
//! | task             | a [task record](crate::agui::task) and the runs that share its `task_id` |
//! | message          | a run's input; an answer to a paused task resumes it        |
//! | artifact         | the streamed answer (`response`) and the task's artifacts   |
//! | task state       | the task record's state                                     |
//!
//! A message starts an ordinary run through
//! [`dispatch_run`](crate::agui::worker::dispatch_run), so everything that
//! holds for a run holds for an A2A task: it runs inline or on the worker
//! queue per `agui.execution`, is executed by one node, survives the request
//! that started it, and is cancellable. Task state is read from the task
//! record, so `GetTask` and `ListTasks` are correct on every node; with a
//! DB-backed `agui.hub`, so is `SubscribeToTask`.
//!
//! ## Access
//!
//! Requests must carry a bearer JWT (the app's own; see `auth.jwt`) unless
//! [`A2aOptions::allow_anonymous`] is set. The mounted
//! [`ScopeResolver`] confines each caller to their tenant's contexts and
//! tasks; a task outside it is reported as not found.
//!
//! ## Limits
//!
//! - A context runs one task at a time. A message that would start a second
//!   concurrent task in a context is answered with a task in `rejected`.
//! - A task that is working takes no further messages; one waiting on input
//!   takes the answer.
//! - Push notifications report a task starting and settling, not each chunk of
//!   its answer; they are sent by the node executing the run (see [`push`]).
//!   Each webhook is tried once per notification.
//! - `auth-required` is never used: agents authenticate with the request.
//! - Raw (inline bytes) parts are accepted only as text or JSON; send files
//!   and images by URL.
//!
//! ## Calling other agents
//!
//! See [`A2aSubagent`].

use std::sync::Arc;

use a2a_server::agent_card::agent_card_router;
use a2a_server::jsonrpc::jsonrpc_router;
use a2a_server::rest::rest_router;
use a2a_server::{DefaultRequestHandler, StaticAgentCard};

use crate::agui::agent::AgentRegistry;
use crate::agui::scope::{NoScope, ScopeResolver};
use crate::app::AppContext;

mod auth;
pub mod card;
pub mod client;
pub mod executor;
pub mod handler;
pub mod push;
pub mod store;
#[cfg(test)]
mod tests;
mod translate;
mod view;

pub use card::agent_card;
pub use client::A2aSubagent;
pub use executor::A2aExecutor;
pub use handler::A2aHandler;
pub use push::DbPushConfigStore;
pub use store::A2aTaskStore;

/// How the A2A interfaces are mounted and what their cards say.
#[derive(Clone)]
pub struct A2aOptions {
    /// The externally reachable origin of this app (e.g.
    /// `https://app.example.com`), used for the URLs on agent cards.
    pub public_url: String,
    /// Path the interfaces are mounted under. Default `a2a` → `/a2a/{agent}`.
    pub base_path: String,
    /// Refuse requests without a valid bearer JWT. Default `true`.
    pub require_auth: bool,
    /// Offer push notifications (webhooks). Default `true`.
    pub push_notifications: bool,
    /// The version reported on agent cards. Default: this crate's version.
    pub version: String,
    /// The organization and its URL reported on agent cards, if any.
    pub provider: Option<(String, String)>,
    /// Confines callers to their tenant. Default [`NoScope`] (no tenancy).
    pub scope: Arc<dyn ScopeResolver>,
    /// Also serve this agent's card at the origin's own
    /// `/.well-known/agent-card.json`, for clients that discover by domain.
    pub default_agent: Option<String>,
    /// Tell callers which tools the agent uses as it works. Default `false`:
    /// to another agent this one is opaque — it sees the task's state, its
    /// answer and its artifacts, not how the work was done.
    pub tool_activity: bool,
}

impl A2aOptions {
    /// Options for an app reachable at `public_url`, with the defaults above.
    #[must_use]
    pub fn new(public_url: impl Into<String>) -> Self {
        Self {
            public_url: public_url.into().trim_end_matches('/').to_string(),
            base_path: "a2a".to_string(),
            require_auth: true,
            push_notifications: true,
            version: env!("CARGO_PKG_VERSION").to_string(),
            provider: None,
            scope: Arc::new(NoScope),
            default_agent: None,
            tool_activity: false,
        }
    }

    /// Report each tool call to callers as a status message (with a
    /// `toolCall` metadata entry). Off by default.
    #[must_use]
    pub const fn show_tool_activity(mut self) -> Self {
        self.tool_activity = true;
        self
    }

    /// Tenant callers with `scope`.
    #[must_use]
    pub fn scope(mut self, scope: Arc<dyn ScopeResolver>) -> Self {
        self.scope = scope;
        self
    }

    /// Accept requests without credentials. The agents are then open to
    /// anyone who can reach them; cards advertise no security scheme.
    #[must_use]
    pub const fn allow_anonymous(mut self) -> Self {
        self.require_auth = false;
        self
    }

    /// Do not offer push notifications.
    #[must_use]
    pub const fn without_push_notifications(mut self) -> Self {
        self.push_notifications = false;
        self
    }

    /// Serve `agent`'s card at the origin's well-known path too.
    #[must_use]
    pub fn default_agent(mut self, agent: impl Into<String>) -> Self {
        self.default_agent = Some(agent.into());
        self
    }

    /// The A2A root URL of `agent`.
    #[must_use]
    pub fn agent_url(&self, agent: &str) -> String {
        format!(
            "{}/{}/{agent}",
            self.public_url,
            self.base_path.trim_matches('/')
        )
    }
}

/// The request handler for one agent's A2A interface: a2a-rs's default
/// handler over this framework's executor, task store and push store.
#[must_use]
pub fn handler(
    ctx: &AppContext,
    registry: &Arc<AgentRegistry>,
    agent: &str,
    opts: &A2aOptions,
) -> A2aHandler {
    let store = A2aTaskStore::new(ctx, agent);
    let card = registry
        .get(agent)
        .map(|a| agent_card(a.as_ref(), &opts.agent_url(agent), opts));
    let mut inner = DefaultRequestHandler::new(
        A2aExecutor::new(ctx, registry.clone()).with_tool_activity(opts.tool_activity),
        store.clone(),
    );
    // The handler manages push configurations but is given nothing to deliver
    // to: delivery belongs to the run's lifecycle (see `push`).
    let push = opts
        .push_notifications
        .then(|| DbPushConfigStore::new(ctx.db.clone()));
    if let Some(push) = &push {
        inner = inner.with_push_config_store(push::ManagedOnly(push.clone()));
    }
    if let Some(card) = card {
        inner = inner.with_capabilities(card.capabilities);
    }
    A2aHandler::new(inner, store, ctx.clone(), push, opts.tool_activity)
}

/// An axum router serving every agent in `registry` over A2A. Merge it into
/// the app's router (see the [module docs](self)).
pub fn router(ctx: &AppContext, registry: Arc<AgentRegistry>, opts: A2aOptions) -> axum::Router {
    let auth_state = auth::AuthState {
        ctx: ctx.clone(),
        scope: opts.scope.clone(),
        require_auth: opts.require_auth,
    };
    let mut router = axum::Router::new();
    for agent in registry.all() {
        let name = agent.name().to_string();
        let handler = Arc::new(handler(ctx, &registry, &name, &opts));
        let card = Arc::new(StaticAgentCard::new(agent_card(
            agent.as_ref(),
            &opts.agent_url(&name),
            &opts,
        )));
        let bindings = rest_router(handler.clone())
            .nest("/jsonrpc", jsonrpc_router(handler))
            .layer(axum::middleware::from_fn_with_state(
                auth_state.clone(),
                auth::authenticate,
            ));
        let mount = format!("/{}/{name}", opts.base_path.trim_matches('/'));
        router = router.nest(&mount, bindings.merge(agent_card_router(card.clone())));
        if opts.default_agent.as_deref() == Some(name.as_str()) {
            router = router.merge(agent_card_router(card));
        }
    }
    router
}
