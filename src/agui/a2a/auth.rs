//! Who is calling: authentication of A2A requests and the caller's tenancy.
//!
//! [`authenticate`] is the axum middleware mounted over an agent's A2A
//! bindings. It identifies the caller from the request's bearer JWT, resolves
//! their tenancy scope with the app's [`ScopeResolver`], and makes both
//! available to the task store for the duration of the request, so every task
//! read is confined to what the caller may see.

use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use sea_orm::Condition;
use serde_json::Value;

use crate::agui::agent::Principal;
use crate::agui::controller::principal_from_parts;
use crate::agui::scope::ScopeResolver;
use crate::app::AppContext;

/// The authenticated caller of the request being served.
#[derive(Clone)]
pub(crate) struct Caller {
    pub principal: Principal,
    /// The tenancy value to stamp on a conversation the caller opens.
    pub scope: Option<Value>,
    /// The conversations the caller may see (`None` = unscoped).
    pub filter: Option<Condition>,
}

tokio::task_local! {
    static CALLER: Caller;
}

/// The caller of the current request, or `None` outside one (the framework's
/// own background work, which is not confined to a tenant).
pub(crate) fn current() -> Option<Caller> {
    CALLER.try_with(Clone::clone).ok()
}

/// Run `fut` as `caller`.
#[cfg(test)]
pub(crate) async fn as_caller<F: std::future::Future>(caller: Caller, fut: F) -> F::Output {
    CALLER.scope(caller, fut).await
}

#[derive(Clone)]
pub(crate) struct AuthState {
    pub ctx: AppContext,
    pub scope: Arc<dyn ScopeResolver>,
    pub require_auth: bool,
}

/// Authenticate the request and serve it as its caller. Without valid
/// credentials the request is refused with `401` when authentication is
/// required (the default).
pub(crate) async fn authenticate(
    State(state): State<AuthState>,
    req: Request,
    next: Next,
) -> Response {
    let (parts, body) = req.into_parts();
    let principal = principal_from_parts(&parts, &state.ctx);
    if state.require_auth && principal.subject.is_none() {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            "authentication required",
        )
            .into_response();
    }
    let scope = match state.scope.resolve(&state.ctx, &parts, &principal).await {
        Ok(scope) => scope,
        Err(err) => return err.into_response(),
    };
    let filter = scope.as_ref().map(|s| state.scope.filter(s));
    let caller = Caller {
        principal,
        scope,
        filter,
    };
    CALLER
        .scope(caller, next.run(Request::from_parts(parts, body)))
        .await
}

/// The principal behind a set of A2A service parameters (the request's
/// headers, as the bindings hand them to an executor).
pub(crate) fn principal_from_params(
    ctx: &AppContext,
    params: &std::collections::HashMap<String, Vec<String>>,
) -> Principal {
    let mut builder = axum::http::Request::builder();
    for (name, values) in params {
        for value in values {
            builder = builder.header(name.as_str(), value.as_str());
        }
    }
    match builder.body(()) {
        Ok(req) => principal_from_parts(&req.into_parts().0, ctx),
        Err(_) => Principal::default(),
    }
}
