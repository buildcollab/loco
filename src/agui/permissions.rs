//! # Permission rules
//!
//! [`PermissionRules`] is a [`ToolAuthorizer`] built from three lists of tool
//! patterns, checked in a fixed order:
//!
//! 1. **deny** — the call is refused. A pattern naming a tool outright (no
//!    wildcard) also *hides* the tool: the model is never offered it.
//! 2. **ask** — the call needs a person's approval, whatever kind of tool it is.
//! 3. **allow** — the call runs without asking, even for a write tool.
//!
//! The first list with a matching pattern decides; a broad deny beats a narrow
//! allow, so adding an allow rule can never open something a deny rule closed.
//! A call no rule matches goes to the fallback authorizer (by default: reads
//! run, writes ask — the runtime's built-in gate).
//!
//! The rules are enforced by the runtime, not by the prompt: nothing the model
//! says, and nothing another agent sends it, changes them.
//!
//! ```rust,ignore
//! fn authorizer(&self, ctx: &AgentCtx<'_>) -> Arc<dyn ToolAuthorizer> {
//!     Arc::new(
//!         PermissionRules::new()
//!             .deny("delete_project")        // never, and not offered
//!             .ask("send_*")                 // every send needs a person
//!             .allow("create_task")          // routine write: no prompt
//!             .or_else(my_tenant_checks),    // everything else
//!     )
//! }
//! ```
//!
//! A pattern is a tool name, or a prefix followed by `*`.

use std::sync::Arc;

use async_trait::async_trait;

use super::provider::{ToolCallReq, ToolKind};
use super::runtime::{AllowAll, ToolAuthorizer, ToolDecision};
use crate::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Pattern(String);

impl Pattern {
    fn matches(&self, tool: &str) -> bool {
        match self.0.strip_suffix('*') {
            Some(prefix) => tool.starts_with(prefix),
            None => self.0 == tool,
        }
    }

    /// Names one tool exactly (no wildcard).
    fn is_exact(&self) -> bool {
        !self.0.ends_with('*')
    }
}

/// See the [module docs](self).
#[derive(Clone)]
pub struct PermissionRules {
    deny: Vec<Pattern>,
    ask: Vec<Pattern>,
    allow: Vec<Pattern>,
    fallback: Arc<dyn ToolAuthorizer>,
}

impl Default for PermissionRules {
    fn default() -> Self {
        Self::new()
    }
}

impl PermissionRules {
    /// No rules: every call goes to the fallback (reads run, writes ask).
    #[must_use]
    pub fn new() -> Self {
        Self {
            deny: Vec::new(),
            ask: Vec::new(),
            allow: Vec::new(),
            fallback: Arc::new(AllowAll),
        }
    }

    /// Refuse calls to tools matching `pattern`. An exact name also hides the
    /// tool from the model.
    #[must_use]
    pub fn deny(mut self, pattern: impl Into<String>) -> Self {
        self.deny.push(Pattern(pattern.into()));
        self
    }

    /// Require a person's approval for calls to tools matching `pattern`.
    #[must_use]
    pub fn ask(mut self, pattern: impl Into<String>) -> Self {
        self.ask.push(Pattern(pattern.into()));
        self
    }

    /// Run calls to tools matching `pattern` without asking, write tools
    /// included.
    #[must_use]
    pub fn allow(mut self, pattern: impl Into<String>) -> Self {
        self.allow.push(Pattern(pattern.into()));
        self
    }

    /// Decide calls no rule matches with `authorizer` (e.g. per-tenant checks).
    #[must_use]
    pub fn or_else(mut self, authorizer: Arc<dyn ToolAuthorizer>) -> Self {
        self.fallback = authorizer;
        self
    }
}

#[async_trait]
impl ToolAuthorizer for PermissionRules {
    async fn authorize(&self, call: &ToolCallReq, kind: ToolKind) -> Result<ToolDecision> {
        let matches = |rules: &[Pattern]| rules.iter().any(|p| p.matches(&call.name));
        if matches(&self.deny) {
            return Ok(ToolDecision::Deny {
                reason: format!("`{}` is not permitted", call.name),
            });
        }
        if matches(&self.ask) {
            return Ok(ToolDecision::RequireApproval {
                reason: "human_approval".to_string(),
            });
        }
        if matches(&self.allow) {
            return Ok(ToolDecision::AllowUnprompted);
        }
        self.fallback.authorize(call, kind).await
    }

    fn hides(&self, tool: &str) -> bool {
        self.deny.iter().any(|p| p.is_exact() && p.matches(tool)) || self.fallback.hides(tool)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn call(name: &str) -> ToolCallReq {
        ToolCallReq {
            id: "c".into(),
            name: name.into(),
            arguments: json!({}),
        }
    }

    async fn decide(rules: &PermissionRules, tool: &str, kind: ToolKind) -> ToolDecision {
        rules.authorize(&call(tool), kind).await.unwrap()
    }

    #[tokio::test]
    async fn the_first_matching_list_decides_deny_then_ask_then_allow() {
        let rules = PermissionRules::new()
            .allow("send_*")
            .ask("send_invoice")
            .deny("send_wire");
        // A deny beats a broader allow, and an ask beats it too.
        assert!(matches!(
            decide(&rules, "send_wire", ToolKind::Write).await,
            ToolDecision::Deny { .. }
        ));
        assert!(matches!(
            decide(&rules, "send_invoice", ToolKind::Write).await,
            ToolDecision::RequireApproval { .. }
        ));
        // An allowed write runs without a prompt.
        assert!(matches!(
            decide(&rules, "send_reminder", ToolKind::Write).await,
            ToolDecision::AllowUnprompted
        ));
        // No rule: the built-in gate decides (Allow = reads run, writes ask).
        assert!(matches!(
            decide(&rules, "list_tasks", ToolKind::Read).await,
            ToolDecision::Allow
        ));
    }

    #[test]
    fn an_exactly_named_denied_tool_is_hidden_from_the_model() {
        let rules = PermissionRules::new()
            .deny("delete_project")
            .deny("admin_*");
        assert!(rules.hides("delete_project"));
        // A wildcard deny blocks at call time but does not hide: the rule may
        // be narrower than the tool.
        assert!(!rules.hides("admin_reset"));
        assert!(!rules.hides("list_tasks"));
    }
}
