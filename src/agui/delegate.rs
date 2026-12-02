//! # Delegation — a subagent as a run of its own
//!
//! An agent that lists other agents in
//! [`Agent::subagents`](super::agent::Agent::subagents) can hand them work.
//! Each delegate is offered to the model as a tool; calling it starts an
//! ordinary run of the delegate through
//! [`dispatch_run`](super::worker::dispatch_run) and waits for it.
//!
//! What that gives a delegated task, compared with running the delegate inside
//! the caller's process and context ([`LocalSubagent`](super::subagent::LocalSubagent)):
//!
//! - **A fresh context.** The delegate sees its own system prompt and the task
//!   it was handed — one string — not the caller's conversation. Only its
//!   final answer comes back; its tool calls and intermediate text stay out of
//!   the caller's context.
//! - **A record.** The delegate's run has its own task, linked to the caller's
//!   ([`AgentTask::parent`](super::task::AgentTask::parent),
//!   [`task::children`](super::task::children)), and its own conversation, so
//!   what it did can be read afterwards.
//! - **The same guarantees as any run.** It is executed by one node (possibly a
//!   different one, on the worker queue), under its own agent's tools,
//!   authorizer, budget and limits.
//!
//! A delegate that fails, is canceled or is rejected is an **error** to the
//! caller's tool call, never a result. One that pauses for approval pauses the
//! caller too: the interrupt bubbles up, and answering it resumes the delegate.
//! If the caller's tool call is abandoned (the caller was canceled), the
//! delegate is canceled.
//!
//! Delegation is bounded: a run [`MAX_DEPTH`] delegations deep is given no
//! delegates of its own.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sea_orm::{ActiveModelTrait, ColumnTrait, EntityTrait, QueryFilter, Set};
use serde_json::{json, Value};
use uuid::Uuid;

use super::agent::{AgentRegistry, Principal};
use super::entities::conversations;
use super::hub::run_hub;
use super::protocol::{Interrupt, ResumeItem, ResumePayload, RunAgentInput};
use super::provider::Usage;
use super::subagent::{Subagent, SubagentCtx, SubagentOutput, SubagentStep};
use super::task::{self, AgentTask, TaskState};
use super::transport::EventSink;
use super::worker::{dispatch_run, RunArgs};
use crate::app::AppContext;
use crate::{Error, Result};

/// How many delegations deep a run may be and still delegate.
pub const MAX_DEPTH: usize = 3;

/// How long a caller waits for a delegate before giving up on it (and
/// canceling it).
pub const DELEGATE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

/// A registered agent, offered to another agent's run as a delegate.
pub struct TaskSubagent {
    ctx: AppContext,
    registry: Arc<AgentRegistry>,
    /// The delegate's registry name (also the tool's name).
    agent: String,
    description: String,
    /// The delegating run.
    parent_run_id: String,
    principal: Principal,
    scope: Option<Value>,
    /// The delegating run's depth.
    depth: usize,
    timeout: Duration,
}

impl TaskSubagent {
    /// `agent` as a delegate of the run described by `parent`.
    #[must_use]
    pub fn new(
        ctx: &AppContext,
        registry: Arc<AgentRegistry>,
        agent: &str,
        description: &str,
        parent: &RunArgs,
        scope: Option<Value>,
    ) -> Self {
        Self {
            ctx: ctx.clone(),
            registry,
            agent: agent.to_string(),
            description: description.to_string(),
            parent_run_id: parent.run_id.clone(),
            principal: parent.principal.clone(),
            scope,
            depth: parent.depth,
            timeout: DELEGATE_TIMEOUT,
        }
    }

    /// Change how long the caller waits for this delegate.
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    fn args(&self, conversation_pid: &str, input: RunAgentInput) -> RunArgs {
        RunArgs {
            conversation_pid: conversation_pid.to_string(),
            run_id: Uuid::new_v4().to_string(),
            input,
            principal: self.principal.clone(),
            parent_run_id: Some(self.parent_run_id.clone()),
            depth: self.depth + 1,
        }
    }

    /// Dispatch `args` on `conversation` and wait for the run to settle. The
    /// run is canceled if this future is dropped first.
    async fn run_to_settled(
        &self,
        conversation: &conversations::Model,
        args: RunArgs,
    ) -> Result<AgentTask> {
        let run_id = args.run_id.clone();
        dispatch_run(&self.ctx, &self.registry, conversation.id, args).await?;
        let mut guard = CancelOnDrop {
            ctx: self.ctx.clone(),
            run_id: Some(run_id.clone()),
        };
        let settled = task::wait(&self.ctx.db, &run_id, self.timeout).await;
        match settled {
            Ok(task) => {
                guard.run_id = None; // it settled: nothing to cancel
                Ok(task)
            }
            // Timed out: the guard cancels it as it drops.
            Err(err) => Err(err),
        }
    }

    /// Turn a settled delegate run into the step the caller's loop acts on.
    fn step(&self, conversation: &conversations::Model, done: AgentTask) -> Result<SubagentStep> {
        match done.state {
            TaskState::Completed => Ok(SubagentStep::Done(SubagentOutput {
                text: done.result.unwrap_or_default(),
                usage: Usage::default(),
            })),
            TaskState::InputRequired => {
                let interrupt = done
                    .interrupt
                    .as_ref()
                    .and_then(|i| serde_json::from_value::<Interrupt>(i.clone()).ok())
                    .ok_or_else(|| {
                        Error::string("delegate is waiting on input it did not describe")
                    })?;
                Ok(SubagentStep::Interrupted {
                    state: json!({
                        "conversation": conversation.pid.to_string(),
                        "interrupt_id": interrupt.id,
                    }),
                    interrupt,
                })
            }
            // Never hand a failed delegate back as if it had answered.
            state => Err(Error::Message(format!(
                "delegate `{}` ended {state:?}: {}",
                self.agent,
                done.error.unwrap_or_default()
            ))),
        }
    }
}

/// Cancels a delegate run whose caller stopped waiting for it.
struct CancelOnDrop {
    ctx: AppContext,
    run_id: Option<String>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(run_id) = self.run_id.take() {
            let ctx = self.ctx.clone();
            tokio::spawn(async move {
                let _ = task::request_cancel(&ctx.db, &run_id).await;
                let _ = run_hub(&ctx).cancel(&run_id).await;
            });
        }
    }
}

#[async_trait]
impl Subagent for TaskSubagent {
    fn name(&self) -> String {
        self.agent.clone()
    }

    fn description(&self) -> String {
        self.description.clone()
    }

    async fn run(
        &self,
        input: &str,
        ctx: &SubagentCtx,
        sink: &dyn EventSink,
    ) -> Result<SubagentOutput> {
        match self.start(input, ctx, sink).await? {
            SubagentStep::Done(output) => Ok(output),
            SubagentStep::Interrupted { .. } => Err(Error::Message(format!(
                "delegate `{}` needs approval, which this call cannot give",
                self.agent
            ))),
        }
    }

    async fn start(
        &self,
        input: &str,
        _ctx: &SubagentCtx,
        _sink: &dyn EventSink,
    ) -> Result<SubagentStep> {
        // The delegate works in a conversation of its own, in the caller's
        // tenancy scope.
        let conversation = conversations::ActiveModel {
            pid: Set(Uuid::new_v4()),
            agent_id: Set(self.agent.clone()),
            status: Set(Some("idle".to_string())),
            scope: Set(self.scope.clone()),
            ..Default::default()
        }
        .insert(&self.ctx.db)
        .await?;
        let input = RunAgentInput {
            message: Some(input.to_string()),
            ..Default::default()
        };
        let args = self.args(&conversation.pid.to_string(), input);
        let done = self.run_to_settled(&conversation, args).await?;
        self.step(&conversation, done)
    }

    async fn resume_step(
        &self,
        state: Value,
        approved: bool,
        _ctx: &SubagentCtx,
        _sink: &dyn EventSink,
    ) -> Result<SubagentStep> {
        let field = |name: &str| {
            state
                .get(name)
                .and_then(Value::as_str)
                .map(String::from)
                .ok_or_else(|| Error::string("delegate state is incomplete"))
        };
        let pid =
            Uuid::parse_str(&field("conversation")?).map_err(|e| Error::Message(e.to_string()))?;
        let conversation = conversations::Entity::find()
            .filter(conversations::Column::Pid.eq(pid))
            .one(&self.ctx.db)
            .await?
            .ok_or(Error::NotFound)?;
        let input = RunAgentInput {
            resume: vec![ResumeItem {
                interrupt_id: field("interrupt_id")?,
                payload: ResumePayload {
                    approved,
                    input: None,
                },
            }],
            ..Default::default()
        };
        let args = self.args(&conversation.pid.to_string(), input);
        let done = self.run_to_settled(&conversation, args).await?;
        self.step(&conversation, done)
    }
}

#[cfg(all(test, feature = "agui", feature = "with-db"))]
mod tests {
    use sea_orm::EntityTrait;

    use super::*;
    use crate::agui::entities::messages;
    use crate::agui::subagent::null_sink;
    use crate::agui::worker::tests::{agent_app, conversation};

    fn depth() -> SubagentCtx {
        SubagentCtx {
            depth: 1,
            max_depth: MAX_DEPTH,
        }
    }

    /// A delegate of a (pretend) parent run in `scope`.
    async fn delegate(agent: &str) -> (TaskSubagent, AppContext) {
        let (ctx, registry) = agent_app().await;
        let parent = RunArgs {
            run_id: "parent-run".to_string(),
            principal: Principal {
                subject: Some("user-1".to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let scope = Some(json!({ "organization_id": 42 }));
        let sub = TaskSubagent::new(&ctx, registry, agent, "Echoes.", &parent, scope)
            .with_timeout(Duration::from_secs(10));
        (sub, ctx)
    }

    #[tokio::test]
    async fn a_delegate_runs_as_its_own_task_and_returns_only_its_answer() {
        let (sub, ctx) = delegate("echo").await;
        let out = sub
            .run("hello", &depth(), null_sink().as_ref())
            .await
            .unwrap();
        assert!(out.text.starts_with("Hello from"), "{}", out.text);

        // It ran as a run of its own, linked to the caller's...
        let children = task::children(&ctx.db, "parent-run").await.unwrap();
        assert_eq!(children.len(), 1);
        let child = &children[0];
        assert_eq!(child.state, TaskState::Completed);
        assert_eq!(child.agent.as_deref(), Some("echo"));
        assert_eq!(child.parent.as_deref(), Some("parent-run"));
        // ...as the same person, in the same tenancy scope...
        assert_eq!(child.subject.as_deref(), Some("user-1"));
        assert_eq!(child.scope, Some(json!({ "organization_id": 42 })));
        // ...in a conversation of its own, where what it did can be read.
        let transcript = messages::Entity::find().all(&ctx.db).await.unwrap();
        let roles: Vec<&str> = transcript.iter().map(|m| m.role.as_str()).collect();
        assert_eq!(roles, ["user", "assistant"]);
        assert_eq!(transcript[0].content.as_deref(), Some("hello"));
    }

    #[tokio::test]
    async fn a_failed_delegate_is_an_error_not_an_answer() {
        // The delegate names an agent the registry does not have, so its run
        // cannot start.
        let (sub, ctx) = delegate("ghost").await;
        let err = sub
            .run("hello", &depth(), null_sink().as_ref())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("ghost"), "{err}");
        let children = task::children(&ctx.db, "parent-run").await.unwrap();
        assert_eq!(children[0].state, TaskState::Failed);
    }

    #[tokio::test]
    async fn a_delegates_approval_gate_pauses_the_caller_and_resumes() {
        let (sub, ctx) = delegate("echo").await;
        // A write intent makes the stub call a tool that needs approval.
        let step = sub
            .start("create a note", &depth(), null_sink().as_ref())
            .await
            .unwrap();
        let SubagentStep::Interrupted { interrupt, state } = step else {
            panic!("expected the delegate to pause for approval");
        };
        assert!(!interrupt.id.is_empty());
        // Called where nobody can approve, the pause is an error.
        let err = sub
            .run("create another note", &depth(), null_sink().as_ref())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("approval"), "{err}");

        // Answering it resumes the delegate in its own conversation.
        let step = sub
            .resume_step(state, false, &depth(), null_sink().as_ref())
            .await
            .unwrap();
        assert!(matches!(step, SubagentStep::Done(_)));
        let children = task::children(&ctx.db, "parent-run").await.unwrap();
        // The paused run, the abandoned second one, and the run that resumed.
        assert!(children
            .iter()
            .all(|c| c.parent.as_deref() == Some("parent-run")));
        assert!(children.iter().any(|c| c.resumed_by.is_some()));
    }

    #[tokio::test]
    async fn a_caller_that_stops_waiting_cancels_its_delegate() {
        let (ctx, registry) = agent_app().await;
        let conv = conversation(&ctx, "echo").await;
        let sub = TaskSubagent::new(
            &ctx,
            registry,
            "echo",
            "Echoes.",
            &RunArgs {
                run_id: "parent-run".to_string(),
                ..Default::default()
            },
            None,
        );
        // A run of the delegate that is still open when the caller gives up.
        task::submit(
            &ctx.db,
            task::NewTask {
                run_id: "child".into(),
                conversation_id: Some(conv.id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        task::claim(&ctx.db, "child").await.unwrap();
        drop(CancelOnDrop {
            ctx: sub.ctx.clone(),
            run_id: Some("child".to_string()),
        });
        for _ in 0..100 {
            let child = task::get(&ctx.db, "child").await.unwrap().unwrap();
            if child.cancel_requested {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("the delegate was not asked to stop");
    }
}
