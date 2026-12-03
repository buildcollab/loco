//! The A2A [`TaskStore`], as a view over the framework's task records.
//!
//! a2a-rs's request handler persists the tasks it tracks through a
//! [`TaskStore`]. Here that store does not keep its own copy: a task *is* a
//! run's task record, which the executing node keeps current whichever node
//! took the request. So:
//!
//! - [`create`](TaskStore::create) opens the context (conversation) if needed
//!   and the task record;
//! - [`update`](TaskStore::update) stores nothing — the state the handler
//!   would write is already being recorded from the run's own events;
//! - [`get`](TaskStore::get) / [`list`](TaskStore::list) read the records,
//!   confined to what the request's caller may see.

use a2a::{A2AError, ListTasksRequest, ListTasksResponse, Task, TaskState as A2aState};
use a2a_server::task_store::TaskVersion;
use a2a_server::TaskStore;
use async_trait::async_trait;
use sea_orm::sea_query::Query;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, EntityTrait, PaginatorTrait, QueryFilter, QueryOrder,
    QuerySelect, Set,
};
use uuid::Uuid;

use super::auth::{self, Caller};
use super::view;
use crate::agui::entities::{agent_runs, conversations};
use crate::agui::hub::run_hub;
use crate::agui::task::{self, NewTask};
use crate::app::AppContext;

/// Log a server-side failure and return the generic error a client may see.
pub(crate) fn internal(err: impl std::fmt::Display) -> A2AError {
    tracing::error!(target: "loco_rs::agui::a2a", error = %err, "internal error");
    A2AError::internal("Internal error")
}

/// The task store for one agent's A2A interface.
#[derive(Clone)]
pub struct A2aTaskStore {
    ctx: AppContext,
    agent: String,
}

impl A2aTaskStore {
    /// A store over `agent`'s tasks.
    #[must_use]
    pub fn new(ctx: &AppContext, agent: impl Into<String>) -> Self {
        Self {
            ctx: ctx.clone(),
            agent: agent.into(),
        }
    }

    /// This agent's conversations the caller may see.
    fn visible_conversations(&self, caller: Option<&Caller>) -> Condition {
        let mut cond = Condition::all().add(conversations::Column::AgentId.eq(self.agent.clone()));
        if let Some(filter) = caller.and_then(|c| c.filter.clone()) {
            cond = cond.add(filter);
        }
        cond
    }

    /// The conversation a context id names, if it is this agent's and the
    /// caller may see it.
    async fn context(
        &self,
        context_id: &str,
        caller: Option<&Caller>,
    ) -> Result<Option<conversations::Model>, A2AError> {
        let Ok(pid) = Uuid::parse_str(context_id) else {
            return Ok(None);
        };
        conversations::Entity::find()
            .filter(conversations::Column::Pid.eq(pid))
            .filter(self.visible_conversations(caller))
            .one(&self.ctx.db)
            .await
            .map_err(internal)
    }

    /// The current run of a task, if the task is this agent's and visible.
    async fn visible_head(&self, task_id: &str) -> Result<Option<agent_runs::Model>, A2AError> {
        let caller = auth::current();
        let Some(head) = view::head(&self.ctx.db, task_id).await.map_err(internal)? else {
            return Ok(None);
        };
        let Some(conversation_id) = head.conversation_id else {
            return Ok(None);
        };
        let visible = conversations::Entity::find()
            .filter(conversations::Column::Id.eq(conversation_id))
            .filter(self.visible_conversations(caller.as_ref()))
            .one(&self.ctx.db)
            .await
            .map_err(internal)?;
        Ok(visible.map(|_| head))
    }

    /// Whether the caller may see `task_id`.
    pub(crate) async fn is_visible(&self, task_id: &str) -> Result<bool, A2AError> {
        Ok(self.visible_head(task_id).await?.is_some())
    }
}

/// A page cursor: the status timestamp (microseconds) and row id of the last
/// task on the previous page.
fn parse_token(token: &str) -> Option<(chrono::DateTime<chrono::FixedOffset>, i32)> {
    let (micros, id) = token.split_once('-')?;
    let at = chrono::DateTime::from_timestamp_micros(micros.parse().ok()?)?;
    Some((at.fixed_offset(), id.parse().ok()?))
}

fn token_for(row: &agent_runs::Model) -> String {
    let at = row.status_at.or(row.finished_at).unwrap_or(row.created_at);
    format!("{}-{}", at.timestamp_micros(), row.id)
}

#[async_trait]
impl TaskStore for A2aTaskStore {
    async fn create(&self, task: Task) -> Result<TaskVersion, A2AError> {
        let caller = auth::current();
        let pid = Uuid::parse_str(&task.context_id)
            .map_err(|_| A2AError::invalid_params("contextId must be a UUID"))?;
        let db = &self.ctx.db;
        let conversation = match conversations::Entity::find()
            .filter(conversations::Column::Pid.eq(pid))
            .one(db)
            .await
            .map_err(internal)?
        {
            // An existing context must be this agent's and the caller's own.
            Some(_) => self
                .context(&task.context_id, caller.as_ref())
                .await?
                .ok_or_else(|| A2AError::invalid_params("contextId is not available"))?,
            None => conversations::ActiveModel {
                pid: Set(pid),
                agent_id: Set(self.agent.clone()),
                status: Set(Some("idle".to_string())),
                scope: Set(caller.as_ref().and_then(|c| c.scope.clone())),
                ..Default::default()
            }
            .insert(db)
            .await
            .map_err(internal)?,
        };
        task::submit(
            db,
            NewTask {
                run_id: task.id,
                conversation_id: Some(conversation.id),
                agent: Some(self.agent.clone()),
                scope: conversation.scope,
                subject: caller.and_then(|c| c.principal.subject),
                resumes: false,
                parent: None,
            },
        )
        .await
        .map_err(internal)?;
        Ok(1)
    }

    async fn update(&self, _task: Task) -> Result<TaskVersion, A2AError> {
        Ok(1)
    }

    async fn get(&self, task_id: &str) -> Result<Option<Task>, A2AError> {
        let Some(head) = self.visible_head(task_id).await? else {
            return Ok(None);
        };
        Ok(view::build(&self.ctx.db, vec![head])
            .await
            .map_err(internal)?
            .pop())
    }

    async fn list(&self, req: &ListTasksRequest) -> Result<ListTasksResponse, A2AError> {
        let caller = auth::current();
        let db = &self.ctx.db;
        let page_size = a2a_server::pagination::resolve_page_size(req.page_size);
        let empty = || ListTasksResponse {
            tasks: Vec::new(),
            next_page_token: String::new(),
            page_size: i32::try_from(page_size).unwrap_or(i32::MAX),
            total_size: 0,
        };

        // Each task once — its current run — and only in conversations the
        // caller may see.
        let mut filter = Condition::all()
            .add(agent_runs::Column::AgentId.eq(self.agent.clone()))
            .add(agent_runs::Column::ResumedBy.is_null())
            .add(
                agent_runs::Column::ConversationId.in_subquery(
                    Query::select()
                        .column(conversations::Column::Id)
                        .from(conversations::Entity)
                        .cond_where(self.visible_conversations(caller.as_ref()))
                        .to_owned(),
                ),
            );
        if let Some(context_id) = &req.context_id {
            match self.context(context_id, caller.as_ref()).await? {
                Some(conversation) => {
                    filter = filter.add(agent_runs::Column::ConversationId.eq(conversation.id));
                }
                None => return Ok(empty()),
            }
        }
        if let Some(state) = req.status.as_ref().filter(|s| **s != A2aState::Unspecified) {
            let statuses = view::stored_statuses(state);
            if statuses.is_empty() {
                return Ok(empty());
            }
            filter = filter.add(agent_runs::Column::Status.is_in(statuses));
        }
        if let Some(after) = req.status_timestamp_after {
            filter = filter.add(agent_runs::Column::StatusAt.gte(after.fixed_offset()));
        }

        let total = agent_runs::Entity::find()
            .filter(filter.clone())
            .count(db)
            .await
            .map_err(internal)?;

        let mut page = filter;
        if let Some(token) = req.page_token.as_deref().filter(|t| !t.is_empty()) {
            let (at, id) =
                parse_token(token).ok_or_else(|| A2AError::invalid_params("invalid pageToken"))?;
            page = page.add(
                Condition::any()
                    .add(agent_runs::Column::StatusAt.lt(at))
                    .add(
                        Condition::all()
                            .add(agent_runs::Column::StatusAt.eq(at))
                            .add(agent_runs::Column::Id.lt(id)),
                    ),
            );
        }
        let mut rows = agent_runs::Entity::find()
            .filter(page)
            .order_by_desc(agent_runs::Column::StatusAt)
            .order_by_desc(agent_runs::Column::Id)
            .limit(page_size as u64 + 1)
            .all(db)
            .await
            .map_err(internal)?;
        let more = rows.len() > page_size;
        rows.truncate(page_size);
        let next_page_token = match rows.last() {
            Some(last) if more => token_for(last),
            _ => String::new(),
        };
        let order: Vec<String> = rows.iter().map(view::task_id_of).collect();
        let mut tasks = view::build(db, rows).await.map_err(internal)?;
        tasks.sort_by_key(|t| order.iter().position(|id| *id == t.id));
        Ok(ListTasksResponse {
            tasks,
            next_page_token,
            page_size: i32::try_from(page_size).unwrap_or(i32::MAX),
            total_size: i32::try_from(total).unwrap_or(i32::MAX),
        })
    }

    async fn begin_cancel(&self, task_id: &str) -> Result<Task, A2AError> {
        let head = self
            .visible_head(task_id)
            .await?
            .ok_or_else(|| A2AError::task_not_found(task_id))?;
        // One conditional update decides it: only a task that has not reached
        // a terminal state is canceled.
        if !task::request_cancel(&self.ctx.db, &head.run_id)
            .await
            .map_err(internal)?
        {
            return Err(A2AError::task_not_cancelable(task_id));
        }
        // Wake the run on this node (the in-memory hub's token); on other
        // nodes the run's owner sees the request on the task record.
        let _ = run_hub(&self.ctx).cancel(&head.run_id).await;
        // A task that was waiting on input has no run to stop: it is canceled
        // already, and nothing else will tell its webhooks. (A running task's
        // executor does, when the run winds down.)
        if head.status == "input_required" {
            super::push::notify(&self.ctx.db, &head.run_id, super::push::Moment::Settled).await;
        }
        self.get(task_id)
            .await?
            .ok_or_else(|| A2AError::task_not_found(task_id))
    }
}
