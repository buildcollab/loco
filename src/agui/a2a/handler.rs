//! The request handler behind an agent's A2A bindings.
//!
//! [`A2aHandler`] is a2a-rs's [`DefaultRequestHandler`] — which owns the
//! protocol rules: task creation and continuation, terminal-task checks,
//! history limits, capability gating, push delivery — with two things layered
//! on top that the default cannot know about:
//!
//! - **Subscriptions follow the run, not this process.** The default serves
//!   `SubscribeToTask` from executions it is driving itself, so a subscription
//!   arriving at another node would find nothing. Here it tails the
//!   [run hub](crate::agui::hub), which every node shares.
//! - **Push configurations are confined to the caller's tasks.** The default
//!   checks nothing about who owns the task a configuration names.
//!
//! Push *delivery* is not the handler's either: it is done by the run's own
//! lifecycle, on the node executing it (see [`push`](super::push)). The handler
//! is given a configuration store that reports nothing to deliver to, and
//! `ListTaskPushNotificationConfigs` is answered here from the real one.

use std::collections::HashMap;

use a2a::{
    A2AError, AgentCard, CancelTaskRequest, DeleteTaskPushNotificationConfigRequest,
    GetExtendedAgentCardRequest, GetTaskPushNotificationConfigRequest, GetTaskRequest,
    ListTaskPushNotificationConfigsRequest, ListTaskPushNotificationConfigsResponse,
    ListTasksRequest, ListTasksResponse, SendMessageRequest, SendMessageResponse, StreamResponse,
    SubscribeToTaskRequest, Task, TaskPushNotificationConfig, TaskState as A2aState,
};
use a2a_server::{DefaultRequestHandler, PushConfigStore, RequestHandler, TaskStore};
use async_trait::async_trait;
use futures_util::stream::BoxStream;
use futures_util::StreamExt;
use serde_json::Value;

use super::push::DbPushConfigStore;
use super::store::{internal, A2aTaskStore};
use super::translate::Translator;
use super::view::{RESPONSE_ARTIFACT, RUN_ID_KEY};
use crate::agui::hub::run_hub;
use crate::app::AppContext;

type Params = HashMap<String, Vec<String>>;

/// See the [module docs](self).
pub struct A2aHandler {
    inner: DefaultRequestHandler,
    store: A2aTaskStore,
    ctx: AppContext,
    /// The push configurations, when the agent offers push notifications.
    push: Option<DbPushConfigStore>,
    tool_activity: bool,
}

impl A2aHandler {
    pub(crate) const fn new(
        inner: DefaultRequestHandler,
        store: A2aTaskStore,
        ctx: AppContext,
        push: Option<DbPushConfigStore>,
        tool_activity: bool,
    ) -> Self {
        Self {
            inner,
            store,
            ctx,
            push,
            tool_activity,
        }
    }

    /// `TaskNotFound` unless the caller may see `task_id` — the same answer
    /// whether the task does not exist or belongs to someone else.
    async fn require_visible(&self, task_id: &str) -> Result<(), A2AError> {
        if self.store.is_visible(task_id).await? {
            Ok(())
        } else {
            Err(A2AError::task_not_found(task_id))
        }
    }
}

#[async_trait]
impl RequestHandler for A2aHandler {
    async fn send_message(
        &self,
        params: &Params,
        req: SendMessageRequest,
    ) -> Result<SendMessageResponse, A2AError> {
        self.inner.send_message(params, req).await
    }

    async fn send_streaming_message(
        &self,
        params: &Params,
        req: SendMessageRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        self.inner.send_streaming_message(params, req).await
    }

    async fn get_task(&self, params: &Params, req: GetTaskRequest) -> Result<Task, A2AError> {
        self.inner.get_task(params, req).await
    }

    async fn list_tasks(
        &self,
        params: &Params,
        req: ListTasksRequest,
    ) -> Result<ListTasksResponse, A2AError> {
        self.inner.list_tasks(params, req).await
    }

    async fn cancel_task(&self, params: &Params, req: CancelTaskRequest) -> Result<Task, A2AError> {
        self.inner.cancel_task(params, req).await
    }

    async fn subscribe_to_task(
        &self,
        _params: &Params,
        req: SubscribeToTaskRequest,
    ) -> Result<BoxStream<'static, Result<StreamResponse, A2AError>>, A2AError> {
        let task = self
            .store
            .get(&req.id)
            .await?
            .ok_or_else(|| A2AError::task_not_found(&req.id))?;
        if task.status.state.is_terminal() {
            return Err(A2AError::unsupported_operation(format!(
                "task {} has already reached a terminal state",
                req.id
            )));
        }
        // The stream opens with the task as it stands (A2A §3.1.6).
        let first = futures_util::stream::once({
            let task = task.clone();
            async move { Ok(StreamResponse::Task(task)) }
        });
        // A task waiting on input has no run to follow: the snapshot says so,
        // and the stream ends there.
        if task.status.state == A2aState::InputRequired {
            return Ok(first.boxed());
        }
        let run_id = task
            .metadata
            .as_ref()
            .and_then(|m| m.get(RUN_ID_KEY))
            .and_then(Value::as_str)
            .ok_or_else(|| internal("task has no current run"))?
            .to_string();
        // The snapshot's answer holds only earlier runs' text (a run's own text
        // is recorded when it settles), so replaying this run's events from the
        // start neither repeats nor drops anything.
        let has_response = task
            .artifacts
            .iter()
            .flatten()
            .any(|a| a.artifact_id == RESPONSE_ARTIFACT);
        let translator = Translator::new(&task.id, &task.context_id, &run_id, has_response)
            .with_tool_activity(self.tool_activity);
        let events = run_hub(&self.ctx)
            .subscribe(&run_id, 0)
            .await
            .map_err(internal)?;
        // End with the event that settles the task: the hub's own stream may
        // stay open after it.
        let updates = futures_util::stream::unfold(
            (events, translator, false, self.ctx.db.clone(), run_id),
            |(mut events, mut translator, done, db, run_id)| async move {
                if done {
                    return None;
                }
                let event = events.next().await?;
                let items = event
                    .to_event()
                    .map(|e| translator.push(&e))
                    .unwrap_or_default();
                let done = translator.settled;
                if done {
                    super::view::await_recorded(&db, &run_id).await;
                }
                Some((
                    futures_util::stream::iter(items.into_iter().map(Ok)),
                    (events, translator, done, db, run_id),
                ))
            },
        )
        .flatten();
        Ok(first.chain(updates).boxed())
    }

    async fn create_push_config(
        &self,
        params: &Params,
        req: TaskPushNotificationConfig,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        self.require_visible(&req.task_id).await?;
        self.inner.create_push_config(params, req).await
    }

    async fn get_push_config(
        &self,
        params: &Params,
        req: GetTaskPushNotificationConfigRequest,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        self.require_visible(&req.task_id).await?;
        self.inner.get_push_config(params, req).await
    }

    async fn list_push_configs(
        &self,
        params: &Params,
        req: ListTaskPushNotificationConfigsRequest,
    ) -> Result<ListTaskPushNotificationConfigsResponse, A2AError> {
        self.require_visible(&req.task_id).await?;
        // Without push the inner handler answers (with the not-supported
        // error); with it, the real store does — the inner one is given a
        // store that lists nothing, so that it delivers nothing.
        let Some(push) = &self.push else {
            return self.inner.list_push_configs(params, req).await;
        };
        let mut configs = push.list(&req.task_id).await?;
        configs.sort_by(|left, right| left.id.cmp(&right.id));
        let page_size = a2a_server::pagination::resolve_page_size(req.page_size);
        let start = match req.page_token.as_deref().filter(|t| !t.is_empty()) {
            Some(token) => token
                .parse::<usize>()
                .map_err(|_| A2AError::invalid_params("invalid page token"))?,
            None => 0,
        }
        .min(configs.len());
        let end = (start + page_size).min(configs.len());
        Ok(ListTaskPushNotificationConfigsResponse {
            configs: configs[start..end].to_vec(),
            next_page_token: (end < configs.len()).then(|| end.to_string()),
        })
    }

    async fn delete_push_config(
        &self,
        params: &Params,
        req: DeleteTaskPushNotificationConfigRequest,
    ) -> Result<(), A2AError> {
        self.require_visible(&req.task_id).await?;
        self.inner.delete_push_config(params, req).await
    }

    async fn get_extended_agent_card(
        &self,
        params: &Params,
        req: GetExtendedAgentCardRequest,
    ) -> Result<AgentCard, A2AError> {
        self.inner.get_extended_agent_card(params, req).await
    }
}
