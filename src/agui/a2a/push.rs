//! Push notifications: where a task's webhooks are stored, and their delivery.
//!
//! ## Delivery follows the run, not the request
//!
//! a2a-rs's request handler sends push notifications from the process that
//! received the task's message, while it follows the execution. Here a task's
//! run may be executing on another node entirely (a worker), and it outlives
//! the request — so delivery is done by the run's own lifecycle instead:
//! [`notify`] is called on the node executing the run, when the run starts and
//! when it settles. A webhook therefore fires however the task was started,
//! whichever node ran it, and whether or not the node that took the request is
//! still alive.
//!
//! What is sent (A2A §4.3.3 — a `StreamResponse`):
//!
//! - when the run starts: a status update (`working`);
//! - when it settles: the task itself — its final state, answer and artifacts.
//!
//! Text is not pushed chunk by chunk; a client that wants the stream
//! subscribes. Each configured webhook is tried once per notification; a
//! failure is logged. Once a task reaches a terminal state its configurations
//! (which hold the webhooks' credentials) are deleted.

use std::sync::OnceLock;
use std::time::Duration;

use a2a::{
    error_code, A2AError, StreamResponse, TaskPushNotificationConfig, TaskStatusUpdateEvent,
};
use a2a_server::{HttpPushSender, HttpPushSenderConfig, PushConfigStore};
use async_trait::async_trait;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseConnection, EntityTrait, PaginatorTrait, QueryFilter,
    QueryOrder, Set,
};
use uuid::Uuid;

use super::store::internal;
use super::view;
use crate::agui::entities::agent_push_configs as configs;

/// Most configurations one task may hold, so a client cannot register an
/// unbounded number of webhooks for the server to call.
pub const MAX_PUSH_CONFIGS_PER_TASK: u64 = 16;

/// A [`PushConfigStore`] over the database, so a webhook registered through
/// one node is known to all of them and survives restarts.
#[derive(Clone)]
pub struct DbPushConfigStore {
    db: DatabaseConnection,
}

impl DbPushConfigStore {
    /// A store on `db`.
    #[must_use]
    pub const fn new(db: DatabaseConnection) -> Self {
        Self { db }
    }

    async fn find(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<Option<configs::Model>, A2AError> {
        configs::Entity::find()
            .filter(configs::Column::TaskId.eq(task_id))
            .filter(configs::Column::ConfigId.eq(config_id))
            .one(&self.db)
            .await
            .map_err(internal)
    }
}

fn decode(row: configs::Model) -> Result<TaskPushNotificationConfig, A2AError> {
    serde_json::from_value(row.config).map_err(internal)
}

#[async_trait]
impl PushConfigStore for DbPushConfigStore {
    async fn save(
        &self,
        mut config: TaskPushNotificationConfig,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        if config.url.is_empty() {
            return Err(A2AError::invalid_params("push config URL cannot be empty"));
        }
        if config.task_id.is_empty() {
            return Err(A2AError::invalid_params(
                "push config task_id cannot be empty",
            ));
        }
        let config_id = config
            .id
            .get_or_insert_with(|| Uuid::now_v7().to_string())
            .clone();
        let json = serde_json::to_value(&config).map_err(internal)?;
        if let Some(existing) = self.find(&config.task_id, &config_id).await? {
            configs::ActiveModel {
                id: Set(existing.id),
                config: Set(json),
                ..Default::default()
            }
            .update(&self.db)
            .await
            .map_err(internal)?;
            return Ok(config);
        }
        let held = configs::Entity::find()
            .filter(configs::Column::TaskId.eq(config.task_id.clone()))
            .count(&self.db)
            .await
            .map_err(internal)?;
        if held >= MAX_PUSH_CONFIGS_PER_TASK {
            return Err(A2AError::invalid_params(format!(
                "too many push notification configs for task (max {MAX_PUSH_CONFIGS_PER_TASK})"
            )));
        }
        configs::ActiveModel {
            pid: Set(Uuid::new_v4()),
            task_id: Set(config.task_id.clone()),
            config_id: Set(config_id),
            config: Set(json),
            ..Default::default()
        }
        .insert(&self.db)
        .await
        .map_err(internal)?;
        Ok(config)
    }

    async fn get(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        match self.find(task_id, config_id).await? {
            Some(row) => decode(row),
            // A2A §3.1.8: a configuration that does not exist is a not-found.
            None => Err(A2AError::new(
                error_code::TASK_NOT_FOUND,
                format!("push notification config not found: {config_id}"),
            )),
        }
    }

    async fn list(&self, task_id: &str) -> Result<Vec<TaskPushNotificationConfig>, A2AError> {
        configs::Entity::find()
            .filter(configs::Column::TaskId.eq(task_id))
            .order_by_asc(configs::Column::Id)
            .all(&self.db)
            .await
            .map_err(internal)?
            .into_iter()
            .map(decode)
            .collect()
    }

    async fn delete(&self, task_id: &str, config_id: &str) -> Result<(), A2AError> {
        configs::Entity::delete_many()
            .filter(configs::Column::TaskId.eq(task_id))
            .filter(configs::Column::ConfigId.eq(config_id))
            .exec(&self.db)
            .await
            .map_err(internal)?;
        Ok(())
    }

    async fn delete_all(&self, task_id: &str) -> Result<(), A2AError> {
        configs::Entity::delete_many()
            .filter(configs::Column::TaskId.eq(task_id))
            .exec(&self.db)
            .await
            .map_err(internal)?;
        Ok(())
    }
}

/// A [`PushConfigStore`] handed to a2a-rs's request handler so that it manages
/// configurations but **delivers nothing**: it reports no configurations to
/// send to. Delivery is [`notify`]'s job (see the [module docs](self)).
#[derive(Clone)]
pub(crate) struct ManagedOnly(pub DbPushConfigStore);

#[async_trait]
impl PushConfigStore for ManagedOnly {
    async fn save(
        &self,
        config: TaskPushNotificationConfig,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        self.0.save(config).await
    }

    async fn get(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<TaskPushNotificationConfig, A2AError> {
        self.0.get(task_id, config_id).await
    }

    async fn list(&self, _task_id: &str) -> Result<Vec<TaskPushNotificationConfig>, A2AError> {
        Ok(Vec::new())
    }

    async fn delete(&self, task_id: &str, config_id: &str) -> Result<(), A2AError> {
        self.0.delete(task_id, config_id).await
    }

    async fn delete_all(&self, task_id: &str) -> Result<(), A2AError> {
        self.0.delete_all(task_id).await
    }
}

/// How long one webhook call may take.
const PUSH_TIMEOUT: Duration = Duration::from_secs(10);

/// The process's webhook client: a2a-rs's sender, with its guard against
/// webhook URLs that point back into private networks.
fn sender() -> &'static HttpPushSender {
    static SENDER: OnceLock<HttpPushSender> = OnceLock::new();
    SENDER.get_or_init(|| {
        HttpPushSender::new(Some(HttpPushSenderConfig {
            timeout: PUSH_TIMEOUT,
            // Report failures so they can be logged per webhook.
            fail_on_error: true,
            // Tests deliver to a local listener, which the guard would refuse.
            validate_urls: !cfg!(test),
        }))
    })
}

/// Which moment of a run [`notify`] reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moment {
    /// The run has started producing.
    Started,
    /// The run has settled (finished, failed, canceled, rejected, or paused
    /// for input).
    Settled,
}

/// Send the push notifications due for `run_id`'s task at `moment`. Does
/// nothing (after one query) when the task has no webhooks, so it is safe to
/// call for every run. Never fails: a webhook that cannot be reached is
/// logged.
pub async fn notify(db: &DatabaseConnection, run_id: &str, moment: Moment) {
    if let Err(err) = deliver(db, run_id, moment).await {
        tracing::warn!(
            target: "loco_rs::agui::a2a",
            run_id, error = %err.message, "push notification failed"
        );
    }
}

async fn deliver(db: &DatabaseConnection, run_id: &str, moment: Moment) -> Result<(), A2AError> {
    let Some(run) = crate::agui::task::get(db, run_id).await.map_err(internal)? else {
        return Ok(());
    };
    let store = DbPushConfigStore::new(db.clone());
    let webhooks = store.list(&run.task_id).await?;
    if webhooks.is_empty() {
        return Ok(());
    }
    let head = view::head(db, &run.task_id).await.map_err(internal)?;
    let Some(task) = view::build(db, head.into_iter().collect())
        .await
        .map_err(internal)?
        .pop()
    else {
        return Ok(());
    };
    let terminal = task.status.state.is_terminal();
    let event = match moment {
        Moment::Started => StreamResponse::StatusUpdate(TaskStatusUpdateEvent {
            task_id: task.id.clone(),
            context_id: task.context_id.clone(),
            status: task.status.clone(),
            metadata: None,
        }),
        Moment::Settled => StreamResponse::Task(task),
    };
    for webhook in &webhooks {
        if let Err(err) = sender().send_push(webhook, event.clone()).await {
            tracing::warn!(
                target: "loco_rs::agui::a2a",
                run_id, url = %webhook.url, error = %err.message, "push notification not delivered"
            );
        }
    }
    // A configuration lives until its task completes; it holds credentials,
    // so it is not kept past that.
    if moment == Moment::Settled && terminal {
        store.delete_all(&run.task_id).await?;
    }
    Ok(())
}
