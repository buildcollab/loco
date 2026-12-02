//! Push-notification configurations, persisted in `agent_push_configs`.

use a2a::{error_code, A2AError, TaskPushNotificationConfig};
use a2a_server::PushConfigStore;
use async_trait::async_trait;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, DatabaseConnection, EntityTrait, PaginatorTrait, QueryFilter,
    QueryOrder, Set,
};
use uuid::Uuid;

use super::store::internal;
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
