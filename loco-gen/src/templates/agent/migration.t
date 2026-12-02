{% set mig_ts = ts | date(format="%Y%m%d_%H%M%S") -%}
to: "migration/src/m{{mig_ts}}_agents.rs"
skip_glob: "migration/src/m????????_??????_agents.rs"
message: "Agent migration added! Apply it with `$ cargo loco db migrate && cargo loco db entities`."
injections:
- into: "migration/src/lib.rs"
  before: "inject-above"
  content: "            Box::new(m{{mig_ts}}_agents::Migration),"
- into: "migration/src/lib.rs"
  before: "pub struct Migrator"
  content: "mod m{{mig_ts}}_agents;"
---
use loco_rs::schema::*;
use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, m: &SchemaManager) -> Result<(), DbErr> {
        // Conversations: a chat thread with a code-declared agent. `agent_id` is
        // the agent's registry name (declared in `src/agents/`); `active_run_id`
        // points at the in-flight run so a client can resume or cancel it.
        create_table(
            m,
            "conversations",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("agent_id", ColType::String),
                ("title", ColType::StringNull),
                ("mode", ColType::StringNull),
                ("status", ColType::StringNull),
                ("active_run_id", ColType::StringNull),
                // Tenancy: an app-defined scope value (e.g. {organization_id,
                // project_id}) set by the controller at create and used to scope
                // reads. `metadata` is a free-form app extensibility slot.
                ("scope", ColType::JsonBinaryNull),
                ("metadata", ColType::JsonBinaryNull),
                // Shared, evolving run state (AG-UI STATE_SNAPSHOT / STATE_DELTA).
                ("state", ColType::JsonBinaryNull),
            ],
            &[],
        )
        .await?;

        // Messages: persisted turns (user / assistant / tool). The `parts` JSON
        // blob captures the canonical AG-UI message parts and round-trips back
        // into provider history losslessly (see `history_from_parts`).
        create_table(
            m,
            "messages",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("role", ColType::String),
                ("content", ColType::TextNull),
                ("parts", ColType::JsonBinaryNull),
                ("provider", ColType::StringNull),
                ("model", ColType::StringNull),
                ("usage", ColType::JsonBinaryNull),
                ("status", ColType::StringNull),
                // The run that wrote the message.
                ("run_id", ColType::StringNull),
            ],
            &[("conversations", "")],
        )
        .await?;

        // Tool calls: one row per tool invocation on an assistant message.
        create_table(
            m,
            "tool_calls",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("tool_call_id", ColType::String),
                ("name", ColType::String),
                ("arguments", ColType::JsonBinaryNull),
                ("status", ColType::String),
                ("result", ColType::JsonBinaryNull),
                ("duration_ms", ColType::BigIntegerNull),
            ],
            &[("messages", "")],
        )
        .await?;

        // Context items: files / system objects / text attached to a
        // conversation and folded into the system prompt.
        create_table(
            m,
            "context_items",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                // Optional message this item is attached to (message-scoped
                // context / attachments). NULL = conversation-scoped.
                ("message_id", ColType::IntegerNull),
                ("kind", ColType::String),
                ("name", ColType::String),
                ("reference", ColType::StringNull),
                ("content", ColType::TextNull),
                ("metadata", ColType::JsonBinaryNull),
            ],
            &[("conversations", "")],
        )
        .await?;

        // Artifacts: persistent deliverables (documents/reports) the agent
        // produced, scoped to a conversation and mutable by the built-in artifact
        // tools. `tags` is a JSON array of strings; `version` bumps on update.
        create_table(
            m,
            "artifacts",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("name", ColType::String),
                ("kind", ColType::StringNull),
                ("content", ColType::TextNull),
                ("reference", ColType::StringNull),
                ("tags", ColType::JsonBinaryNull),
                ("metadata", ColType::JsonBinaryNull),
                ("version", ColType::IntegerWithDefault(1)),
                // The task whose run produced the artifact.
                ("task_id", ColType::StringNull),
            ],
            &[("conversations", "")],
        )
        .await?;

        // Memories: long-term, retrievable knowledge (RAG). Tenant-scoped via
        // `scope` (or global when NULL) and optionally tied to a conversation.
        // `embedding` is a JSON array of floats when an embedder is configured.
        create_table(
            m,
            "memories",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("scope", ColType::JsonBinaryNull),
                ("conversation_id", ColType::IntegerNull),
                ("kind", ColType::StringNull),
                ("content", ColType::Text),
                ("embedding", ColType::JsonBinaryNull),
                ("metadata", ColType::JsonBinaryNull),
            ],
            &[],
        )
        .await?;

        // Runs: one row per run — its task record (state, result, pending
        // interrupt, error; see `loco_rs::agui::task`) and the multi-node run
        // hub's registry. The owning node polls `cancel_requested` to stop a
        // run; `last_seq` is the newest event sequence number.
        create_table(
            m,
            "agent_runs",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("run_id", ColType::StringUniq),
                ("conversation_id", ColType::IntegerNull),
                ("status", ColType::String),
                ("cancel_requested", ColType::BooleanWithDefault(false)),
                ("last_seq", ColType::BigIntegerWithDefault(0)),
                ("agent_id", ColType::StringNull),
                ("scope", ColType::JsonBinaryNull),
                ("subject", ColType::StringNull),
                ("result", ColType::TextNull),
                ("error", ColType::TextNull),
                ("interrupt", ColType::JsonBinaryNull),
                ("resumed_by", ColType::StringNull),
                ("finished_at", ColType::TimestampWithTimeZoneNull),
                ("heartbeat_at", ColType::TimestampWithTimeZoneNull),
                // The task this run is a segment of (a task that pauses for
                // input and is resumed spans several runs), and when `status`
                // last changed.
                ("task_id", ColType::StringNull),
                ("status_at", ColType::TimestampWithTimeZoneNull),
            ],
            &[],
        )
        .await?;
        m.create_index(
            Index::create()
                .name("idx_agent_runs_task")
                .table(Alias::new("agent_runs"))
                .col(Alias::new("task_id"))
                .to_owned(),
        )
        .await?;
        m.create_index(
            Index::create()
                .name("idx_agent_runs_status_at")
                .table(Alias::new("agent_runs"))
                .col(Alias::new("agent_id"))
                .col(Alias::new("status_at"))
                .to_owned(),
        )
        .await?;

        // Push-notification (webhook) configurations registered for a task
        // through the A2A interface (`loco_rs::agui::a2a`). `config` holds the
        // webhook's credentials.
        create_table(
            m,
            "agent_push_configs",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("task_id", ColType::String),
                ("config_id", ColType::String),
                ("config", ColType::JsonBinary),
            ],
            &[],
        )
        .await?;
        m.create_index(
            Index::create()
                .name("idx_agent_push_configs_task_config")
                .table(Alias::new("agent_push_configs"))
                .col(Alias::new("task_id"))
                .col(Alias::new("config_id"))
                .unique()
                .to_owned(),
        )
        .await?;
        m.create_index(
            Index::create()
                .name("idx_agent_runs_conversation")
                .table(Alias::new("agent_runs"))
                .col(Alias::new("conversation_id"))
                .to_owned(),
        )
        .await?;

        // Run events (multi-node run hub replay): the ordered per-run event log.
        // A reconnecting client replays `seq > since` from here, then tails live.
        // `(run_id, seq)` is unique: a sequence number is assigned once.
        create_table(
            m,
            "agent_events",
            &[
                ("id", ColType::PkAuto),
                ("pid", ColType::UuidUniq),
                ("run_id", ColType::String),
                ("seq", ColType::BigInteger),
                ("name", ColType::String),
                ("payload", ColType::JsonBinaryNull),
            ],
            &[],
        )
        .await?;
        m.create_index(
            Index::create()
                .name("idx_agent_events_run_seq")
                .table(Alias::new("agent_events"))
                .col(Alias::new("run_id"))
                .col(Alias::new("seq"))
                .unique()
                .to_owned(),
        )
        .await?;

        // Postgres: GIN-index the JSONB `scope` columns. Tenant-scoped reads
        // filter conversations (and memories) by `scope` — an exact match by
        // default, or `scope @> {..}` containment (see `loco_rs::agui::scope`).
        // Both are index-backed by a GIN index; without it every scoped read is
        // a sequential scan. Other backends have no JSONB index to build here.
        if matches!(
            m.get_database_backend(),
            sea_orm::DatabaseBackend::Postgres
        ) {
            for (table, col) in [("conversations", "scope"), ("memories", "scope")] {
                m.get_connection()
                    .execute_raw(sea_orm::Statement::from_string(
                        sea_orm::DatabaseBackend::Postgres,
                        format!(
                            "CREATE INDEX IF NOT EXISTS idx_{table}_{col}_gin \
                             ON {table} USING GIN ({col})"
                        ),
                    ))
                    .await?;
            }
        }

        Ok(())
    }

    async fn down(&self, m: &SchemaManager) -> Result<(), DbErr> {
        drop_table(m, "agent_push_configs").await?;
        drop_table(m, "agent_events").await?;
        drop_table(m, "agent_runs").await?;
        drop_table(m, "memories").await?;
        drop_table(m, "artifacts").await?;
        drop_table(m, "context_items").await?;
        drop_table(m, "tool_calls").await?;
        drop_table(m, "messages").await?;
        drop_table(m, "conversations").await?;
        Ok(())
    }
}
