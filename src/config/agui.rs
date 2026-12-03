use serde::{Deserialize, Serialize};

/// AG-UI streaming agent runtime configuration.
///
/// Keeps the LLM provider credentials, the run-hub backend, and the execution
/// mode out of code, so deployments pick them at config time. Mirrors the
/// [`CableConfig`] approach.
///
/// Example (development):
/// ```yaml
/// # config/development.yaml
/// agui:
///   provider:
///     kind: openrouter
///     api_key: "{{ get_env(name='OPENROUTER_API_KEY', default='') }}"
///     default_model: anthropic/claude-sonnet-5
///   hub:
///     kind: in_mem
///   # execution defaults to inline; for durable, restart-surviving runs use a
///   # background worker (requires workers.mode: BackgroundQueue + a DB hub):
///   #   execution:
///   #     kind: worker
///   #   hub:
///   #     kind: postgres
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AguiConfig {
    /// LLM provider credentials and defaults.
    pub provider: ProviderConfig,
    /// Run-hub backend for resumable/cancellable streams. Defaults to in-memory
    /// (single process) when omitted.
    #[serde(default)]
    pub hub: HubConfig,
    /// How a run is driven: inline in the request process, or handed to a
    /// durable background worker. Defaults to inline.
    #[serde(default)]
    pub execution: ExecutionConfig,
}

/// How an agent run is executed once started.
///
/// - [`ExecutionConfig::Inline`] drives the run on a `tokio::spawn` task inside
///   the process that received the request. The run survives a dropped client
///   connection (it publishes to the run hub), but **not** a process restart.
/// - [`ExecutionConfig::Worker`] enqueues the run on the background-worker queue
///   ([`crate::bgworker`]); a worker picks it up and drives it, publishing to
///   the (DB-backed) run hub. The run is then **durable**: it survives a restart
///   of the web process and can be retried by the queue. Requires
///   `workers.mode: BackgroundQueue`, a configured queue, and a DB-backed
///   `hub` so the producing worker and the streaming web node share events.
#[derive(Debug, Clone, Deserialize, Serialize, Default, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecutionConfig {
    /// Drive the run on an in-process task. Not durable across restarts.
    #[default]
    Inline,
    /// Enqueue the run as a background-worker job. Durable across restarts.
    Worker,
}

/// LLM provider selection for the agent runtime. All variants are
/// OpenAI-compatible HTTP; `kind` picks defaults (base URL, attribution).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProviderConfig {
    /// `OpenRouter` (default base URL `https://openrouter.ai/api/v1`).
    Openrouter(ProviderSettings),
    /// `OpenAI` (`https://api.openai.com/v1`).
    Openai(ProviderSettings),
    /// Any OpenAI-compatible endpoint; `base_url` is required.
    OpenaiCompatible(ProviderSettings),
    /// Deterministic, network-free stub
    /// ([`StubProvider`](crate::agui::provider::StubProvider)) for tests and
    /// local dev. Settings other than `default_model` are ignored (no key or
    /// base URL is used); the stub answers from canned text or a single write
    /// tool-call.
    Stub(ProviderSettings),
}

/// Shared provider credentials/tunables.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct ProviderSettings {
    /// API key. Prefer env interpolation in YAML so secrets stay out of files.
    #[serde(default)]
    pub api_key: String,
    /// Override the provider's default base URL (required for
    /// `openai_compatible`).
    #[serde(default)]
    pub base_url: Option<String>,
    /// Default model when a conversation/agent does not specify one.
    #[serde(default)]
    pub default_model: Option<String>,
}

impl ProviderConfig {
    /// The shared settings regardless of variant.
    #[must_use]
    pub const fn settings(&self) -> &ProviderSettings {
        match self {
            Self::Openrouter(s) | Self::Openai(s) | Self::OpenaiCompatible(s) | Self::Stub(s) => s,
        }
    }
}

/// Run-hub backend: how a run's events reach the clients following it.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HubConfig {
    /// Process-local buffer + broadcast. Single node only.
    #[default]
    InMem,
    /// Multi-node ([`SharedRunHub`](crate::agui::hub::SharedRunHub)). Live
    /// events travel over the app's [`cable`](Config::cable) — whichever
    /// backend that is — and are not stored one by one; the run's task record
    /// carries a compact snapshot (about one write a second while a run
    /// streams) that late or reconnecting subscribers are resynced from.
    ///
    /// Live delivery is as prompt as the cable: immediate on `Redis`; one
    /// `polling_interval_ms` on the polled `Postgres` / `Sqlite` cables. With
    /// no `cable:` section, subscribers follow the snapshot alone, in steps of
    /// about half a second.
    ///
    /// `postgres` and `redis` are accepted as older names for this kind.
    #[serde(alias = "postgres", alias = "redis")]
    Cable,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_config_stub_deserializes() {
        // `kind: stub` selects the network-free provider; `default_model` still
        // flows through `settings()`, other fields are optional.
        let cfg: ProviderConfig =
            serde_yaml::from_str("kind: stub\ndefault_model: test-model\n").unwrap();
        assert!(matches!(cfg, ProviderConfig::Stub(_)));
        assert_eq!(cfg.settings().default_model.as_deref(), Some("test-model"));
    }
}
