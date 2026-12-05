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

/// LLM provider selection for the agent runtime.
///
/// `kind` picks the wire protocol and defaults: the OpenAI-compatible kinds
/// (`openrouter`, `openai`, `openai_compatible`) speak chat completions,
/// `anthropic` speaks the native Claude Messages API, and `stub` is
/// network-free. Existing configs are unchanged.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProviderConfig {
    /// `OpenRouter` (default base URL `https://openrouter.ai/api/v1`).
    Openrouter(ProviderSettings),
    /// `OpenAI` (`https://api.openai.com/v1`).
    Openai(ProviderSettings),
    /// Any OpenAI-compatible endpoint; `base_url` is required.
    OpenaiCompatible(ProviderSettings),
    /// The native Anthropic Claude Messages API
    /// (`https://api.anthropic.com`, see
    /// [`AnthropicProvider`](crate::agui::anthropic::AnthropicProvider)). The
    /// key comes from `api_key`, like every other kind.
    Anthropic(AnthropicSettings),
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

/// Settings for `kind: anthropic`: the shared credentials plus the Claude
/// options. Every field except `api_key` is optional.
///
/// ```yaml
/// agui:
///   provider:
///     kind: anthropic
///     api_key: "{{ get_env(name='ANTHROPIC_API_KEY', default='') }}"
///     default_model: claude-sonnet-5-5
///     max_tokens: 16000
///     thinking: adaptive
///     thinking_display: summarized
///     effort: high
///     cache: true
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AnthropicSettings {
    /// `api_key`, `base_url` (default `https://api.anthropic.com`) and
    /// `default_model`.
    #[serde(flatten)]
    pub common: ProviderSettings,
    /// `max_tokens` for every request (thinking tokens count against it).
    /// Default 16000.
    #[serde(default)]
    pub max_tokens: Option<i64>,
    /// `adaptive` sends `thinking: {type: adaptive}`. Unset sends no `thinking`
    /// field, which leaves the model's own default (newer models think anyway).
    #[serde(default)]
    pub thinking: Option<AnthropicThinking>,
    /// Whether thinking text is returned: `summarized` streams it to the client
    /// as reasoning; `omitted` (the models' default) returns empty thinking
    /// blocks. Setting it implies `thinking: adaptive`.
    #[serde(default)]
    pub thinking_display: Option<AnthropicThinkingDisplay>,
    /// `output_config.effort`. Unset leaves the model's default (`medium` on
    /// Opus 5.5, `high` on Sonnet 5.5).
    #[serde(default)]
    pub effort: Option<AnthropicEffort>,
    /// Mark prompt-cache breakpoints (the end of the system prompt, which also
    /// caches the tools, and the last message). Default `true`.
    #[serde(default = "default_true")]
    pub cache: bool,
    /// Cache lifetime: `5m` (the API default) or `1h`.
    #[serde(default)]
    pub cache_ttl: Option<AnthropicCacheTtl>,
    /// `anthropic-version` header. Default `2026-10-21`.
    #[serde(default)]
    pub api_version: Option<String>,
    /// Retry attempts for 429 / 5xx / 529 and transport errors. Default 2.
    #[serde(default)]
    pub max_retries: Option<usize>,
    /// The workspace (`wrkspc_...`) every request is made in, sent as the
    /// `anthropic-workspace-id` header on the Messages and Files APIs. An API
    /// key scoped to the Anthropic organization (not to one workspace) needs
    /// it on every request. This is a static fallback for single-tenant use;
    /// a multi-tenant app sets it per run on a copy of the config (the way
    /// it swaps `api_key`).
    #[serde(default)]
    pub workspace_id: Option<String>,
}

const fn default_true() -> bool {
    true
}

impl Default for AnthropicSettings {
    fn default() -> Self {
        Self {
            common: ProviderSettings::default(),
            max_tokens: None,
            thinking: None,
            thinking_display: None,
            effort: None,
            cache: true,
            cache_ttl: None,
            api_version: None,
            max_retries: None,
            workspace_id: None,
        }
    }
}

/// How Claude thinks (see [`AnthropicSettings::thinking`]).
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AnthropicThinking {
    /// The model decides when and how much to think.
    Adaptive,
}

/// Whether thinking text is returned (see
/// [`AnthropicSettings::thinking_display`]).
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AnthropicThinkingDisplay {
    /// A readable summary of the reasoning.
    Summarized,
    /// Empty thinking blocks (the models' default).
    Omitted,
}

/// `output_config.effort`.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AnthropicEffort {
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

/// Prompt-cache lifetime.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum AnthropicCacheTtl {
    /// Five minutes (the API default).
    #[serde(rename = "5m")]
    FiveMinutes,
    /// One hour.
    #[serde(rename = "1h")]
    OneHour,
}

impl ProviderConfig {
    /// The shared settings regardless of variant.
    #[must_use]
    pub const fn settings(&self) -> &ProviderSettings {
        match self {
            Self::Openrouter(s) | Self::Openai(s) | Self::OpenaiCompatible(s) | Self::Stub(s) => s,
            Self::Anthropic(s) => &s.common,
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

    #[test]
    fn provider_config_anthropic_deserializes() {
        let cfg: ProviderConfig = serde_yaml::from_str(
            "kind: anthropic\napi_key: sk-test\ndefault_model: claude-sonnet-5-5\n\
             max_tokens: 8000\nthinking: adaptive\nthinking_display: summarized\n\
             effort: xhigh\ncache_ttl: 1h\n",
        )
        .unwrap();
        // `settings()` still reaches the shared fields (portal swaps `api_key`).
        assert_eq!(cfg.settings().api_key, "sk-test");
        assert_eq!(
            cfg.settings().default_model.as_deref(),
            Some("claude-sonnet-5-5")
        );
        let ProviderConfig::Anthropic(a) = cfg else {
            panic!("expected anthropic");
        };
        assert_eq!(a.max_tokens, Some(8000));
        assert_eq!(a.thinking, Some(AnthropicThinking::Adaptive));
        assert_eq!(
            a.thinking_display,
            Some(AnthropicThinkingDisplay::Summarized)
        );
        assert_eq!(a.effort, Some(AnthropicEffort::Xhigh));
        assert_eq!(a.cache_ttl, Some(AnthropicCacheTtl::OneHour));
        assert!(a.cache, "caching is on by default");
    }

    #[test]
    fn provider_config_anthropic_minimal_and_cache_off() {
        let cfg: ProviderConfig = serde_yaml::from_str("kind: anthropic\ncache: false\n").unwrap();
        let ProviderConfig::Anthropic(a) = cfg else {
            panic!("expected anthropic");
        };
        assert!(!a.cache);
        assert_eq!(a.common.api_key, "");
        assert!(a.thinking.is_none() && a.effort.is_none());
    }

    #[test]
    fn provider_config_openai_kinds_unchanged() {
        let cfg: ProviderConfig = serde_yaml::from_str("kind: openrouter\napi_key: k\n").unwrap();
        assert!(matches!(cfg, ProviderConfig::Openrouter(_)));
    }
}
