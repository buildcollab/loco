//! # Configuration Management
//!
//! This module defines the configuration structures and functions to manage and
//! load configuration settings for the application.

/***
=============
CONTRIBUTORS:
=============

Here's a check list when adding configuration values:

* Add the new configuration piece
* Document each field with the appropriate rustdoc comment
* Go to `starters/`, evaluate which starter needs a configuration update, and update as needed.
  apply a YAML comment above the new field or section with explanation and possible values.

Notes:
* Configuration is feature-dependent: with and without database
* Configuration is "stage" dependent: development, test, production
* We typically provide best practice values for development and test, but by-design we do not provide default values for production

***/
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::OnceLock,
};

use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::info;

use crate::{controller::middleware, environment::Environment, logger, scheduler, Error, Result};

static DEFAULT_FOLDER: OnceLock<PathBuf> = OnceLock::new();

fn get_default_folder() -> &'static PathBuf {
    DEFAULT_FOLDER.get_or_init(|| PathBuf::from("config"))
}
/// Main application configuration structure.
///
/// This struct encapsulates various configuration settings. The configuration
/// can be customized through YAML files for different environments.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    pub logger: Logger,
    pub server: Server,
    #[cfg(feature = "with-db")]
    pub database: Database,
    #[serde(default)]
    pub cache: CacheConfig,
    pub queue: Option<QueueConfig>,
    /// Realtime pub/sub ("cable") backend used by WebSocket / SSE channels.
    /// When `None`, no cable provider is created and `AppContext.cable` is
    /// `None`.
    pub cable: Option<CableConfig>,
    /// AG-UI streaming agent runtime configuration (LLM provider + run hub).
    /// Only read by apps built on the `agui` feature; `None` when unused.
    #[serde(default)]
    pub agui: Option<AguiConfig>,
    pub auth: Option<Auth>,
    #[serde(default)]
    pub workers: Workers,
    pub mailer: Option<Mailer>,
    pub initializers: Option<Initializers>,

    /// Custom app settings
    ///
    /// Example:
    /// ```yaml
    /// settings:
    ///   allow_list:
    ///     - google.com
    ///     - apple.com
    /// ```
    /// And then optionally deserialize it to your own `Settings` type by
    /// accessing `ctx.config.settings`.
    #[serde(default)]
    pub settings: Option<serde_json::Value>,

    pub scheduler: Option<scheduler::Config>,
}

/// Logger configuration
///
/// The Loco logging stack is built on `tracing`, using a carefuly
/// crafted stack of filters and subscribers. We filter out noise,
/// apply a log level across your app, and sort out back traces for
/// a great developer experience.
///
/// Example (development):
/// ```yaml
/// # config/development.yaml
/// logger:
///   enable: true
///   pretty_backtrace: true
///   level: debug
///   format: compact
/// ```
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct Logger {
    /// Enable log write to stdout
    pub enable: bool,

    /// Enable nice display of backtraces, in development this should be on.
    /// Turn it off in performance sensitive production deployments.
    #[serde(default)]
    pub pretty_backtrace: bool,

    /// Set the logger level.
    ///
    /// * options: `trace` | `debug` | `info` | `warn` | `error`
    pub level: logger::LogLevel,

    /// Set the logger format.
    ///
    /// * options: `compact` | `pretty` | `json`
    pub format: logger::Format,

    /// Override our custom tracing filter.
    ///
    /// Set this to your own filter if you want to see traces from internal
    /// libraries. See more [here](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html#directives)
    pub override_filter: Option<String>,

    /// Set this if you want to write log to file
    pub file_appender: Option<LoggerFileAppender>,
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct LoggerFileAppender {
    /// Enable logger file appender
    pub enable: bool,

    /// Enable write log to file non-blocking
    #[serde(default)]
    pub non_blocking: bool,

    /// Set the logger file appender level.
    ///
    /// * options: `trace` | `debug` | `info` | `warn` | `error`
    pub level: logger::LogLevel,

    /// Set the logger file appender format.
    ///
    /// * options: `compact` | `pretty` | `json`
    pub format: logger::Format,

    /// Set the logger file appender rotation.
    pub rotation: logger::Rotation,

    /// Set the logger file appender dir
    ///
    /// default is `./logs`
    pub dir: Option<String>,

    /// Set log filename prefix
    pub filename_prefix: Option<String>,

    /// Set log filename suffix
    pub filename_suffix: Option<String>,

    /// Set the logger file appender keep max log files.
    pub max_log_files: usize,
}

/// Database configuration
///
/// Configures the [SeaORM](https://www.sea-ql.org/SeaORM/) connection and pool, as well as Loco's additional DB
/// management utils such as `auto_migrate`, `truncate` and `recreate`.
///
/// Example (development):
/// ```yaml
/// # config/development.yaml
/// database:
///   uri: {{ get_env(name="DATABASE_URL", default="...") }}
///   enable_logging: true
///   connect_timeout: 500
///   idle_timeout: 500
///   min_connections: 1
///   max_connections: 1
///   auto_migrate: true
///   dangerously_truncate: false
///   dangerously_recreate: false
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
#[allow(clippy::struct_excessive_bools)]
pub struct Database {
    /// The URI for connecting to the database. For example:
    /// * Postgres: `postgres://root:12341234@localhost:5432/myapp_development`
    /// * Sqlite: `sqlite://db.sqlite?mode=rwc`
    pub uri: String,

    /// Enable `SQLx` statement logging
    pub enable_logging: bool,

    /// Minimum number of connections for a pool
    pub min_connections: u32,

    /// Maximum number of connections for a pool
    pub max_connections: u32,

    /// Set the timeout duration when acquiring a connection
    pub connect_timeout: u64,

    /// Set the idle duration before closing a connection
    pub idle_timeout: u64,

    /// Set the timeout for acquiring a connection
    pub acquire_timeout: Option<u64>,

    /// Run migration up when application loads. It is recommended to turn it on
    /// in development. In production keep it off, and explicitly migrate your
    /// database every time you need.
    #[serde(default)]
    pub auto_migrate: bool,

    /// Truncate database when application loads. It will delete data from your
    /// tables. Commonly used in `test`.
    #[serde(default)]
    pub dangerously_truncate: bool,

    /// Recreate schema when application loads. Use it when you want to reset
    /// your database *and* structure (drop), this also deletes all of the data.
    /// Useful when you're just sketching out your project and trying out
    /// various things in development.
    #[serde(default)]
    pub dangerously_recreate: bool,

    // Execute query after initializing the DB
    /// for e.g. this can be used to confiure PRAGMAs for `SQLite` where you can pass all values as a string.
    /// Default values are:
    ///
    /// PRAGMA `foreign_keys` = ON;
    ///
    /// PRAGMA `journal_mode` = WAL;
    ///
    /// PRAGMA `synchronous` = NORMAL;
    ///
    /// PRAGMA `mmap_size` = 134217728;
    ///
    /// PRAGMA `journal_size_limit` = 67108864;
    ///
    /// PRAGMA `cache_size` = 2000;
    ///
    /// PRAGMA `busy_timeout` = 5000;
    pub run_on_start: Option<String>,
}

/// Cache configurations for the application
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(tag = "kind")]
pub enum CacheConfig {
    #[cfg(feature = "cache_inmem")]
    /// In-memory cache
    InMem(InMemCacheConfig),
    #[cfg(feature = "cache_redis")]
    /// Redis cache
    Redis(RedisCacheConfig),
    /// Null cache
    #[default]
    Null,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct InMemCacheConfig {
    #[serde(default = "cache_in_mem_max_capacity")]
    pub max_capacity: u64,
}

fn cache_in_mem_max_capacity() -> u64 {
    32 * 1024 * 1024
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RedisCacheConfig {
    pub uri: String,
    /// Sets the maximum number of connections managed by the pool.
    pub max_size: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind")]
pub enum QueueConfig {
    /// Redis queue
    Redis(RedisQueueConfig),
    /// Postgres queue
    Postgres(PostgresQueueConfig),
    /// Sqlite queue
    Sqlite(SqliteQueueConfig),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RedisQueueConfig {
    pub uri: String,
    #[serde(default)]
    pub dangerously_flush: bool,

    /// Custom queue names declaration. Useful to model priority queues.
    /// First queue in list is more important.
    pub queues: Option<Vec<String>>,

    #[serde(default = "num_workers")]
    pub num_workers: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresQueueConfig {
    pub uri: String,

    #[serde(default)]
    pub dangerously_flush: bool,

    #[serde(default)]
    pub enable_logging: bool,

    #[serde(default = "db_max_conn")]
    pub max_connections: u32,

    #[serde(default = "db_min_conn")]
    pub min_connections: u32,

    #[serde(default = "db_connect_timeout")]
    pub connect_timeout: u64,

    #[serde(default = "db_idle_timeout")]
    pub idle_timeout: u64,

    #[serde(default = "pgq_poll_interval")]
    pub poll_interval_sec: u32,

    #[serde(default = "num_workers")]
    pub num_workers: u32,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SqliteQueueConfig {
    pub uri: String,

    #[serde(default)]
    pub dangerously_flush: bool,

    #[serde(default)]
    pub enable_logging: bool,

    #[serde(default = "db_max_conn")]
    pub max_connections: u32,

    #[serde(default = "db_min_conn")]
    pub min_connections: u32,

    #[serde(default = "db_connect_timeout")]
    pub connect_timeout: u64,

    #[serde(default = "db_idle_timeout")]
    pub idle_timeout: u64,

    #[serde(default = "sqlt_poll_interval")]
    pub poll_interval_sec: u32,

    #[serde(default = "num_workers")]
    pub num_workers: u32,
}

fn db_min_conn() -> u32 {
    1
}

fn db_max_conn() -> u32 {
    20
}

fn db_connect_timeout() -> u64 {
    500
}

fn db_idle_timeout() -> u64 {
    500
}

fn pgq_poll_interval() -> u32 {
    1
}

fn sqlt_poll_interval() -> u32 {
    1
}

fn num_workers() -> u32 {
    2
}

/// Realtime pub/sub backend configuration ("cable").
///
/// Mirrors the `QueueConfig` shape so users can pick the backend at config
/// time without touching code. Use `InMem` for single-process dev / tests,
/// `Postgres` / `Sqlite` for "no Redis required" deployments,
/// `Redis` for native pub/sub fan-out, or `PgMQ` to ride on top of the
/// `pgmq` Postgres extension.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind")]
pub enum CableConfig {
    /// Process-local pub/sub (no persistence). Backed by
    /// `tokio::sync::broadcast`. Single-node only.
    InMem,
    /// Postgres-backed pub/sub via a polled `loco_cable_messages` table.
    Postgres(PostgresCableConfig),
    /// SQLite-backed pub/sub via a polled `loco_cable_messages` table.
    Sqlite(SqliteCableConfig),
    /// Redis-native pub/sub. Multi-node fan-out, no polling.
    Redis(RedisCableConfig),
    /// Postgres Message Queue (`pgmq` extension) backed pub/sub.
    PgMQ(PgMQCableConfig),
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PostgresCableConfig {
    pub uri: String,
    /// Polling interval (ms). Defaults to 100 to match Solid Cable.
    #[serde(default = "cable_poll_interval_ms")]
    pub polling_interval_ms: u64,
    /// Retain delivered rows for this many minutes before they're cleaned up
    /// by the polling task. Defaults to 60.
    #[serde(default = "cable_retention_minutes")]
    pub retention_minutes: u32,
    #[serde(default)]
    pub dangerously_flush: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SqliteCableConfig {
    pub uri: String,
    #[serde(default = "cable_poll_interval_ms")]
    pub polling_interval_ms: u64,
    #[serde(default = "cable_retention_minutes")]
    pub retention_minutes: u32,
    #[serde(default)]
    pub dangerously_flush: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RedisCableConfig {
    pub uri: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct PgMQCableConfig {
    pub uri: String,
    /// Visibility timeout for `pgmq.read` (seconds). Defaults to 30.
    #[serde(default = "pgmq_visibility_timeout")]
    pub visibility_timeout_sec: i32,
    /// How many messages to read per poll. Defaults to 10.
    #[serde(default = "pgmq_batch_size")]
    pub batch_size: i32,
    /// Polling interval (ms) for the per-subscription read loop. Defaults to 100.
    #[serde(default = "cable_poll_interval_ms")]
    pub polling_interval_ms: u64,
}

fn cable_poll_interval_ms() -> u64 {
    100
}

fn cable_retention_minutes() -> u32 {
    60
}

fn pgmq_visibility_timeout() -> i32 {
    30
}

fn pgmq_batch_size() -> i32 {
    10
}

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
    /// OpenRouter (default base URL `https://openrouter.ai/api/v1`).
    Openrouter(ProviderSettings),
    /// OpenAI (`https://api.openai.com/v1`).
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

/// Run-hub backend: where per-run events are buffered and cancellation is
/// coordinated.
///
/// In-memory is single-process; the others support multi-node deploys.
/// `postgres` and `cable` log events to a database table
/// ([`DbRunHub`](crate::agui::hub::DbRunHub)) that subscribers replay from —
/// `postgres` has them poll it for new events, `cable` has them told over the
/// app's [`cable`](Config::cable). `redis` keeps the event stream in Redis
/// instead, off the database entirely.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HubConfig {
    /// Process-local buffer + broadcast. Single node only.
    #[default]
    InMem,
    /// Keep each run's event stream in Redis
    /// ([`RedisRunHub`](crate::agui::hub_redis::RedisRunHub)): streaming a run
    /// then costs the database nothing — no row per event, no polling.
    /// Multi-node. The task record and messages stay in the database.
    ///
    /// Needs a Redis URL: `uri` here, or else the `cable:` section's when that
    /// is a Redis cable. With neither, this falls back to the database hub
    /// (what `kind: redis` did before it had a Redis backend).
    Redis(RedisHubConfig),
    /// Persist events to the DB; subscribers poll the log (every 250 ms).
    /// Multi-node.
    Postgres,
    /// Persist events to the DB, and announce each event, cancel and finish on
    /// the app's [`cable`](Config::cable) so subscribers are told instead of
    /// polling. Multi-node. Requires a `cable:` section (without one this
    /// behaves like `postgres`).
    ///
    /// Delivery is as prompt as the cable: immediate on `Redis`; one
    /// `polling_interval_ms` on the polled `Postgres` / `Sqlite` cables, so
    /// keep that low (its default is 100 ms).
    Cable,
}

/// Settings for the Redis [run hub](HubConfig::Redis).
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct RedisHubConfig {
    /// `redis://` or `rediss://` (TLS) URL. Empty or unset: use the Redis
    /// cable's.
    #[serde(default)]
    pub uri: Option<String>,
}

/// User authentication configuration.
///
/// Example (development):
/// ```yaml
/// # config/development.yaml
/// auth:
///   jwt:
///     secret: <your secret>
///     expiration: 604800 # 7 days
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Auth {
    /// JWT authentication config
    pub jwt: Option<JWT>,
}

/// JWT configuration structure.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct JWT {
    /// The location(s) where JWT tokens are expected to be found during
    /// authentication. Can be a single location or an array of locations.
    pub location: Option<JWTLocationConfig>,
    /// The secret key For JWT token
    pub secret: String,
    /// The expiration time for authentication tokens
    pub expiration: u64,
}

/// Defines the authentication mechanism for middleware.
///
/// This enum represents various ways to authenticate using JSON Web Tokens
/// (JWT) within middleware.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "from")]
pub enum JWTLocation {
    /// Authenticate using a Bearer token.
    Bearer,
    /// Authenticate using a token passed as a query parameter.
    Query { name: String },
    /// Authenticate using a token stored in a cookie.
    Cookie { name: String },
}

/// Configuration for JWT location(s) - supports both single location and multiple locations
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum JWTLocationConfig {
    /// Single authentication location
    Single(JWTLocation),
    /// Multiple authentication locations (tried in order)
    Multiple(Vec<JWTLocation>),
}

/// Server configuration structure.
///
/// Example (development):
/// ```yaml
/// # config/development.yaml
/// server:
///   port: {{ get_env(name="NODE_PORT", default=5150) }}
///   host: http://localhost
///   middlewares:
///     limit_payload:
///       enable: true
///       body_limit: 5mb
///     logger:
///       enable: true
///     catch_panic:
///       enable: true
///     timeout_request:
///       enable: true
///       timeout: 5000
///     compression:
///       enable: true
///     cors:
///       enable: true
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Server {
    /// The address on which the server should listen on for incoming
    /// connections.
    #[serde(default = "default_binding")]
    pub binding: String,
    /// The port on which the server should listen for incoming connections.
    pub port: i32,
    /// The webserver host
    pub host: String,
    /// Identify via the `Server` header
    pub ident: Option<String>,
    /// Middleware configurations for the server, including payload limits,
    /// logging, and error handling.
    #[serde(default)]
    pub middlewares: middleware::Config,
}

fn default_binding() -> String {
    "localhost".to_string()
}

impl Server {
    #[must_use]
    pub fn full_url(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}
/// Background worker configuration
/// Example (development):
/// ```yaml
/// # config/development.yaml
/// workers:
///   mode: BackgroundQueue
/// ```
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct Workers {
    /// Toggle between different worker modes
    pub mode: WorkerMode,
}

/// Worker mode configuration
#[derive(Clone, Default, Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum WorkerMode {
    /// Workers operate asynchronously in the background, processing queued
    /// tasks. **Requires a Redis connection**.
    #[default]
    BackgroundQueue,
    /// Workers operate in the foreground in the same process and block until
    /// tasks are completed.
    ForegroundBlocking,
    /// Workers operate asynchronously in the background, processing tasks with
    /// async capabilities in the same process.
    BackgroundAsync,
}

/// Mailer configuration
///
/// Example (development), to capture mails with something like [mailcrab](https://github.com/tweedegolf/mailcrab):
/// ```yaml
/// # config/development.yaml
/// mailer:
///   smtp:
///     enable: true
///     host: localhost
///     port: 1025
///     secure: false
/// ```
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Mailer {
    pub smtp: Option<SmtpMailer>,

    #[serde(default)]
    pub stub: bool,
}

/// Initializers configuration
///
/// Example (development): To configure settings for oauth2 or custom view
/// engine
/// ```yaml
/// # config/development.yaml
/// initializers:
///  oauth2:
///   authorization_code: # Authorization code grant type
///     - client_identifier: google # Identifier for the `OAuth2` provider.
///       Replace 'google' with your provider's name if different, must be
///       unique within the oauth2 config. ... # other fields
pub type Initializers = BTreeMap<String, serde_json::Value>;

/// SMTP mailer configuration structure.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct SmtpMailer {
    pub enable: bool,
    /// SMTP host. for example: localhost, smtp.gmail.com etc.
    pub host: String,
    /// SMTP port/
    pub port: u16,
    /// Enable TLS
    pub secure: bool,
    /// Auth SMTP server
    pub auth: Option<MailerAuth>,
    /// Optional EHLO client ID instead of hostname
    pub hello_name: Option<String>,
}

/// Authentication details for the mailer
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MailerAuth {
    /// User
    pub user: String,
    /// Password
    pub password: String,
}

impl Config {
    /// Creates a new configuration instance based on the specified environment.
    ///
    /// # Errors
    ///
    /// Returns error when could not convert the give path to
    /// [`Config`] struct.
    ///
    /// # Example
    ///
    /// ```rust
    /// use loco_rs::{
    ///     config::Config,
    ///     environment::Environment,
    /// };
    ///
    /// #[tokio::main]
    /// async fn load(environment: &Environment) -> Config {
    ///     Config::new(environment).expect("configuration loading")
    /// }
    pub fn new(env: &Environment) -> Result<Self> {
        let config = Self::from_folder(env, get_default_folder().as_path())?;
        Ok(config)
    }

    /// Loads configuration settings from a folder for the specified
    /// environment.
    ///
    /// # Errors
    /// Returns error when could not convert the give path to
    /// [`Config`] struct.
    ///
    /// # Example
    ///
    /// ```rust
    /// use loco_rs::{
    ///     config::Config,
    ///     environment::Environment,
    /// };
    /// use std::path::PathBuf;
    ///
    /// #[tokio::main]
    /// async fn load(environment: &Environment) -> Config{
    ///     Config::from_folder(environment, &PathBuf::from("config")).expect("configuration loading")
    /// }
    pub fn from_folder(env: &Environment, path: &Path) -> Result<Self> {
        // by order of precedence
        let files = [
            path.join(format!("{env}.local.yaml")),
            path.join(format!("{env}.yaml")),
        ];

        let selected_path = files.iter().find(|p| p.exists()).ok_or_else(|| {
            Error::Message(format!(
                "no configuration file found in folder: {}",
                path.display()
            ))
        })?;

        info!(selected_path =? selected_path, "loading environment from");

        let content = fs::read_to_string(selected_path)?;
        let rendered = crate::tera::render_string(&content, &json!({}))?;

        serde_yaml::from_str(&rendered)
            .map_err(|err| Error::YAMLFile(err, selected_path.to_string_lossy().to_string()))
    }

    /// Get a reference to the JWT configuration.
    ///
    /// # Errors
    /// return an error when jwt token not configured
    pub fn get_jwt_config(&self) -> Result<&JWT> {
        self.auth
            .as_ref()
            .and_then(|auth| auth.jwt.as_ref())
            .map_or_else(
                || Err(Error::Any("no JWT config found".to_string().into())),
                Ok,
            )
    }
}

impl std::fmt::Display for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let content = serde_yaml::to_string(self).unwrap_or_default();
        write!(f, "{content}")
    }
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
