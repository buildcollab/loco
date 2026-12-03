use serde::{Deserialize, Serialize};

use crate::controller::middleware;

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
    /// Access control and collection settings for the `/_metrics` and
    /// `/_server` monitoring endpoints.
    // buildcollab: monitoring endpoint security
    #[serde(default)]
    pub monitoring: Monitoring,
}

/// Settings for the `/_metrics` and `/_server` monitoring endpoints and the
/// metrics Loco collects.
///
/// `/_ping`, `/_health` and `/_readiness` are never affected: load balancers
/// and orchestrators need them open.
///
/// Example:
/// ```yaml
/// server:
///   monitoring:
///     http_metrics: true
///     queue_sample_interval_secs: 15
///     token: "{{ get_env(name='MONITORING_TOKEN', default='') }}"
///     metrics: { enable: true }
///     server_info: { enable: true }
/// ```
// buildcollab: monitoring endpoint security
#[derive(Clone, Deserialize, Serialize)]
pub struct Monitoring {
    /// Install the HTTP request metrics middleware automatically
    /// (`loco_http_*`). Default `true`.
    #[serde(default = "default_true")]
    pub http_metrics: bool,
    /// Seconds between samples of the background queue depth
    /// (`loco_queue_jobs`). `0` disables the sampler. Default `15`.
    #[serde(default = "default_queue_sample_interval_secs")]
    pub queue_sample_interval_secs: u64,
    /// Bearer token required by `/_metrics` and `/_server`
    /// (`Authorization: Bearer <token>`). Empty or unset leaves them open,
    /// which is only appropriate in development or behind a network boundary.
    /// Never serialized or printed.
    #[serde(default, skip_serializing)]
    pub token: Option<String>,
    /// The `/_metrics` endpoint. Disabled endpoints answer `404`.
    #[serde(default)]
    pub metrics: MonitoringEndpoint,
    /// The `/_server` endpoint (route list and build info). Disabled
    /// endpoints answer `404`.
    #[serde(default)]
    pub server_info: MonitoringEndpoint,
}

/// Switch for one monitoring endpoint.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MonitoringEndpoint {
    /// Whether the endpoint is served. Default `true`.
    #[serde(default = "default_true")]
    pub enable: bool,
}

impl Default for MonitoringEndpoint {
    fn default() -> Self {
        Self { enable: true }
    }
}

impl Default for Monitoring {
    fn default() -> Self {
        Self {
            http_metrics: true,
            queue_sample_interval_secs: default_queue_sample_interval_secs(),
            token: None,
            metrics: MonitoringEndpoint::default(),
            server_info: MonitoringEndpoint::default(),
        }
    }
}

impl Monitoring {
    /// The configured token, `None` when unset or blank.
    #[must_use]
    pub fn token(&self) -> Option<&str> {
        self.token
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
    }
}

// The token must not reach logs or `doctor` output through `{:?}`.
impl std::fmt::Debug for Monitoring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Monitoring")
            .field("http_metrics", &self.http_metrics)
            .field(
                "queue_sample_interval_secs",
                &self.queue_sample_interval_secs,
            )
            .field("token", &self.token().map(|_| "<redacted>"))
            .field("metrics", &self.metrics)
            .field("server_info", &self.server_info)
            .finish()
    }
}

const fn default_true() -> bool {
    true
}

const fn default_queue_sample_interval_secs() -> u64 {
    15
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
    /// tasks. Requires a configured queue backend (Redis, Postgres, or `SQLite`).
    #[default]
    BackgroundQueue,
    /// Workers operate in the foreground in the same process and block until
    /// tasks are completed.
    ForegroundBlocking,
    /// Workers operate asynchronously in the background, processing tasks with
    /// async capabilities in the same process.
    BackgroundAsync,
}
