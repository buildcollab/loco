use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// OpenTelemetry export configuration (top-level `telemetry:` section).
///
/// Traces are pushed over OTLP; metrics stay pull-based on `/_metrics` and logs
/// stay on stdout. Exporting needs the `otel` cargo feature; without it the
/// section is parsed and ignored (a warning is logged if `traces.enable` is
/// set).
///
/// ```yaml
/// telemetry:
///   service_name: portal                 # default: Hooks::app_name()
///   resource:                            # extra resource attributes
///     deployment.environment: "{{ get_env(name='APP_ENV', default='development') }}"
///     service.version: "{{ get_env(name='APP_REVISION', default='dev') }}"
///   traces:
///     enable: {{ get_env(name="OTEL_TRACES_ENABLE", default="false") }}
///     endpoint: {{ get_env(name="OTEL_EXPORTER_OTLP_ENDPOINT", default="http://127.0.0.1:4318") }}
///     protocol: http/protobuf
///     headers: {}                        # name -> value, for direct-to-vendor
///     sample_ratio: 1.0                  # ParentBased(TraceIdRatio)
///     timeout_ms: 10000
/// ```
///
/// The standard `OTEL_*` environment variables win over this section:
/// `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`,
/// `OTEL_EXPORTER_OTLP_[TRACES_]ENDPOINT`, `OTEL_EXPORTER_OTLP_[TRACES_]HEADERS`,
/// `OTEL_EXPORTER_OTLP_[TRACES_]TIMEOUT` and `OTEL_TRACES_SAMPLER[_ARG]`.
///
/// Loco always adds `service.instance.id` (see
/// [`metrics::instance`](crate::metrics::instance)), and defaults
/// `service.name`, `service.version` (`Hooks::app_version`) and
/// `deployment.environment` (the Loco environment) unless set here.
// buildcollab: OTLP trace export
#[derive(Clone, Deserialize, Serialize, Default)]
pub struct Telemetry {
    /// `service.name` resource attribute. Default `Hooks::app_name()`.
    #[serde(default)]
    pub service_name: Option<String>,
    /// Extra resource attributes (`name: value`). Overrides the defaults Loco
    /// derives (`service.version`, `deployment.environment`).
    #[serde(default)]
    pub resource: BTreeMap<String, String>,
    /// Trace export settings.
    #[serde(default)]
    pub traces: TelemetryTraces,
}

/// Trace export settings of [`Telemetry`].
// buildcollab: OTLP trace export
#[derive(Clone, Deserialize, Serialize)]
pub struct TelemetryTraces {
    /// Export traces. Default `false`.
    #[serde(default)]
    pub enable: bool,
    /// OTLP/HTTP endpoint: the base URL of a Collector (`http://127.0.0.1:4318`,
    /// to which `/v1/traces` is appended) or the full traces URL.
    #[serde(default = "default_endpoint")]
    pub endpoint: String,
    /// Wire protocol. Only `http/protobuf` is supported.
    #[serde(default)]
    pub protocol: TelemetryProtocol,
    /// Extra request headers (`name: value`), e.g. a vendor API key. Never
    /// printed or serialized.
    #[serde(default, skip_serializing)]
    pub headers: BTreeMap<String, String>,
    /// Fraction of root traces sampled, `0.0` to `1.0`. The decision of an
    /// incoming sampled/unsampled parent is always honoured.
    #[serde(default = "default_sample_ratio")]
    pub sample_ratio: f64,
    /// Export request timeout in milliseconds.
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
}

/// OTLP wire protocol.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, Default, PartialEq, Eq)]
pub enum TelemetryProtocol {
    /// OTLP over HTTP with protobuf bodies (port 4318 on a Collector).
    #[default]
    #[serde(rename = "http/protobuf")]
    HttpProtobuf,
}

fn default_endpoint() -> String {
    "http://127.0.0.1:4318".to_string()
}

const fn default_sample_ratio() -> f64 {
    1.0
}

const fn default_timeout_ms() -> u64 {
    10_000
}

impl Default for TelemetryTraces {
    fn default() -> Self {
        Self {
            enable: false,
            endpoint: default_endpoint(),
            protocol: TelemetryProtocol::default(),
            headers: BTreeMap::new(),
            sample_ratio: default_sample_ratio(),
            timeout_ms: default_timeout_ms(),
        }
    }
}

// Headers carry credentials; keep them out of `{:?}`.
impl std::fmt::Debug for TelemetryTraces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TelemetryTraces")
            .field("enable", &self.enable)
            .field("endpoint", &self.endpoint)
            .field("protocol", &self.protocol)
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("sample_ratio", &self.sample_ratio)
            .field("timeout_ms", &self.timeout_ms)
            .finish()
    }
}

impl std::fmt::Debug for Telemetry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Telemetry")
            .field("service_name", &self.service_name)
            .field("resource", &self.resource)
            .field("traces", &self.traces)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_off_and_local() {
        let t: Telemetry = serde_yaml::from_str("{}").unwrap();
        assert!(!t.traces.enable);
        assert_eq!(t.traces.endpoint, "http://127.0.0.1:4318");
        assert!((t.traces.sample_ratio - 1.0).abs() < f64::EPSILON);
        assert_eq!(t.traces.timeout_ms, 10_000);
        assert!(t.traces.headers.is_empty());
    }

    #[test]
    fn parses_the_documented_block() {
        let t: Telemetry = serde_yaml::from_str(
            r#"
service_name: portal
resource:
  deployment.environment: staging
  service.version: abc123
traces:
  enable: true
  endpoint: https://otlp.example.com
  protocol: http/protobuf
  headers: { authorization: "Basic xyz" }
  sample_ratio: 0.25
  timeout_ms: 2500
"#,
        )
        .unwrap();
        assert_eq!(t.service_name.as_deref(), Some("portal"));
        assert_eq!(t.resource["deployment.environment"], "staging");
        assert!(t.traces.enable);
        assert_eq!(t.traces.headers["authorization"], "Basic xyz");
        assert!((t.traces.sample_ratio - 0.25).abs() < f64::EPSILON);
        assert!(!format!("{t:?}").contains("Basic xyz"));
    }

    #[test]
    fn unsupported_protocols_are_rejected() {
        assert!(serde_yaml::from_str::<Telemetry>("traces: { protocol: grpc }").is_err());
    }
}
