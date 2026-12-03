//! OpenTelemetry trace export (feature `otel`).
//!
//! Traces are pushed over OTLP/HTTP to a Collector (or straight to a vendor);
//! metrics stay pull-based on `/_metrics` and logs stay on stdout. Configure it
//! with the top-level `telemetry:` section (see
//! [`config::Telemetry`](crate::config::Telemetry)):
//!
//! ```yaml
//! telemetry:
//!   traces:
//!     enable: true
//!     endpoint: http://127.0.0.1:4318
//!     sample_ratio: 1.0
//! ```
//!
//! Loco's own logger initialisation ([`logger::init_context`](crate::logger::init_context),
//! what the CLI runs unless the app overrides `Hooks::init_logger`) builds the
//! tracer provider and adds a `tracing-opentelemetry` layer to the subscriber,
//! so every `tracing` span that passes the log filter (request spans from the
//! `logger` middleware, `agui.run_turn`, `job.perform`, sea-orm and
//! `reqwest-tracing` spans if the filter lets them through) becomes an `OTel`
//! span. An app therefore does not override `init_logger` to export traces; to
//! keep spans of crates outside Loco's whitelist, set `logger.override_filter`.
//!
//! The provider is flushed by [`shutdown`], which `boot::start` calls once the
//! server stops.
//!
//! The standard `OTEL_*` variables win over the config: see
//! [`config::Telemetry`](crate::config::Telemetry).

use std::{collections::HashMap, sync::OnceLock, time::Duration};

use opentelemetry::{global, trace::TracerProvider as _, KeyValue};
use opentelemetry_otlp::{Protocol, SpanExporter, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::{
    propagation::TraceContextPropagator,
    resource::{EnvResourceDetector, ResourceDetector, TelemetryResourceDetector},
    trace::{Sampler, SdkTracerProvider, TracerProviderBuilder},
    Resource,
};
use tracing_subscriber::{Layer, Registry};

use crate::{
    config::{self, TelemetryProtocol},
    Error, Result,
};

static PROVIDER: OnceLock<SdkTracerProvider> = OnceLock::new();

/// Name of the instrumentation scope Loco's layer reports under.
const SCOPE: &str = "loco_rs";

/// What Loco knows about the running app, used to default resource attributes.
#[derive(Debug, Clone, Copy)]
pub struct AppInfo<'a> {
    /// `Hooks::app_name()`; default `service.name`.
    pub name: &'a str,
    /// `Hooks::app_version()`; default `service.version`.
    pub version: &'a str,
    /// The Loco environment; default `deployment.environment`.
    pub environment: &'a str,
}

/// The resource attached to every exported span.
///
/// Precedence, lowest to highest: Loco's defaults (`service.name`,
/// `service.version`, `deployment.environment`, `service.instance.id`), the
/// `telemetry:` section, then `OTEL_RESOURCE_ATTRIBUTES` and
/// `OTEL_SERVICE_NAME`.
#[must_use]
pub fn resource(cfg: &config::Telemetry, app: AppInfo<'_>) -> Resource {
    let mut attrs: Vec<KeyValue> = vec![
        KeyValue::new("service.name", app.name.to_owned()),
        KeyValue::new("service.version", app.version.to_owned()),
        KeyValue::new("deployment.environment", app.environment.to_owned()),
        KeyValue::new(
            "service.instance.id",
            crate::metrics::instance::id().to_owned(),
        ),
    ];
    if let Some(name) = &cfg.service_name {
        attrs.push(KeyValue::new("service.name", name.clone()));
    }
    attrs.extend(
        cfg.resource
            .iter()
            .map(|(k, v)| KeyValue::new(k.clone(), v.clone())),
    );

    let mut builder = Resource::builder_empty()
        .with_attributes(attrs)
        .with_detectors(&[
            Box::new(TelemetryResourceDetector) as Box<dyn ResourceDetector>,
            Box::new(EnvResourceDetector::new()),
        ]);
    if let Some(name) = std::env::var("OTEL_SERVICE_NAME")
        .ok()
        .filter(|n| !n.is_empty())
    {
        builder = builder.with_service_name(name);
    }
    builder.build()
}

/// The sampler for `sample_ratio`: the parent's decision when there is one,
/// otherwise a trace-id ratio. `OTEL_TRACES_SAMPLER` overrides it (returns
/// `None`: leave the SDK's own env handling in charge).
#[must_use]
pub fn sampler(ratio: f64) -> Option<Sampler> {
    if std::env::var("OTEL_TRACES_SAMPLER").is_ok_and(|v| !v.is_empty()) {
        return None;
    }
    let ratio = if ratio.is_nan() {
        1.0
    } else {
        ratio.clamp(0.0, 1.0)
    };
    Some(Sampler::ParentBased(Box::new(if ratio >= 1.0 {
        Sampler::AlwaysOn
    } else if ratio <= 0.0 {
        Sampler::AlwaysOff
    } else {
        Sampler::TraceIdRatioBased(ratio)
    })))
}

/// A tracer provider builder with the resource and sampler from `cfg`. Add an
/// exporter and `build()`.
#[must_use]
pub fn provider_builder(cfg: &config::Telemetry, app: AppInfo<'_>) -> TracerProviderBuilder {
    let mut builder = SdkTracerProvider::builder().with_resource(resource(cfg, app));
    if let Some(sampler) = sampler(cfg.traces.sample_ratio) {
        builder = builder.with_sampler(sampler);
    }
    builder
}

/// The traces URL for a configured endpoint: a base URL gets `/v1/traces`
/// appended, a URL that already ends with it is kept.
#[must_use]
pub fn traces_url(endpoint: &str) -> String {
    let trimmed = endpoint.trim().trim_end_matches('/');
    if trimmed.ends_with("/v1/traces") {
        trimmed.to_owned()
    } else {
        format!("{trimmed}/v1/traces")
    }
}

fn env_set(name: &str) -> bool {
    std::env::var(name).is_ok_and(|v| !v.is_empty())
}

/// Build the OTLP/HTTP span exporter for `cfg`.
///
/// # Errors
/// Fails if the endpoint is not a valid URI or the HTTP client cannot be built.
pub fn otlp_exporter(cfg: &config::TelemetryTraces) -> Result<SpanExporter> {
    // https endpoints need the process-wide TLS provider.
    crate::tls_provider::ensure_ring_provider();

    let TelemetryProtocol::HttpProtobuf = cfg.protocol;
    let mut builder = SpanExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary);
    // Programmatic settings beat the environment in the SDK, so skip them when
    // the standard variable is present: the environment must win.
    if !env_set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") && !env_set("OTEL_EXPORTER_OTLP_ENDPOINT") {
        builder = builder.with_endpoint(traces_url(&cfg.endpoint));
    }
    if !env_set("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT") && !env_set("OTEL_EXPORTER_OTLP_TIMEOUT") {
        builder = builder.with_timeout(Duration::from_millis(cfg.timeout_ms));
    }
    if !cfg.headers.is_empty() {
        builder = builder.with_headers(
            cfg.headers
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<HashMap<_, _>>(),
        );
    }
    builder
        .build()
        .map_err(|err| Error::string(&format!("otlp trace exporter: {err}")))
}

/// Boxed `tracing` layer exporting spans to `provider`.
fn layer_for(provider: &SdkTracerProvider) -> Box<dyn Layer<Registry> + Send + Sync> {
    tracing_opentelemetry::layer()
        .with_tracer(provider.tracer(SCOPE))
        .boxed()
}

/// A `tracing` layer that exports spans through `provider`. For tests and for
/// apps composing their own subscriber.
#[must_use]
pub fn layer(provider: &SdkTracerProvider) -> Box<dyn Layer<Registry> + Send + Sync> {
    layer_for(provider)
}

/// Build the process-wide tracer provider from `cfg`.
///
/// Returns the layer to add to the subscriber, or `Ok(None)` when
/// `telemetry.traces.enable` is false. Idempotent: a second call reuses the
/// provider (tests boot an app many times in one process).
///
/// Must run before the subscriber is installed; [`crate::logger`] does this.
///
/// # Errors
/// Fails if the exporter cannot be built (bad endpoint).
pub fn init(
    cfg: &config::Telemetry,
    app: AppInfo<'_>,
) -> Result<Option<Box<dyn Layer<Registry> + Send + Sync>>> {
    if !cfg.traces.enable {
        return Ok(None);
    }
    if let Some(provider) = PROVIDER.get() {
        return Ok(Some(layer_for(provider)));
    }

    let exporter = otlp_exporter(&cfg.traces)?;
    let provider = provider_builder(cfg, app)
        .with_batch_exporter(exporter)
        .build();

    global::set_text_map_propagator(TraceContextPropagator::new());
    global::set_tracer_provider(provider.clone());
    let layer = layer_for(&provider);
    if PROVIDER.set(provider).is_err() {
        // Lost a race with another initialiser; its provider is in place.
        tracing::debug!("telemetry provider already initialised");
    }
    Ok(Some(layer))
}

/// Flush pending spans and stop the exporter. A no-op when export is off.
/// Blocks for up to a few seconds, so call it from `spawn_blocking` inside a
/// runtime (see [`shutdown`]).
pub fn shutdown_blocking() {
    if let Some(Err(err)) = PROVIDER
        .get()
        .map(|provider| provider.shutdown_with_timeout(Duration::from_secs(5)))
    {
        // The provider has already shut down on a second call.
        tracing::debug!(error = %err, "telemetry shutdown");
    }
}

/// Flush and stop trace export without blocking the async runtime.
pub async fn shutdown() {
    if PROVIDER.get().is_some() {
        let _ = tokio::task::spawn_blocking(shutdown_blocking).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::{body::Bytes, extract::State, http::HeaderMap, routing::post, Router};
    use opentelemetry_sdk::{error::OTelSdkResult, trace::SpanData};
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    const APP: AppInfo<'static> = AppInfo {
        name: "demo-app",
        version: "1.2.3",
        environment: "test",
    };

    #[derive(Debug, Clone, Default)]
    struct Capture {
        spans: Arc<Mutex<Vec<SpanData>>>,
        resource: Arc<Mutex<Option<Resource>>>,
    }

    impl opentelemetry_sdk::trace::SpanExporter for Capture {
        async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
            self.spans.lock().unwrap().extend(batch);
            Ok(())
        }

        fn set_resource(&mut self, resource: &Resource) {
            *self.resource.lock().unwrap() = Some(resource.clone());
        }
    }

    fn cfg(ratio: f64) -> config::Telemetry {
        let mut cfg = config::Telemetry::default();
        cfg.traces.enable = true;
        cfg.traces.sample_ratio = ratio;
        cfg
    }

    fn emit_span(provider: &SdkTracerProvider, name: &'static str) {
        let subscriber = Registry::default().with(layer(provider));
        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("job.perform", worker = name);
            let _enter = span.enter();
        });
    }

    fn attr(resource: &Resource, key: &'static str) -> Option<String> {
        resource
            .get(&opentelemetry::Key::from_static_str(key))
            .map(|v| v.as_str().into_owned())
    }

    #[test]
    fn traces_url_appends_the_signal_path_once() {
        assert_eq!(
            traces_url("http://collector:4318"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            traces_url("http://collector:4318/"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            traces_url("http://collector:4318/v1/traces"),
            "http://collector:4318/v1/traces"
        );
    }

    #[test]
    fn resource_carries_defaults_and_config_overrides() {
        let mut cfg = cfg(1.0);
        cfg.resource
            .insert("deployment.environment".to_owned(), "staging".to_owned());
        cfg.resource
            .insert("team".to_owned(), "platform".to_owned());
        let res = resource(&cfg, APP);

        if std::env::var("OTEL_SERVICE_NAME").is_err() {
            assert_eq!(attr(&res, "service.name").as_deref(), Some("demo-app"));
        }
        assert_eq!(attr(&res, "service.version").as_deref(), Some("1.2.3"));
        assert_eq!(
            attr(&res, "deployment.environment").as_deref(),
            Some("staging"),
            "config beats the defaults"
        );
        assert_eq!(attr(&res, "team").as_deref(), Some("platform"));
        assert_eq!(
            attr(&res, "service.instance.id").as_deref(),
            Some(crate::metrics::instance::id())
        );
    }

    #[test]
    fn config_service_name_beats_the_app_name() {
        if std::env::var("OTEL_SERVICE_NAME").is_ok() {
            return;
        }
        let mut cfg = cfg(1.0);
        cfg.service_name = Some("portal".to_owned());
        assert_eq!(
            attr(&resource(&cfg, APP), "service.name").as_deref(),
            Some("portal")
        );
    }

    #[test]
    fn sample_ratio_is_clamped_into_a_parent_based_sampler() {
        if std::env::var("OTEL_TRACES_SAMPLER").is_ok() {
            return;
        }
        assert!(matches!(sampler(f64::NAN), Some(Sampler::ParentBased(_))));
        assert!(matches!(sampler(7.0), Some(Sampler::ParentBased(_))));
        assert!(matches!(sampler(-1.0), Some(Sampler::ParentBased(_))));
    }

    #[test]
    fn ratio_one_exports_a_span_with_the_resource_and_ratio_zero_none() {
        if std::env::var("OTEL_TRACES_SAMPLER").is_ok() {
            return;
        }
        let on = Capture::default();
        let provider = provider_builder(&cfg(1.0), APP)
            .with_simple_exporter(on.clone())
            .build();
        emit_span(&provider, "Mailer");
        let spans = on.spans.lock().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].name, "job.perform");
        let res = on.resource.lock().unwrap();
        assert_eq!(
            attr(res.as_ref().unwrap(), "service.version").as_deref(),
            Some("1.2.3")
        );
        drop(spans);

        let off = Capture::default();
        let provider = provider_builder(&cfg(0.0), APP)
            .with_simple_exporter(off.clone())
            .build();
        emit_span(&provider, "Mailer");
        assert!(off.spans.lock().unwrap().is_empty());
    }

    #[test]
    fn disabled_telemetry_builds_no_layer() {
        let mut cfg = cfg(1.0);
        cfg.traces.enable = false;
        assert!(init(&cfg, APP).unwrap().is_none());
    }

    #[derive(Default)]
    struct Received {
        requests: Mutex<Vec<(HeaderMap, Bytes)>>,
    }

    async fn collect(State(rx): State<Arc<Received>>, headers: HeaderMap, body: Bytes) {
        rx.requests.lock().unwrap().push((headers, body));
    }

    fn contains(haystack: &[u8], needle: &str) -> bool {
        haystack
            .windows(needle.len())
            .any(|w| w == needle.as_bytes())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spans_reach_an_otlp_http_collector() {
        if std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").is_ok()
            || std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").is_ok()
            || std::env::var("OTEL_TRACES_SAMPLER").is_ok()
        {
            return;
        }
        let rx = Arc::new(Received::default());
        let app = Router::new()
            .route("/v1/traces", post(collect))
            .with_state(rx.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let mut cfg = cfg(1.0);
        cfg.traces.endpoint = format!("http://{addr}");
        cfg.traces
            .headers
            .insert("x-api-key".to_owned(), "secret-1".to_owned());
        cfg.resource
            .insert("team".to_owned(), "platform".to_owned());

        let provider = {
            let cfg = cfg.clone();
            tokio::task::spawn_blocking(move || {
                let exporter = otlp_exporter(&cfg.traces).unwrap();
                provider_builder(&cfg, APP)
                    .with_batch_exporter(exporter)
                    .build()
            })
            .await
            .unwrap()
        };
        emit_span(&provider, "Mailer");

        let provider = tokio::task::spawn_blocking(move || {
            provider.force_flush().unwrap();
            provider.shutdown().unwrap();
            provider
        })
        .await
        .unwrap();
        drop(provider);

        let requests = rx.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "one OTLP export request");
        let (headers, body) = &requests[0];
        assert_eq!(headers["x-api-key"], "secret-1");
        assert_eq!(headers["content-type"], "application/x-protobuf");
        assert!(contains(body, "job.perform"), "span name in the payload");
        assert!(contains(body, "demo-app"), "service.name in the payload");
        assert!(
            contains(body, "platform"),
            "resource attribute in the payload"
        );
    }
}
