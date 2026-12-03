//! HTTP request metrics.
//!
//! An Axum middleware ([`track_requests`]) records, into the
//! [metrics registry](crate::metrics::registry):
//!
//! - `loco_http_requests_total{method,path,status}` — a counter of handled
//!   requests.
//! - `loco_http_request_duration_seconds{method,path}` — a latency histogram.
//!   It has no `status` label: a per-status histogram multiplies series by the
//!   number of status codes seen on every route.
//! - `loco_http_requests_in_flight` — requests currently being served.
//!
//! `path` is Axum's [`MatchedPath`], the route *template* (`/users/{id}`). A
//! request that matched no route (a 404, a static-asset miss, a scanner probing
//! `/wp-login.php`) is labelled with the fixed value [`UNMATCHED`], never with
//! the raw URI path, so the label set is bounded by the routes the app declares
//! and cannot be inflated by a client. The `method` label is likewise bounded:
//! methods other than the nine standard ones become `OTHER`.
//!
//! # Usage
//!
//! Nothing to do: with `server.monitoring.http_metrics: true` (the default)
//! Loco installs the middleware as the outermost layer when it builds the
//! router, and `/_metrics` renders the series.
//!
//! [`HttpMetrics`], [`track`] and [`render`] are kept for apps that installed
//! the collector by hand before this was automatic. They still work, and a
//! request is never counted twice when both are present.

use std::{
    sync::{Arc, LazyLock},
    time::Instant,
};

use axum::{
    extract::{MatchedPath, Request, State},
    middleware::Next,
    response::Response,
};

use crate::{
    app::AppContext,
    metrics::registry::{registry, Counter, Gauge, Histogram, BUCKETS_SHORT},
};

/// `path` label of a request that matched no route.
pub const UNMATCHED: &str = "unmatched";

static REQUESTS: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_http_requests_total",
        "Total number of HTTP requests handled.",
        &["method", "path", "status"],
    )
});

static DURATION: LazyLock<Arc<Histogram>> = LazyLock::new(|| {
    registry().histogram(
        "loco_http_request_duration_seconds",
        "HTTP request latencies in seconds.",
        &["method", "path"],
        BUCKETS_SHORT,
    )
});

static IN_FLIGHT: LazyLock<Arc<Gauge>> = LazyLock::new(|| {
    registry().gauge(
        "loco_http_requests_in_flight",
        "Number of HTTP requests currently being served.",
        &[],
    )
});

/// Register the HTTP families so they are rendered before the first request.
pub(crate) fn register() {
    LazyLock::force(&REQUESTS);
    LazyLock::force(&DURATION);
    LazyLock::force(&IN_FLIGHT);
}

/// Marker placed in the request extensions by the first tracking layer, so a
/// second one (an app that also installed [`track`] by hand) passes through.
#[derive(Clone, Copy)]
struct Tracked;

/// Bounded `method` label.
fn method_label(method: &axum::http::Method) -> &'static str {
    match method.as_str() {
        "GET" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "PATCH" => "PATCH",
        "HEAD" => "HEAD",
        "OPTIONS" => "OPTIONS",
        "TRACE" => "TRACE",
        "CONNECT" => "CONNECT",
        _ => "OTHER",
    }
}

/// Record a single completed request.
pub fn record(method: &str, path: &str, status: u16, elapsed: std::time::Duration) {
    REQUESTS.inc(&[method, path, &status.to_string()]);
    DURATION.observe_duration(elapsed, &[method, path]);
}

/// Collector handle kept for source compatibility. All state lives in the
/// process-wide registry.
#[derive(Default)]
pub struct HttpMetrics;

impl HttpMetrics {
    /// Create a handle.
    #[must_use]
    pub fn new() -> Arc<Self> {
        register();
        Arc::new(Self)
    }

    /// Create a handle and store it in the application
    /// [`SharedStore`](crate::app::SharedStore).
    #[must_use]
    pub fn install(ctx: &AppContext) -> Arc<Self> {
        let collector = Self::new();
        ctx.shared_store.insert(collector.clone());
        collector
    }

    /// Record a single completed request.
    pub fn record(&self, method: &str, path: &str, status: u16, elapsed: std::time::Duration) {
        record(method, path, status, elapsed);
    }

    /// Render the HTTP families in Prometheus text format.
    #[must_use]
    pub fn render(&self) -> String {
        render_http()
    }
}

fn render_http() -> String {
    // The registry renders every family together; keep only the HTTP ones.
    crate::metrics::filter_families(&registry().render(), |name| name.starts_with("loco_http_"))
}

/// Axum middleware recording request metrics. Loco installs it automatically;
/// see the [module docs](self).
pub async fn track_requests(req: Request, next: Next) -> Response {
    if req.extensions().get::<Tracked>().is_some() {
        return next.run(req).await;
    }
    let mut req = req;
    req.extensions_mut().insert(Tracked);

    IN_FLIGHT.inc(&[]);
    // Dropped on completion and on cancellation (client disconnect), so the
    // gauge cannot leak upwards.
    let _guard = InFlight;

    let method = method_label(req.method());
    let path = req
        .extensions()
        .get::<MatchedPath>()
        .map_or(UNMATCHED, MatchedPath::as_str)
        .to_owned();

    let start = Instant::now();
    let response = next.run(req).await;
    record(method, &path, response.status().as_u16(), start.elapsed());
    response
}

struct InFlight;

impl Drop for InFlight {
    fn drop(&mut self) {
        IN_FLIGHT.dec(&[]);
    }
}

/// Axum middleware recording request metrics, for apps that install the
/// collector by hand with
/// `axum::middleware::from_fn_with_state(HttpMetrics::install(ctx), track)`.
pub async fn track(State(_metrics): State<Arc<HttpMetrics>>, req: Request, next: Next) -> Response {
    track_requests(req, next).await
}

/// The HTTP families, for apps that still call this from the metrics hook.
///
/// [`Hooks::metrics`](crate::app::Hooks::metrics) output is merged into
/// `/_metrics`, which renders them
/// itself, and drops duplicate families from the hook's output, so this is
/// harmless but no longer needed.
#[must_use]
#[deprecated(note = "rendered automatically on /_metrics; remove the call")]
pub fn render(_ctx: &AppContext) -> String {
    render_http()
}

#[cfg(test)]
mod tests {
    use super::{track, track_requests, HttpMetrics, REQUESTS, UNMATCHED};
    use crate::metrics::registry::registry;
    use axum::{routing::get, Router};
    use tower::ServiceExt;

    async fn get_status(app: &Router, uri: &str) -> u16 {
        let req = axum::http::Request::builder()
            .uri(uri)
            .body(axum::body::Body::empty())
            .unwrap();
        app.clone().oneshot(req).await.unwrap().status().as_u16()
    }

    #[tokio::test]
    async fn records_requests_and_renders() {
        let app: Router = Router::new()
            .route("/http-test-a/{name}", get(|| async { "hi" }))
            .layer(axum::middleware::from_fn(track_requests));

        for i in 0..3 {
            assert_eq!(
                get_status(&app, &format!("/http-test-a/loco{i}")).await,
                200
            );
        }

        let out = registry().render();
        // Counter uses the matched route template, not the concrete path.
        assert!(out.contains(
            "loco_http_requests_total{method=\"GET\",path=\"/http-test-a/{name}\",status=\"200\"} 3"
        ));
        // The latency histogram has method and path, but no status.
        assert!(out.contains(
            "loco_http_request_duration_seconds_count{method=\"GET\",path=\"/http-test-a/{name}\"} 3"
        ));
        assert!(out.contains(
            "loco_http_request_duration_seconds_bucket{method=\"GET\",path=\"/http-test-a/{name}\",le=\"+Inf\"} 3"
        ));
        assert!(!out.contains("loco_http_request_duration_seconds_count{method=\"GET\",path=\"/http-test-a/{name}\",status"));
        // In-flight is a gauge that is still present once requests complete.
        assert!(out.contains("# TYPE loco_http_requests_in_flight gauge"));
    }

    #[tokio::test]
    async fn unmatched_requests_share_one_series() {
        let app: Router = Router::new()
            .route("/known", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(track_requests));

        let before = REQUESTS.get(&["GET", UNMATCHED, "404"]);
        for i in 0..100 {
            // Distinct, attacker-style URLs.
            let uri = format!("/cardinality-probe-{i}/{}.php", i * 7919);
            assert_eq!(get_status(&app, &uri).await, 404);
        }
        assert_eq!(REQUESTS.get(&["GET", UNMATCHED, "404"]) - before, 100);

        let out = registry().render();
        assert!(
            !out.contains("cardinality-probe"),
            "raw path leaked into labels"
        );
        // Exactly one series for GET + unmatched + 404, across both families.
        let series = out
            .lines()
            .filter(|l| {
                l.starts_with(
                    "loco_http_requests_total{method=\"GET\",path=\"unmatched\",status=\"404\"}",
                )
            })
            .count();
        assert_eq!(series, 1);
        let hist = out
            .lines()
            .filter(|l| {
                l.starts_with(
                    "loco_http_request_duration_seconds_count{method=\"GET\",path=\"unmatched\"}",
                )
            })
            .count();
        assert_eq!(hist, 1);
    }

    #[tokio::test]
    async fn unknown_methods_are_folded() {
        let app: Router = Router::new()
            .route("/known", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(track_requests));
        let req = axum::http::Request::builder()
            .method("PURGE-ME-NOW")
            .uri("/known")
            .body(axum::body::Body::empty())
            .unwrap();
        let _ = app.oneshot(req).await.unwrap();
        assert!(registry().render().contains("method=\"OTHER\""));
        assert!(!registry().render().contains("PURGE-ME-NOW"));
    }

    #[tokio::test]
    async fn hand_installed_layer_does_not_double_count() {
        let collector = HttpMetrics::new();
        let app: Router = Router::new()
            .route("/http-test-b", get(|| async { "hi" }))
            .layer(axum::middleware::from_fn_with_state(collector, track))
            .layer(axum::middleware::from_fn(track_requests));
        assert_eq!(get_status(&app, "/http-test-b").await, 200);
        assert_eq!(REQUESTS.get(&["GET", "/http-test-b", "200"]), 1);
    }
}
