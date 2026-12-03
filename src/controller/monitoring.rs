//! This module contains a base routes related to readiness checks and status
//! reporting. These routes are commonly used to monitor the readiness of the
//! application and its dependencies.

use super::{format, routes::Routes};
#[cfg(any(feature = "cache_inmem", feature = "cache_redis", feature = "with-db"))]
use crate::config;
use crate::{app::AppContext, server_info::ServerInfo, Result};
use axum::{
    extract::State,
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use serde::Serialize;

/// Represents the health status of the application.
#[derive(Serialize)]
pub struct Health {
    pub ok: bool,
}

/// Check application ping endpoint
///
/// # Errors
/// This function always returns `Ok` with a JSON response indicating the
pub async fn ping() -> Result<Response> {
    format::json(Health { ok: true })
}

/// Check application ping endpoint
///
/// # Errors
/// This function always returns `Ok` with a JSON response indicating the
pub async fn health() -> Result<Response> {
    format::json(Health { ok: true })
}

/// Check the readiness of the application by sending a ping request to
/// Redis or the DB (depending on feature flags) to ensure connection liveness.
///
/// # Errors
/// All errors are logged, and the readiness status is returned as a JSON response.
pub async fn readiness(State(ctx): State<AppContext>) -> (StatusCode, Response) {
    // Check database connection
    #[cfg(feature = "with-db")]
    if let Err(error) = &ctx.db.ping().await {
        tracing::error!(err.msg = %error, err.detail = ?error, "readiness_db_ping_error");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format::json(Health { ok: false }).into_response(),
        );
    }

    // Check queue connection
    if let Some(queue) = &ctx.queue_provider
        && let Err(error) = queue.ping().await
    {
        tracing::error!(err.msg = %error, err.detail = ?error, "readiness_queue_ping_error");
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            format::json(Health { ok: false }).into_response(),
        );
    }

    // Check cache connection
    #[cfg(any(feature = "cache_inmem", feature = "cache_redis", feature = "with-db"))]
    {
        match ctx.config.cache {
            #[cfg(feature = "cache_inmem")]
            config::CacheConfig::InMem(_) => {
                if let Err(error) = &ctx.cache.driver.ping().await {
                    tracing::error!(err.msg = %error, err.detail = ?error, "readiness_cache_ping_error");
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format::json(Health { ok: false }).into_response(),
                    );
                }
            }
            #[cfg(feature = "cache_redis")]
            config::CacheConfig::Redis(_) => {
                if let Err(error) = &ctx.cache.driver.ping().await {
                    tracing::error!(err.msg = %error, err.detail = ?error, "readiness_cache_ping_error");
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format::json(Health { ok: false }).into_response(),
                    );
                }
            }
            // The database itself is checked above.
            #[cfg(feature = "with-db")]
            config::CacheConfig::Database(_) => (),
            config::CacheConfig::Null => (),
        }
    }

    (
        StatusCode::OK,
        format::json(Health { ok: true }).into_response(),
    )
}

/// Constant-time equality of two byte strings.
///
/// Every byte of `expected` is always compared, and the result does not depend
/// on where `provided` first differs, so response time does not leak how much
/// of a guessed token was right. The length of `expected` is not secret here.
// buildcollab: monitoring endpoint security
fn constant_time_eq(expected: &[u8], provided: &[u8]) -> bool {
    let mut diff = u8::from(expected.len() != provided.len());
    for (i, e) in expected.iter().enumerate() {
        let p = provided.get(i).copied().unwrap_or(0);
        diff |= e ^ p;
    }
    std::hint::black_box(diff) == 0
}

/// Whether `headers` carry `Authorization: Bearer <token>` for `expected`.
// buildcollab: monitoring endpoint security
fn bearer_matches(expected: &str, headers: &HeaderMap) -> bool {
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let (scheme, rest) = v.split_once(' ')?;
            scheme.eq_ignore_ascii_case("bearer").then_some(rest.trim())
        })
        .unwrap_or("");
    // Compare even when nothing was provided, so a missing header costs the
    // same as a wrong one.
    constant_time_eq(expected.as_bytes(), provided.as_bytes()) && !provided.is_empty()
}

/// Access check shared by `/_server` and `/_metrics`. `None` lets the request
/// through; otherwise the response to send: `404` when the endpoint is
/// disabled, `401` when a token is configured and the request does not carry
/// it.
// buildcollab: monitoring endpoint security
fn guard(enabled: bool, token: Option<&str>, headers: &HeaderMap) -> Option<Response> {
    if !enabled {
        return Some(StatusCode::NOT_FOUND.into_response());
    }
    let token = token?;
    if bearer_matches(token, headers) {
        return None;
    }
    Some(
        (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response(),
    )
}

/// Report information about the running server.
///
/// Returns the [`ServerInfo`] manifest assembled during boot (application name
/// and version, environment, build metadata, registered routes, and any
/// application-provided custom fields). When the manifest has not been populated
/// (for example, when the endpoint is exercised outside the normal boot flow),
/// a minimal manifest is returned instead.
///
/// # Errors
/// Returns an error only if the manifest fails to serialize to JSON.
pub async fn server_info(State(ctx): State<AppContext>, headers: HeaderMap) -> Result<Response> {
    // buildcollab: monitoring endpoint security
    let monitoring = &ctx.config.server.monitoring;
    if let Some(denied) = guard(monitoring.server_info.enable, monitoring.token(), &headers) {
        return Ok(denied);
    }
    let info = ctx
        .shared_store
        .get::<ServerInfo>()
        .unwrap_or_else(ServerInfo::minimal);
    format::json(info)
}

/// Expose application metrics in the Prometheus text exposition format.
///
/// Renders the core runtime metrics Loco always emits (build info, route count,
/// uptime, start time) followed by any application-provided metrics returned
/// from [`Hooks::metrics`](crate::app::Hooks::metrics).
///
/// # Errors
/// This function always returns `Ok` with a `text/plain` response.
pub async fn metrics(State(ctx): State<AppContext>, headers: HeaderMap) -> Result<Response> {
    // buildcollab: monitoring endpoint security
    let monitoring = &ctx.config.server.monitoring;
    if let Some(denied) = guard(monitoring.metrics.enable, monitoring.token(), &headers) {
        return Ok(denied);
    }
    let body = crate::metrics::render(&ctx);
    Ok((
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
        .into_response())
}

/// Defines and returns the readiness-related routes.
pub fn routes() -> Routes {
    Routes::new()
        .add("/_readiness", get(readiness))
        .add("/_ping", get(ping))
        .add("/_health", get(health))
        .add("/_server", get(server_info))
        .add("/_metrics", get(metrics))
}

#[cfg(test)]
mod tests {
    use axum::routing::get;
    use loco_rs::tests_cfg::db::fail_connection;
    use loco_rs::{bgworker, cache, config, controller::monitoring, tests_cfg};
    use serde_json::Value;
    use tower::ServiceExt;

    #[cfg(feature = "cache_redis")]
    use crate::tests_cfg::redis::setup_redis_container;

    #[tokio::test]
    async fn ping_works() {
        let ctx = tests_cfg::app::get_app_context().await;

        // Create a router with the ping route
        let router = axum::Router::new()
            .route("/_ping", get(monitoring::ping))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_ping")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[tokio::test]
    async fn health_works() {
        let ctx = tests_cfg::app::get_app_context().await;

        // Create a router with the health route
        let router = axum::Router::new()
            .route("/_health", get(monitoring::health))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_health")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[tokio::test]
    async fn server_info_works() {
        use loco_rs::server_info::ServerInfo;

        let ctx = tests_cfg::app::get_app_context().await;

        // Populate the manifest as boot would, so the endpoint returns it.
        let routes = loco_rs::controller::AppRoutes::with_default_routes();
        ctx.shared_store.insert(ServerInfo {
            name: "test_app".to_string(),
            version: "1.2.3".to_string(),
            environment: ctx.environment.to_string(),
            build: loco_rs::server_info::BuildInfo::current(),
            routes: ServerInfo::routes_from(&routes),
            custom: serde_json::json!({ "region": "eu-west-1" }),
        });

        let app = axum::Router::new()
            .route("/_server", get(monitoring::server_info))
            .with_state(ctx);

        let req = axum::http::Request::builder()
            .uri("/_server")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        let response = app.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["name"], "test_app");
        assert_eq!(res_json["version"], "1.2.3");
        assert_eq!(res_json["custom"]["region"], "eu-west-1");
        assert!(!res_json["build"]["loco_version"]
            .as_str()
            .unwrap()
            .is_empty());
        // The default monitoring routes should be present in the manifest.
        let uris: Vec<&str> = res_json["routes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["uri"].as_str().unwrap())
            .collect();
        assert!(uris.contains(&"/_health"));
        assert!(uris.contains(&"/_server"));
    }

    #[tokio::test]
    async fn server_info_falls_back_to_minimal() {
        let ctx = tests_cfg::app::get_app_context().await;

        let router = axum::Router::new()
            .route("/_server", get(monitoring::server_info))
            .with_state(ctx);

        let req = axum::http::Request::builder()
            .uri("/_server")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["name"], "unknown");
        assert_eq!(res_json["routes"].as_array().unwrap().len(), 0);
    }

    #[tokio::test]
    async fn metrics_works() {
        use loco_rs::metrics::{BootTime, MetricsHook};
        use loco_rs::server_info::{BuildInfo, ServerInfo};

        let ctx = tests_cfg::app::get_app_context().await;

        let routes = loco_rs::controller::AppRoutes::with_default_routes();
        ctx.shared_store.insert(ServerInfo {
            name: "test_app".to_string(),
            version: "1.2.3".to_string(),
            environment: ctx.environment.to_string(),
            build: BuildInfo::current(),
            routes: ServerInfo::routes_from(&routes),
            custom: serde_json::Value::Null,
        });
        ctx.shared_store.insert(BootTime::now());
        ctx.shared_store.insert(MetricsHook(|_ctx| {
            "# TYPE myapp_answer gauge\nmyapp_answer 42\n".to_string()
        }));

        let app = axum::Router::new()
            .route("/_metrics", get(monitoring::metrics))
            .with_state(ctx);

        let req = axum::http::Request::builder()
            .uri("/_metrics")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        let response = app.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .unwrap()
                .to_str()
                .unwrap(),
            "text/plain; version=0.0.4; charset=utf-8"
        );

        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).expect("valid utf-8");

        // Core metrics.
        assert!(text.contains("loco_build_info{"));
        assert!(text.contains("version=\"1.2.3\""));
        assert!(text.contains("loco_routes_total "));
        assert!(text.contains("loco_uptime_seconds "));
        // Application-provided metrics are appended.
        assert!(text.contains("myapp_answer 42"));
    }

    // buildcollab: monitoring endpoint security
    async fn monitoring_app(
        configure: impl FnOnce(&mut loco_rs::config::Monitoring),
    ) -> axum::Router {
        use loco_rs::metrics::{BootTime, MetricsHook};
        use loco_rs::server_info::{BuildInfo, ServerInfo};

        let mut ctx = tests_cfg::app::get_app_context().await;
        configure(&mut ctx.config.server.monitoring);
        let routes = loco_rs::controller::AppRoutes::with_default_routes();
        ctx.shared_store.insert(ServerInfo {
            name: "test_app".to_string(),
            version: "1.2.3".to_string(),
            environment: ctx.environment.to_string(),
            build: BuildInfo::current(),
            routes: ServerInfo::routes_from(&routes),
            custom: serde_json::Value::Null,
        });
        ctx.shared_store.insert(BootTime::now());
        ctx.shared_store.insert(MetricsHook(|_| String::new()));
        axum::Router::new()
            .route("/_metrics", get(monitoring::metrics))
            .route("/_server", get(monitoring::server_info))
            .route("/_ping", get(monitoring::ping))
            .with_state(ctx)
    }

    async fn status_of(app: &axum::Router, uri: &str, auth: Option<&str>) -> u16 {
        let mut req = axum::http::Request::builder().uri(uri).method("GET");
        if let Some(auth) = auth {
            req = req.header("authorization", auth);
        }
        app.clone()
            .oneshot(req.body(axum::body::Body::empty()).unwrap())
            .await
            .unwrap()
            .status()
            .as_u16()
    }

    #[tokio::test]
    async fn endpoints_are_open_without_a_token() {
        let app = monitoring_app(|_| {}).await;
        assert_eq!(status_of(&app, "/_metrics", None).await, 200);
        assert_eq!(status_of(&app, "/_server", None).await, 200);
    }

    #[tokio::test]
    async fn token_is_required_on_metrics_and_server_info() {
        let app = monitoring_app(|m| m.token = Some("s3cret-token".into())).await;
        for uri in ["/_metrics", "/_server"] {
            // No header, wrong token, wrong scheme, empty bearer, near miss.
            assert_eq!(status_of(&app, uri, None).await, 401, "{uri} no header");
            assert_eq!(
                status_of(&app, uri, Some("Bearer nope")).await,
                401,
                "{uri} wrong token"
            );
            assert_eq!(
                status_of(&app, uri, Some("Basic s3cret-token")).await,
                401,
                "{uri} wrong scheme"
            );
            assert_eq!(
                status_of(&app, uri, Some("Bearer ")).await,
                401,
                "{uri} empty"
            );
            assert_eq!(
                status_of(&app, uri, Some("Bearer s3cret-token-and-more")).await,
                401,
                "{uri} longer token"
            );
            assert_eq!(
                status_of(&app, uri, Some("Bearer s3cret-toke")).await,
                401,
                "{uri} prefix"
            );
            // Correct token (scheme is case-insensitive).
            assert_eq!(
                status_of(&app, uri, Some("Bearer s3cret-token")).await,
                200,
                "{uri} with token"
            );
            assert_eq!(
                status_of(&app, uri, Some("bearer s3cret-token")).await,
                200,
                "{uri} lowercase scheme"
            );
        }
    }

    #[tokio::test]
    async fn unauthorized_response_challenges_with_bearer() {
        let app = monitoring_app(|m| m.token = Some("t".into())).await;
        let res = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/_metrics")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), 401);
        assert_eq!(res.headers()["www-authenticate"], "Bearer");
    }

    #[tokio::test]
    async fn blank_token_means_open() {
        let app = monitoring_app(|m| m.token = Some("   ".into())).await;
        assert_eq!(status_of(&app, "/_metrics", None).await, 200);
    }

    #[tokio::test]
    async fn disabled_endpoints_answer_not_found_even_with_the_token() {
        let app = monitoring_app(|m| {
            m.token = Some("tok".into());
            m.metrics.enable = false;
        })
        .await;
        assert_eq!(status_of(&app, "/_metrics", None).await, 404);
        assert_eq!(status_of(&app, "/_metrics", Some("Bearer tok")).await, 404);
        // The other endpoint is unaffected.
        assert_eq!(status_of(&app, "/_server", Some("Bearer tok")).await, 200);

        let app = monitoring_app(|m| m.server_info.enable = false).await;
        assert_eq!(status_of(&app, "/_server", None).await, 404);
        assert_eq!(status_of(&app, "/_metrics", None).await, 200);
    }

    #[tokio::test]
    async fn health_endpoints_stay_open_with_a_token() {
        let app = monitoring_app(|m| {
            m.token = Some("tok".into());
            m.metrics.enable = false;
            m.server_info.enable = false;
        })
        .await;
        assert_eq!(status_of(&app, "/_ping", None).await, 200);
    }

    #[test]
    fn token_is_redacted_in_debug_and_not_serialized() {
        let monitoring = loco_rs::config::Monitoring {
            token: Some("super-secret".into()),
            ..Default::default()
        };
        assert!(!format!("{monitoring:?}").contains("super-secret"));
        assert!(!serde_json::to_string(&monitoring)
            .unwrap()
            .contains("super-secret"));
    }

    #[test]
    fn monitoring_config_deserializes_with_defaults() {
        let m: loco_rs::config::Monitoring = serde_yaml::from_str(
            "token: abc\nmetrics: { enable: false }\nqueue_sample_interval_secs: 5",
        )
        .unwrap();
        assert_eq!(m.token(), Some("abc"));
        assert!(!m.metrics.enable);
        assert!(m.server_info.enable);
        assert!(m.http_metrics);
        assert_eq!(m.queue_sample_interval_secs, 5);
        let empty: loco_rs::config::Monitoring = serde_yaml::from_str("token: ''").unwrap();
        assert_eq!(empty.token(), None);
    }

    #[cfg(not(feature = "with-db"))]
    #[tokio::test]
    async fn readiness_no_features() {
        let ctx = tests_cfg::app::get_app_context().await;

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[cfg(feature = "with-db")]
    #[tokio::test]
    async fn readiness_with_db_success() {
        let ctx = tests_cfg::app::get_app_context().await;

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[cfg(feature = "with-db")]
    #[tokio::test]
    async fn readiness_with_db_failure() {
        let mut ctx = tests_cfg::app::get_app_context().await;
        ctx.db = fail_connection().await;

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 503);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], false);
    }

    #[cfg(feature = "cache_inmem")]
    #[tokio::test]
    async fn readiness_with_cache_inmem() {
        let mut ctx = tests_cfg::app::get_app_context().await;

        ctx.cache = cache::drivers::inmem::new(&loco_rs::config::InMemCacheConfig {
            max_capacity: 32 * 1024 * 1024,
        })
        .into();

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[cfg(feature = "cache_redis")]
    #[tokio::test]
    async fn readiness_with_cache_redis_success() {
        let (redis_url, _container) = setup_redis_container().await;
        let mut ctx = tests_cfg::app::get_app_context().await;

        // Create Redis cache driver and assign to ctx.cache
        let redis_cache = cache::drivers::redis::new(&config::RedisCacheConfig {
            uri: redis_url,
            max_size: 10,
        })
        .await
        .expect("Failed to create Redis cache");
        ctx.cache = redis_cache.into();

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[cfg(feature = "cache_redis")]
    #[tokio::test]
    async fn readiness_with_cache_redis_failure() {
        let mut ctx = tests_cfg::app::get_app_context().await;
        let failour_redis_url = "redis://127.0.0.2:0";
        // Force config to Redis to ensure ping path executes, but swap driver to Null (which errors on ping)
        ctx.config.cache = config::CacheConfig::Redis(loco_rs::config::RedisCacheConfig {
            uri: failour_redis_url.to_string(),
            max_size: 10,
        });
        // Create Redis cache driver and assign to ctx.cache
        ctx.cache = cache::drivers::redis::new(&config::RedisCacheConfig {
            uri: failour_redis_url.to_string(),
            max_size: 10,
        })
        .await
        .expect("Failed to create Redis cache")
        .into();

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 503);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], false);
    }

    #[tokio::test]
    async fn readiness_with_queue_not_present() {
        let mut ctx = tests_cfg::app::get_app_context().await;
        // simulate background queue mode with a no-op provider
        ctx.config.workers.mode = config::WorkerMode::BackgroundQueue;
        ctx.queue_provider = Some(std::sync::Arc::new(bgworker::Queue::empty()));

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 200);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], true);
    }

    #[cfg(feature = "worker_redis")]
    #[tokio::test]
    async fn readiness_with_queue_present_failure() {
        let mut ctx = tests_cfg::app::get_app_context().await;

        // Configure Redis queue with invalid URL to trigger failure
        let failure_redis_url = "redis://127.0.0.2:0";
        ctx.config.workers.mode = config::WorkerMode::BackgroundQueue;
        ctx.config.queue = Some(config::QueueConfig::Redis(config::RedisQueueConfig {
            uri: failure_redis_url.to_string(),
            dangerously_flush: false,
            queues: None,
            num_workers: 1,
            reaper: None,
        }));

        // Create Redis queue provider directly with failing Redis connection
        ctx.queue_provider = Some(std::sync::Arc::new(
            bgworker::redis::create_provider(&config::RedisQueueConfig {
                uri: failure_redis_url.to_string(),
                dangerously_flush: false,
                queues: None,
                num_workers: 1,
                reaper: None,
            })
            .await
            .expect("Failed to create Redis queue provider"),
        ));

        // Create a router with the readiness route
        let router = axum::Router::new()
            .route("/_readiness", get(monitoring::readiness))
            .with_state(ctx);

        // Create a request
        let req = axum::http::Request::builder()
            .uri("/_readiness")
            .method("GET")
            .body(axum::body::Body::empty())
            .unwrap();

        // Test the router directly using oneshot
        let response = router.oneshot(req).await.unwrap();
        assert_eq!(response.status(), 503);

        // Get the response body
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let res_json: Value = serde_json::from_slice(&body).expect("Valid JSON response");
        assert_eq!(res_json["ok"], false);
    }
}
