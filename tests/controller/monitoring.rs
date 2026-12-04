//! `server.monitoring` and the `/_metrics` registry through a booted app.

use std::collections::BTreeSet;

use loco_rs::{
    boot::{self, StartMode},
    prelude::*,
    tests_cfg::{self, db::AppHook},
};

use crate::infra_cfg;

async fn boot_app(tweak: impl FnOnce(&mut AppContext)) -> (tokio::task::JoinHandle<()>, String) {
    let mut ctx: AppContext = tests_cfg::app::get_app_context().await;
    tweak(&mut ctx);
    let booted = boot::run_app::<AppHook>(&StartMode::ServerOnly, ctx)
        .await
        .expect("boot");
    let port = get_available_port().await;
    let handle = infra_cfg::server::start_from_boot(booted, Some(port)).await;
    (
        handle,
        get_base_url_port(port).trim_end_matches('/').to_owned(),
    )
}

fn with_token(ctx: &mut AppContext) {
    ctx.config.server.monitoring.token = Some("s3cret".to_owned());
}

#[tokio::test]
async fn token_protects_metrics_and_server_info_but_not_health() {
    let (handle, base) = boot_app(with_token).await;
    let client = reqwest::Client::new();

    for path in ["/_metrics", "/_server"] {
        let res = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(res.status(), 401, "{path} without a token");
        assert_eq!(res.headers()["www-authenticate"], "Bearer");

        let res = client
            .get(format!("{base}{path}"))
            .bearer_auth("wrong")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 401, "{path} with a wrong token");

        let res = client
            .get(format!("{base}{path}"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 200, "{path} with the token");
    }

    for path in ["/_ping", "/_health", "/_readiness"] {
        let res = client.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(res.status(), 200, "{path} stays open");
    }
    handle.abort();
}

#[tokio::test]
async fn disabled_endpoints_are_404_even_with_the_token() {
    let (handle, base) = boot_app(|ctx| {
        with_token(ctx);
        ctx.config.server.monitoring.metrics.enable = false;
        ctx.config.server.monitoring.server_info.enable = false;
    })
    .await;
    let client = reqwest::Client::new();
    for path in ["/_metrics", "/_server"] {
        let res = client
            .get(format!("{base}{path}"))
            .bearer_auth("s3cret")
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404, "{path} disabled");
    }
    let res = client.get(format!("{base}/_ping")).send().await.unwrap();
    assert_eq!(res.status(), 200);
    handle.abort();
}

#[tokio::test]
async fn random_404s_collapse_into_one_unmatched_series() {
    let (handle, base) = boot_app(|_| {}).await;
    let client = reqwest::Client::new();

    for i in 0..100 {
        let res = client
            .get(format!("{base}/no/such/{i}/{}", uuid::Uuid::new_v4()))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), 404);
    }
    let body = client
        .get(format!("{base}/_metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    let paths: BTreeSet<&str> = body
        .lines()
        .filter(|l| l.starts_with("loco_http_requests_total{") && l.contains("status=\"404\""))
        .filter_map(|l| l.split("path=\"").nth(1)?.split('"').next())
        .collect();
    // The registry is process-wide, so sibling tests may add known routes.
    assert!(paths.contains("unmatched"), "{body}");
    assert!(paths.iter().all(|p| !p.contains("no/such")), "{body}");
    let unmatched_404 = body
        .lines()
        .filter(|l| l.starts_with("loco_http_requests_total{") && l.contains("path=\"unmatched\""))
        .count();
    assert_eq!(unmatched_404, 1, "one series for every 404 URL: {body}");
    assert!(!body.contains("/no/such"), "raw paths must never be labels");
    // Known routes keep their template.
    assert!(body.contains("path=\"/_ping\"") || body.contains("path=\"/_metrics\""));
    handle.abort();
}

#[tokio::test]
async fn metrics_expose_instance_runtime_and_pool_families() {
    let (handle, base) = boot_app(|_| {}).await;
    let client = reqwest::Client::new();
    client.get(format!("{base}/_ping")).send().await.unwrap();
    let body = client
        .get(format!("{base}/_metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for family in [
        "loco_instance_info",
        "loco_http_requests_total",
        "loco_http_request_duration_seconds_bucket",
        "loco_http_requests_in_flight",
        "loco_build_info",
    ] {
        assert!(body.contains(family), "missing {family}:\n{body}");
    }
    if let Ok(out) = std::env::var("LOCO_METRICS_SAMPLE_OUT") {
        std::fs::write(out, &body).expect("write sample");
    }
    handle.abort();
}

/// Writes the reference `/_metrics` payload used by the observability design
/// doc and by loco-admin's fixtures: `LOCO_METRICS_SAMPLE_OUT=<file> cargo test
/// --features agui,cable --test mod monitoring::sample`.
///
/// HTTP, instance, runtime, DB pool and build families come from a booted app.
/// Queue, agui and cable activity is driven through the public recorders, the
/// same calls the worker, agent runtime and cable transport make.
#[cfg(all(feature = "agui", feature = "cable"))]
#[tokio::test]
async fn sample_payload_has_every_family() {
    use std::time::Duration;

    use loco_rs::{
        agui::provider::Usage,
        metrics::{agui as m_agui, cable as m_cable, queue as m_queue},
    };

    let (handle, base) = boot_app(|_| {}).await;
    let client = reqwest::Client::new();
    for path in [
        "/_ping",
        "/_ping",
        "/_health",
        "/missing/page",
        "/other/9f1c",
    ] {
        client.get(format!("{base}{path}")).send().await.unwrap();
    }

    m_queue::publish(&m_queue::QueueStats {
        by_status: vec![
            ("queued".to_owned(), 12),
            ("processing".to_owned(), 2),
            ("completed".to_owned(), 340),
            ("failed".to_owned(), 3),
        ],
        oldest_queued_age_secs: Some(4.5),
    });
    m_queue::record_wait("SendEmail", Duration::from_millis(40));
    m_queue::record_job("SendEmail", Duration::from_millis(220), true);
    m_queue::record_job("SendEmail", Duration::from_millis(900), false);
    m_queue::record_job("ReportBuilder", Duration::from_secs(7), true);

    let run = m_agui::RunGuard::start("support");
    m_agui::record_llm(
        "claude-sonnet",
        Duration::from_millis(1800),
        "ok",
        Some(&Usage {
            input_tokens: 1200,
            output_tokens: 310,
            cached_tokens: 800,
            cache_write_tokens: 0,
        }),
    );
    m_agui::record_tool("search_docs", Duration::from_millis(120), true);
    run.finish(m_agui::RunResult::Success);
    drop(run);

    let _ws = m_cable::ConnectionGuard::open("ChatChannel".to_owned());
    m_cable::record_publish("chat:room-1");
    m_cable::record_publish("chat:room-2");

    let body = client
        .get(format!("{base}/_metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for family in [
        "loco_build_info",
        "loco_instance_info",
        "loco_runtime_workers",
        "loco_db_pool_connections",
        "loco_http_requests_total",
        "loco_http_request_duration_seconds_bucket",
        "loco_http_requests_in_flight",
        "loco_queue_jobs{",
        "loco_queue_oldest_queued_age_seconds",
        "loco_queue_jobs_processed_total",
        "loco_queue_job_duration_seconds_bucket",
        "loco_queue_job_wait_seconds_bucket",
        "loco_agui_runs_total",
        "loco_agui_run_duration_seconds_bucket",
        "loco_agui_runs_active",
        "loco_agui_llm_requests_total",
        "loco_agui_tokens_total",
        "loco_agui_tool_calls_total",
        "loco_cable_connections",
        "loco_cable_messages_total",
    ] {
        assert!(body.contains(family), "missing {family}:\n{body}");
    }
    if let Ok(out) = std::env::var("LOCO_METRICS_SAMPLE_OUT") {
        std::fs::write(out, &body).expect("write sample");
    }
    handle.abort();
}
