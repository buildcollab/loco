---
title: Monitor your app
description: The built-in health, /_server and /_metrics endpoints, how to protect them with a token, the metric families Loco emits, and OTLP trace export.
sidebar:
  order: 19
---

Goal: expose liveness, readiness, a server manifest and Prometheus metrics from a Loco app.

`AppRoutes::with_default_routes()` mounts five endpoints:

| Route | Returns |
|---|---|
| `/_ping` | `{"ok": true}` |
| `/_health` | `{"ok": true}` |
| `/_readiness` | Checks the database, cache and queue and answers `200` or `503`. |
| `/_server` | A JSON manifest of the running server. |
| `/_metrics` | Metrics in the Prometheus text format. |

`/_server` lists every route of the app, so protect it and `/_metrics` with a token, or keep them on your monitoring network.

## Secure the endpoints

```yaml
server:
  monitoring:
    http_metrics: true                  # install the request-metrics layer (default)
    queue_sample_interval_secs: 15      # queue depth sampler; 0 turns it off
    token: {{ get_env(name="MONITORING_TOKEN", default="") }}
    metrics: { enable: true }           # false: /_metrics answers 404
    server_info: { enable: true }       # false: /_server answers 404
```

With a non-empty `token`, `/_server` and `/_metrics` require `Authorization: Bearer <token>`; a missing or wrong token gets `401` with `WWW-Authenticate: Bearer`. The comparison is constant-time. An empty or blank token leaves them open, which suits local development. A disabled endpoint answers `404` whatever the token. `/_ping`, `/_health` and `/_readiness` are never protected, so load-balancer checks keep working. The token is redacted from `Debug` output and never serialised.

## The server manifest

`/_server` returns the application name and version, the environment, the registered routes, and build metadata baked in by the build script: the `loco-rs` version, the `rustc` version, the build profile and the target triple. Add your own fields by overriding `Hooks::server_info_extras`; the value appears under `custom`:

```rust
fn server_info_extras(_ctx: &AppContext) -> serde_json::Value {
    serde_json::json!({ "region": std::env::var("REGION").unwrap_or_default() })
}
```

## Metrics

`/_metrics` renders the process-wide registry: Loco's own families (below), then whatever `Hooks::metrics` returns. Loco installs the HTTP layer itself, so apps no longer call `metrics::http::track` or `HttpMetrics::install`; those remain as deprecated shims that cannot double count. Lines your hook emits for a family Loco already produced are dropped.

| Family | Type | Labels |
|---|---|---|
| `loco_build_info`, `loco_routes_total`, `loco_uptime_seconds`, `loco_start_time_seconds` | gauge | build_info has version, loco_version, rustc_version, profile, target, environment |
| `loco_instance_info` | gauge (=1) | `instance` (from `LOCO_INSTANCE_ID`, else `HOSTNAME`, else a boot UUID) |
| `loco_http_requests_total` | counter | `method`, `path`, `status` |
| `loco_http_request_duration_seconds` | histogram | `method`, `path` |
| `loco_http_requests_in_flight` | gauge | |
| `loco_runtime_workers`, `loco_runtime_alive_tasks`, `loco_runtime_global_queue_depth` | gauge | |
| `loco_db_pool_connections` | gauge | `pool` (app, queue), `state` (idle, in_use) |
| `loco_db_pool_max_connections` | gauge | `pool` |
| `loco_queue_jobs` | gauge, sampled | `status` |
| `loco_queue_oldest_queued_age_seconds` | gauge, sampled | |
| `loco_queue_jobs_processed_total` | counter | `worker`, `outcome` (ok, error) |
| `loco_queue_job_duration_seconds`, `loco_queue_job_wait_seconds` | histogram | `worker` |
| `loco_agui_runs_total`, `loco_agui_run_duration_seconds` | counter, histogram | `agent`, `outcome` |
| `loco_agui_runs_active` | gauge | |
| `loco_agui_llm_requests_total`, `loco_agui_llm_request_duration_seconds` | counter, histogram | `model`, `outcome` |
| `loco_agui_tokens_total` | counter | `model`, `kind` (input, output, cached) |
| `loco_agui_tool_calls_total`, `loco_agui_tool_duration_seconds` | counter, histogram | `tool`, `outcome` |
| `loco_cable_connections` | gauge | `channel` |
| `loco_cable_messages_total` | counter | `channel` |
| `loco_metrics_dropped_series_total` | counter | `family` |

The agui families appear with the `agui` feature, the cable families with `cable`. Queue depth is sampled from the queue table by a background task (Postgres and SQLite queues; Redis is not sampled) and is identical on every replica, so query it with `max`, never `sum`.

**Label rules.** `path` is the matched route template (`/users/{id}`); a request that matched no route is labelled `unmatched`, never its raw URI, so random URLs cannot grow the registry. Unknown HTTP methods become `OTHER`. Do not label with ids. Each family holds at most 500 series; further label sets fold into an all-`other` series and increase `loco_metrics_dropped_series_total{family}`.

Add your own families through the registry or by rendering text from `Hooks::metrics`:

```rust
use loco_rs::metrics::registry::registry;

static ORDERS: std::sync::LazyLock<std::sync::Arc<loco_rs::metrics::registry::Counter>> =
    std::sync::LazyLock::new(|| registry().counter("myapp_orders_total", "Orders placed.", &["tier"]));

ORDERS.inc(&["pro"]);
```

## Trace export (`otel` feature)

The `otel` feature exports `tracing` spans over OTLP/HTTP (protobuf). Metrics stay pull-based on `/_metrics`; Loco no longer ships a Prometheus exporter or a `MetricsLayer`.

```yaml
telemetry:
  service_name: portal                  # default: Hooks::app_name()
  resource:
    deployment.environment: production
  traces:
    enable: true
    endpoint: http://127.0.0.1:4318     # /v1/traces is appended
    protocol: http/protobuf
    headers: {}                          # for direct-to-vendor export
    sample_ratio: 1.0                    # ParentBased(TraceIdRatio)
    timeout_ms: 10000
```

Loco's logger initialisation builds the provider and adds the layer, so do not override `Hooks::init_logger` just to export traces. Spans that pass the log filter are exported: request spans, `agui.run_turn`, and a `job.perform` span around each job attempt. Set `logger.override_filter` to keep spans from other crates. The standard `OTEL_*` variables (`OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_SAMPLER`, `OTEL_SERVICE_NAME`, `OTEL_RESOURCE_ATTRIBUTES`) take precedence over the config. Resource attributes default to `service.name`, `service.version`, `deployment.environment` and `service.instance.id`. Spans are flushed when the server stops.
