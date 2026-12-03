---
title: Monitor your app
description: The built-in /_ping, /_health, /_readiness, /_server and /_metrics endpoints, and how to add your own server info and Prometheus metrics.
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

`/_server` and `/_metrics` carry no authentication, and `/_server` lists every route of the app. Expose them to your monitoring network only (at the proxy or load balancer), not to the internet.

## The server manifest

`/_server` returns the application name and version, the environment, the registered routes, and build metadata baked in by the build script: the `loco-rs` version, the `rustc` version, the build profile and the target triple. Add your own fields by overriding `Hooks::server_info_extras`; the value appears under `custom`:

```rust
fn server_info_extras(_ctx: &AppContext) -> serde_json::Value {
    serde_json::json!({ "region": std::env::var("REGION").unwrap_or_default() })
}
```

## Metrics

`/_metrics` always emits `loco_build_info`, `loco_routes_total`, `loco_uptime_seconds` and `loco_start_time_seconds`, then appends whatever `Hooks::metrics` returns. That hook runs on every scrape, so values can be live:

```rust
fn metrics(ctx: &AppContext) -> String {
    let mut out = loco_rs::metrics::http::render(ctx);
    out.push_str(&loco_rs::metrics::runtime::render());
    out
}

async fn after_routes(router: AxumRouter, ctx: &AppContext) -> Result<AxumRouter> {
    let http = loco_rs::metrics::http::HttpMetrics::install(ctx);
    Ok(router.layer(axum::middleware::from_fn_with_state(
        http,
        loco_rs::metrics::http::track,
    )))
}
```

`metrics::http` counts requests, times them in a histogram and tracks requests in flight, labelled by method, matched route template (`/users/{id}`, so label cardinality stays bounded) and status. `metrics::runtime` reports Tokio worker count, alive tasks and the global queue depth. Neither adds a dependency. For richer metrics, render your own registry from the hook, or use the `otel` feature.

## OpenTelemetry (`otel` feature)

Enable the `otel` feature to route metrics through OpenTelemetry. Loco builds a meter provider with a Prometheus pull exporter at startup and renders its registry on `/_metrics`, after the core metrics and before your `Hooks::metrics` output. It also installs a `tracing` layer, so ordinary events become metrics:

```rust
tracing::info!(monotonic_counter.orders_placed = 1_u64, tier = "pro");
tracing::info!(histogram.job_duration_seconds = elapsed.as_secs_f64());
```

For HTTP metrics on native instruments, install `loco_rs::metrics::otel::HttpMetrics` and the `loco_rs::metrics::otel::track` middleware in `after_routes`, the same way as `metrics::http` above. Do not use both: they report overlapping series.
