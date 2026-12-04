---
title: Observability design
description: "Design and as-built notes for loco metrics, trace export and the /_metrics sample."
sidebar:
  order: 90
---

Status: loco parts of Phase A and Phase B are built (see "What was built in loco" below). Portal and loco-admin work is not part of this repository.
Code read: loco trial merge (`scratchpad/loco-trial`, v1.4.0 + fork), portal `a2aee01`, loco-admin `b427f6f`.

## 0. What is true today (findings that shape the design)

| # | Finding | Where |
|---|---|---|
| F1 | `/_metrics` and `/_server` are always mounted, with **no auth and no config toggle**. Portal's ALB is public with a single target group and no path rules, so both are internet-readable in prod (`/_server` lists every route and version). | loco `src/controller/monitoring.rs` `routes()`; portal `infra/terraform/modules/service/alb.tf`; `docs/aws-migration.md:267` |
| F2 | Both HTTP helpers label unmatched requests with the **raw URI path**. Portal serves an SPA with a static fallback, so every 404/asset URL becomes a new series: unbounded memory, attacker-controllable. | loco `src/metrics/http.rs` `track`, `src/metrics/otel.rs` `track` |
| F3 | `Hooks::metrics` is a sync `fn(&AppContext) -> String`. It cannot query the DB, so queue depth needs a background sampler. | loco `src/metrics/mod.rs` `MetricsHook` |
| F4 | Portal runs 1 (dev/staging) or 2-6 (prod) Fargate tasks behind the ALB, workers in-process. A scrape through the ALB hits a random task. | `docs/aws-migration.md:42` |
| F5 | Portal exports traces only, straight to AppSignal, 100% sampled, with the **push API key as a resource attribute**. It overrides `init_logger`, bypassing loco's logger. | portal `src/appsignal.rs` |
| F6 | `admin_request_metrics` has a migration and entity but **no writer and no reader**. | portal `src/models/admin_request_metrics.rs`; `docs/launch-checklist.md:307` |
| F7 | loco-admin's parser caps each family at 50 samples and treats `_bucket/_sum/_count` as separate families, so RED numbers cannot be computed from it. Scrapes send no auth header. No chart library. | loco-admin `src/servers.rs` |
| F8 | loco-admin `/api/servers`, `/api/jobs*`, `/api/scheduler` take no `auth::JWT` extractor. Only `/api/auth/current` does. | loco-admin `src/controllers/*.rs` |
| F9 | Portal has about 330 routes. A per-route latency histogram is up to ~4.6k series per task. | portal `src/controllers` |

## 1. Decisions

**D1. One path per signal.** Metrics are pull: `/_metrics` text, scraped. Traces are push: OTLP. Logs stay on stdout JSON to CloudWatch. The app never pushes metrics over OTLP; the Collector scrapes and forwards.

**D2. The dependency-free helpers win for `/_metrics`.** loco's own instrumentation (queue, agui, cable, DB pool) must work in every build, so it cannot depend on the opt-in `otel` feature. Two HTTP collectors also emit different names today (`loco_http_requests_total` vs `http_server_requests_total`), which would fork every dashboard. The `otel` feature is repurposed in Phase B to mean OTLP trace export; its Prometheus exporter, `MetricsLayer` and the `prometheus` / `opentelemetry-prometheus` deps are removed. No app enables `otel` today (portal and loco-admin both omit it), so nothing breaks.

**D3. Generic in loco, specific in portal.** Anything a second loco app would want goes in loco with a `loco_` prefix. Portal adds only `portal_*` business metrics via `Hooks::metrics`.

**D4. Securing the endpoints.** A bearer token on `/_metrics` and `/_server` (loco config), plus an ALB rule that 404s both paths publicly once scrapers are in-VPC (Phase B). `/_ping`, `/_health`, `/_readiness` stay open for health checks.

**D5. Multi-instance.** Every task reports its own counters; aggregation happens at query time. loco adds `loco_instance_info{instance="<id>"}` so a scraper going through the ALB can still bucket samples per task. Queue depth is read from the shared DB and is identical on every task: query it with `max`, never `sum`.

**D6. Backend: Grafana Cloud** (hosted Mimir + Tempo + Grafana), fed by an OTel Collector sidecar per ECS task. Rationale: at 2-6 tasks, self-hosting stateful LGTM on Fargate costs more in attention than a hosted plan costs in money; AWS AMP + AMG needs IAM Identity Center and gives no managed trace store beyond X-Ray; AppSignal has no PromQL and cannot back a Grafana dashboard. AppSignal keeps receiving traces through Collector fan-out until parity is confirmed.

**D7. loco-admin: native charts, Grafana by link.** See section 4.

**D8. Delete `admin_request_metrics`** (F6). Hourly per-route aggregates in Postgres are a worse copy of what the TSDB holds.

## 2. Metrics exposed on portal `/_metrics`

Label rules, enforced in the registry: `path` is the route template only, and unmatched requests become `path="unmatched"`. Never label by org, user, project, run, thread or job id. Each family is capped at 500 series; overflow is folded into label value `other` and counted in `loco_metrics_dropped_series_total{family}`.

| Family | Type | Labels | Owner |
|---|---|---|---|
| `loco_http_requests_total` | counter | method, path, status | loco (exists) |
| `loco_http_request_duration_seconds` | histogram | method, path (**drop status**, F9) | loco (change) |
| `loco_http_requests_in_flight` | gauge | | loco (exists) |
| `loco_runtime_{workers,alive_tasks,global_queue_depth}` | gauge | | loco (exists) |
| `loco_instance_info` | gauge=1 | instance | loco (new) |
| `loco_db_pool_connections` / `loco_db_pool_max_connections` | gauge | pool=app\|queue, state=idle\|in_use | loco (new) |
| `loco_queue_jobs` | gauge, sampled | status | loco (new) |
| `loco_queue_oldest_queued_age_seconds` | gauge, sampled | | loco (new) |
| `loco_queue_jobs_processed_total` | counter | worker, outcome=ok\|error | loco (new) |
| `loco_queue_job_duration_seconds`, `loco_queue_job_wait_seconds` | histogram | worker | loco (new) |
| `loco_agui_runs_total`, `loco_agui_run_duration_seconds` | counter, histogram | agent, outcome | loco (new) |
| `loco_agui_runs_active` | gauge | | loco (new) |
| `loco_agui_llm_requests_total`, `loco_agui_llm_request_duration_seconds` | counter, histogram | model, outcome | loco (new) |
| `loco_agui_tokens_total` | counter | model, kind=input\|output\|cached\|cache_write | loco (new) |
| `loco_agui_tool_calls_total`, `loco_agui_tool_duration_seconds` | counter, histogram | tool, outcome | loco (new) |
| `loco_cable_connections`, `loco_cable_messages_total` | gauge, counter | channel | loco (new) |
| `portal_agui_cost_usd_total` | counter | model | portal (new) |
| `portal_storage_operations_total`, `portal_storage_operation_duration_seconds` | counter, histogram | op, outcome | portal (new) |

Histogram buckets: HTTP keeps the current 11. LLM and agent-run histograms use `1, 2.5, 5, 10, 20, 40, 80, 160, 320` seconds.

## 3. OpenTelemetry export

loco gains a top-level `telemetry:` config block (Phase B). Standard `OTEL_*` env vars still override, since `opentelemetry-otlp` reads them natively.

```yaml
telemetry:
  service_name: portal                       # default: Hooks::app_name()
  resource:                                  # extra resource attributes
    deployment.environment: "{{ get_env(name='APP_ENV', default='development') }}"
    service.version: "{{ get_env(name='APP_REVISION', default='dev') }}"
  traces:
    enable: {{ get_env(name="OTEL_TRACES_ENABLE", default="false") }}
    endpoint: {{ get_env(name="OTEL_EXPORTER_OTLP_ENDPOINT", default="http://127.0.0.1:4318") }}
    protocol: http/protobuf
    headers: {}                              # name -> value, for direct-to-vendor
    sample_ratio: 1.0                        # ParentBased(TraceIdRatio)
    timeout_ms: 10000
```

`server.monitoring` (Phase A):

```yaml
server:
  monitoring:
    http_metrics: true            # auto-installs the track layer + renderer
    queue_sample_interval_secs: 15
    token: "{{ get_env(name='MONITORING_TOKEN', default='') }}"   # empty = open (dev)
    metrics: { enable: true }
    server_info: { enable: true }
```

**Coexistence with AppSignal.** The app sends vendor-neutral OTLP to the sidecar on localhost. The Collector fans out to Tempo and AppSignal, and the AppSignal pipeline alone adds the `appsignal.config.*` resource attributes, so the push key stops travelling to any other backend (F5). `src/appsignal.rs` shrinks to `http_client()` plus the panic hook; portal stops overriding `init_logger` and sets `logger.override_filter` to keep the `sea_orm` and `reqwest_tracing` spans. Until the sidecar ships, the existing direct exporter stays on behind `settings.appsignal`.

**Logs.** Not exported over OTLP. Add `trace_id` to JSON log lines so CloudWatch logs join to traces; Grafana reads CloudWatch as a data source.

### Local stack: `portal/docker-compose.observability.yml`

```yaml
services:
  otelcol:
    image: otel/opentelemetry-collector-contrib:0.115.0
    command: ["--config=/etc/otelcol/config.yaml"]
    volumes: ["./infra/observability/otelcol.local.yaml:/etc/otelcol/config.yaml:ro"]
    environment:
      PORTAL_ADDR: host.docker.internal:5150
      MONITORING_TOKEN: dev-token
      DEPLOY_ENV: development
    extra_hosts: ["host.docker.internal:host-gateway"]
    ports: ["4317:4317", "4318:4318"]
  prometheus:
    image: prom/prometheus:v3.0.1
    command: ["--config.file=/etc/prometheus/prometheus.yml", "--web.enable-remote-write-receiver"]
    volumes: ["./infra/observability/prometheus.yml:/etc/prometheus/prometheus.yml:ro"]
    ports: ["9090:9090"]
  tempo:
    image: grafana/tempo:2.6.1
    command: ["-config.file=/etc/tempo.yaml"]
    volumes: ["./infra/observability/tempo.yaml:/etc/tempo.yaml:ro"]
    ports: ["3200:3200"]
  grafana:
    image: grafana/grafana:11.4.0
    environment:
      GF_AUTH_ANONYMOUS_ENABLED: "true"
      GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
    volumes:
      - ./infra/observability/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./infra/observability/grafana/dashboards:/var/lib/grafana/dashboards:ro
    ports: ["3001:3000"]
```

`prometheus.yml` is `global: {scrape_interval: 15s}` with no scrape configs (the Collector remote-writes, as in prod). `tempo.yaml`:

```yaml
server: { http_listen_port: 3200 }
distributor: { receivers: { otlp: { protocols: { grpc: { endpoint: 0.0.0.0:4317 } } } } }
storage: { trace: { backend: local, local: { path: /var/tempo/blocks }, wal: { path: /var/tempo/wal } } }
```

### Collector: `portal/infra/observability/otelcol.local.yaml`

```yaml
receivers:
  otlp:
    protocols:
      http: { endpoint: 0.0.0.0:4318 }
      grpc: { endpoint: 0.0.0.0:4317 }
  prometheus:
    config:
      scrape_configs:
        - job_name: portal
          scrape_interval: 15s
          metrics_path: /_metrics
          authorization: { type: Bearer, credentials: "${env:MONITORING_TOKEN}" }
          static_configs:
            - targets: ["${env:PORTAL_ADDR}"]
processors:
  memory_limiter: { check_interval: 1s, limit_mib: 200 }
  batch: {}
  resource/env:
    attributes:
      - { key: deployment.environment, value: "${env:DEPLOY_ENV}", action: upsert }
exporters:
  prometheusremotewrite:
    endpoint: http://prometheus:9090/api/v1/write
    resource_to_telemetry_conversion: { enabled: true }
  otlp/tempo:
    endpoint: tempo:4317
    tls: { insecure: true }
service:
  pipelines:
    metrics:
      receivers: [prometheus]
      processors: [memory_limiter, resource/env, batch]
      exporters: [prometheusremotewrite]
    traces:
      receivers: [otlp]
      processors: [memory_limiter, resource/env, batch]
      exporters: [otlp/tempo]
```

Production (`otelcol.ecs.yaml`, sidecar container in the portal task definition) differs in four ways:

```yaml
# 1. scrape the neighbour container and name the instance after the task
static_configs:
  - targets: ["127.0.0.1:5150"]
    labels: { instance: "${env:HOSTNAME}" }
# 2. Grafana Cloud auth
extensions:
  basicauth/grafana: { client_auth: { username: "${env:GC_USER}", password: "${env:GC_TOKEN}" } }
# 3. AppSignal fan-out, key added only on this pipeline
processors:
  resource/appsignal:
    attributes:
      - { key: appsignal.config.name, value: portal, action: upsert }
      - { key: appsignal.config.environment, value: "${env:DEPLOY_ENV}", action: upsert }
      - { key: appsignal.config.push_api_key, value: "${env:APPSIGNAL_PUSH_API_KEY}", action: upsert }
      - { key: appsignal.config.language_integration, value: opentelemetry, action: upsert }
exporters:
  otlphttp/appsignal: { endpoint: https://appsignal-endpoint.net }
# 4. two trace pipelines
service:
  pipelines:
    traces/tempo:     { receivers: [otlp], processors: [memory_limiter, batch], exporters: [otlp/tempo] }
    traces/appsignal: { receivers: [otlp], processors: [memory_limiter, resource/appsignal, batch], exporters: [otlphttp/appsignal] }
```

## 4. loco-admin visibility

**(a) Near term, no TSDB.** A background sampler in loco-admin scrapes every configured server every 15 s and keeps an **in-memory ring buffer**: 2 h (480 points) per `(server, instance)` of about 14 derived series, not raw families. Not persisted in Postgres: Phase B brings a real TSDB, and a restart losing two hours of sparkline is acceptable. Derived series: request rate, 5xx ratio, p50/p95 latency (from bucket deltas), in-flight, queue depth by status, oldest queued age, job failure rate, agent runs/min, tokens/min, LLM p95, DB pool in-use ratio, alive tasks. Counter resets (value drops, or `loco_start_time_seconds` changes) restart the delta. Samples are keyed by `loco_instance_info`, so scraping through the ALB still yields correct per-task rates (D5); the fleet figure sums instances seen in the last 2 minutes.

**(b) Grafana on loco-admin: native charts in the SPA, Grafana provisioned and deep-linked, not iframed.**

| | Embedded Grafana | Native charts via backend proxy |
|---|---|---|
| Auth | Second login, or an auth proxy through loco-admin, or anonymous access | loco-admin's own JWT |
| Browser | Needs `allow_embedding`, `frame-ancestors`, cross-site cookies | Same origin |
| Public dashboards | No template variables; URL is the only secret | n/a |
| Works before Phase B | No | Yes, from the ring buffer |
| Ad-hoc exploration | Yes | No |

So: loco-admin owns the at-a-glance view (same components in Phase A and C; only the data source changes from ring buffer to Prometheus). Grafana owns exploration, reached by an "Open in Grafana" link per server card carrying `var-instance`. The proxy exposes **named queries only** (`/api/metrics/query?name=http_p95&window=1h`), never raw PromQL, so a loco-admin session cannot run arbitrary queries with the Grafana Cloud token.

### Grafana dashboard to provision: `portal/infra/observability/grafana/dashboards/portal-overview.json`

Variables: `env` (`label_values(loco_build_info, environment)`), `instance` (multi, all).

| Row | Panel | PromQL |
|---|---|---|
| HTTP | Request rate | `sum(rate(loco_http_requests_total{instance=~"$instance"}[5m]))` |
| | 5xx ratio | `sum(rate(loco_http_requests_total{status=~"5.."}[5m])) / sum(rate(loco_http_requests_total[5m]))` |
| | p50 / p95 / p99 | `histogram_quantile(0.95, sum by (le) (rate(loco_http_request_duration_seconds_bucket[5m])))` |
| | Slowest 10 routes (table) | `topk(10, histogram_quantile(0.95, sum by (le, path) (rate(loco_http_request_duration_seconds_bucket[15m]))))` |
| | In flight, by instance | `loco_http_requests_in_flight` |
| Queue | Depth by status | `max by (status) (loco_queue_jobs)` |
| | Oldest queued age | `max(loco_queue_oldest_queued_age_seconds)` |
| | Failures/min by worker | `sum by (worker) (rate(loco_queue_jobs_processed_total{outcome="error"}[5m])) * 60` |
| | Job p95 by worker | `histogram_quantile(0.95, sum by (le, worker) (rate(loco_queue_job_duration_seconds_bucket[15m])))` |
| Agents | Runs/min by outcome | `sum by (outcome) (rate(loco_agui_runs_total[5m])) * 60` |
| | Active runs | `sum(loco_agui_runs_active)` |
| | LLM p95 by model | `histogram_quantile(0.95, sum by (le, model) (rate(loco_agui_llm_request_duration_seconds_bucket[15m])))` |
| | Tokens/min by kind | `sum by (kind) (rate(loco_agui_tokens_total[5m])) * 60` |
| | Cost per hour | `sum(rate(portal_agui_cost_usd_total[1h])) * 3600` |
| | Tool errors by tool | `sum by (tool) (rate(loco_agui_tool_calls_total{outcome="error"}[15m]))` |
| Runtime | DB pool in use | `sum by (pool) (loco_db_pool_connections{state="in_use"}) / sum by (pool) (loco_db_pool_max_connections)` |
| | Alive tasks | `loco_runtime_alive_tasks` |
| | Cable connections | `sum by (channel) (loco_cable_connections)` |
| | Uptime / version | `loco_uptime_seconds`, `loco_build_info` |

Alerts to add in the same PR: 5xx ratio > 2% for 5 m; oldest queued age > 300 s; DB pool in use > 90% for 5 m; `up == 0`.

## 5. Phased plan

Sequencing: loco work lands on top of the 1.4.0 rebase (`claude/trusting-lovelace-5aj31z`) once that merges. loco-admin's fork bump is a prerequisite for its Phase A.

### Phase A: ship now, no new infra

**loco**
- `src/metrics/registry.rs` (new): global counter/gauge/histogram registry with the 500-series cap; rendered by `metrics::render`.
- `src/metrics/http.rs`: `unmatched` label (F2); histogram loses `status`. Apply the same fix to `otel.rs` `track` while it still exists.
- `src/metrics/{queue,db,instance}.rs` (new): 15 s queue sampler spawned at boot when a Postgres queue is configured; pool gauges; `loco_instance_info` from `HOSTNAME`, else a boot UUID.
- `src/bgworker/mod.rs`, `src/agui/{runtime,provider,tool}.rs`, `src/cable/mod.rs`: record into the registry.
- `src/config/`: `server.monitoring`. `src/controller/monitoring.rs`: token check (constant-time compare, 401) and enable flags on `/_metrics` and `/_server`. `src/boot.rs`: auto-install the HTTP layer when `http_metrics: true`.
- Tests: request then `/_metrics` contains `loco_http_requests_total{method="GET",path="/x/{id}",status="200"}`; 100 distinct 404 URLs produce exactly one `unmatched` series; 401 without token and 200 with; `enable: false` returns 404; cap test asserts overflow lands in `other`; queue test enqueues 3 jobs and sees `loco_queue_jobs{status="queued"} 3`; agui test with the mock provider asserts `loco_agui_tokens_total`.

**portal**
- `config/*.yaml`: `server.monitoring`; `MONITORING_TOKEN` in `infra/terraform/modules/secrets`.
- `src/app.rs`: `after_context` fails boot in production when the token is empty; `fn metrics` renders `portal_*`.
- `src/metrics.rs` (new): cost and storage instruments.
- Migration dropping `admin_request_metrics`, plus entity and model removal (D8).
- Tests: `tests/requests/metrics.rs` asserting the families in section 2 appear after one API call and one enqueued job; token test.

**loco-admin**
- Bump the fork rev. Add `auth::JWT` to every `/api/*` controller except auth (F8).
- `src/servers.rs`: optional `token_env` per server sent as a bearer header; parser groups histogram suffixes under the base family and drops the 50-sample cap server-side (keep a cap on the API response).
- `src/metrics_store.rs` (new): ring buffer, delta and quantile maths. `src/initializers/sampler.rs` (new).
- `src/controllers/servers.rs`: `GET /api/servers/{id}/timeseries?window=`, `GET /api/metrics/overview`.
- Frontend: add `uplot`; `components/Sparkline.tsx`; RED tiles and sparklines in `pages/Servers.tsx`; fleet tiles in `pages/Overview.tsx`.
- Tests: parser units (histogram grouping, escaped labels, `+Inf`, more than 50 samples); store units (rate from two samples, reset handling, p95 from known buckets, two instances behind one URL); request test against a stub server.
- e2e `scripts/e2e-observability.sh`: boot portal and loco-admin locally, send 20 requests, assert `/api/metrics/overview` reports a request rate above zero for portal.

Acceptance: `curl` on prod `/_metrics` without the token returns 401; the loco-admin Servers page shows rate, error ratio, p95, queue depth and agent runs with 2 h of history per task; no family exceeds 500 series after a soak with random URLs.

### Phase B: OTel export and the stack

**loco**: `telemetry` config; `src/telemetry/mod.rs` builds the OTLP tracer provider and a `tracing-opentelemetry` layer inside `logger::init_for_app`, flushes on shutdown. `otel` feature becomes `opentelemetry` + `opentelemetry_sdk` + `opentelemetry-otlp` + `tracing-opentelemetry`; Prometheus exporter and `MetricsLayer` deleted (D2). Spans added on job execution; `agui.run_turn` spans already exist. Test: an in-memory span exporter receives a span with `service.name` and the configured resource attributes; `sample_ratio: 0` exports nothing.

**portal**: enable loco `otel`; slim `src/appsignal.rs`; drop the `init_logger` override; `docker-compose.observability.yml` and `infra/observability/*`; Terraform: Collector sidecar in `modules/service/ecs.tf`, Grafana Cloud secrets, ALB listener rule returning 404 for `/_metrics*` and `/_server*`, Cloud Map registration for the service.

**loco-admin**: `DnsResolver` in `src/servers.rs` (`{name, dns, port}` expands to one server per A record) so it scrapes tasks directly in-VPC.

Acceptance: locally, `docker compose -f docker-compose.observability.yml up` then one portal request yields a trace in Tempo and `loco_http_requests_total` in Prometheus; in staging, the same trace id is visible in both AppSignal and Tempo; public `/_metrics` returns 404.

### Phase C: dashboards

**portal**: `portal-overview.json`, alert rules, data source provisioning; the same JSON pushed to Grafana Cloud from CI.
**loco-admin**: `src/prom.rs` named-query proxy (`PROMETHEUS_URL`, `PROMETHEUS_TOKEN`); the Phase A chart components switch to it when configured and keep the ring buffer as fallback; window picker (1 h, 6 h, 24 h, 7 d); "Open in Grafana" links from `GRAFANA_URL`.

Acceptance: every panel in section 4 renders non-empty against staging; loco-admin shows 7 d history; an unknown query name returns 400.

## 6. Decisions needed from the user

| # | Question | Default if unanswered |
|---|---|---|
| Q1 | Query backend vendor and spend. Grafana Cloud free tier limits (10k series, 3 users when last checked) are close to our estimate of 3-5k series per task; expect a low paid tier. Pricing not verified for this doc. | Grafana Cloud, 30 s scrape in prod |
| Q2 | Keep AppSignal after parity? | Fan out for 30 days, then decide |
| Q3 | Remove the `otel` feature's Prometheus exporter and `MetricsLayer` from the fork (D2)? | Yes |
| Q4 | Drop `admin_request_metrics` (D8)? | Yes |
| Q5 | Where does loco-admin run in prod? No deploy config exists in its repo. Phase B assumes an ECS service in portal's VPC. | Same VPC, one replica, internal ALB or VPN |
| Q6 | Trace sampling in prod. Currently 100%. | Stay at 1.0 until cost says otherwise |
| Q7 | Is unauthenticated `/api/jobs` etc. in loco-admin intentional (F8)? It can requeue and delete jobs. | Treat as a bug; fix in Phase A |

## 7. Not verified

- Image tags in the compose file and the Grafana Cloud limits are from memory, not checked against a registry or price page.
- Whether AppSignal accepts traces whose `appsignal.config.*` attributes are added by a Collector `resource` processor rather than the SDK. Prove in staging before removing the direct exporter.
- Whether `RunParams.agent` and the tool name are reachable at every agui recording site; the `agent` label is dropped where they are not.
- For the e2e script in a cloud container: portal's migrations call `uuidv7()` (Postgres 18) and the container ships Postgres 16, so a stand-in function is needed (source: stored repo note on verifying agui changes).

## What was built in loco

Everything in this section lives in the loco fork. Where the build differs from the design above, the difference is listed.

- **Registry** (`src/metrics/registry.rs`): dependency-free counters, gauges and histograms rendered as Prometheus text, capped at 500 series per family (overflow folds into an all-`other` series and bumps `loco_metrics_dropped_series_total{family}`).
- **HTTP** (`src/metrics/http.rs`): the layer is installed automatically as the outermost layer (`server.monitoring.http_metrics`), so short-circuited requests and 404s are counted. Unmatched requests use `path="unmatched"`; unknown methods become `OTHER`. The latency histogram has `method` and `path` only. `metrics::http::track` and `HttpMetrics::install` remain as shims and cannot double count.
- **Security** (`src/controller/monitoring.rs`): `server.monitoring.token` (constant-time bearer compare, `401` plus `WWW-Authenticate: Bearer`), `metrics.enable` and `server_info.enable` (`404` when off, checked before the token). Health endpoints stay open.
- **Families**: all names and labels are exactly as in section 2 for loco-owned rows. Two choices the design left open: `loco_cable_connections{channel}` uses the channel type name, `loco_cable_messages_total{channel}` uses the topic namespace before the first `:` (`unscoped` if none); `loco_agui_runs_total` outcomes are `success`, `error`, `cancelled`, `interrupted`, and unknown tool names are labelled `unknown`.
- **Queue**: depth and oldest-age are sampled by a task spawned in `boot::start` (cancelled when `start` returns) for Postgres and SQLite queues; a Redis queue is not sampled. Job outcome and duration are recorded for every backend in `bgworker::erase_worker`; wait time is recorded in the SQL and Redis run loops. Each job attempt is wrapped in a `job.perform` span.
- **Instance id**: `LOCO_INSTANCE_ID`, then `HOSTNAME`, then a boot UUID.
- **Dedup**: lines that `Hooks::metrics` returns for a family loco already emitted are dropped.
- **Telemetry** (`otel` feature, `src/telemetry/mod.rs`, `src/config/telemetry.rs`): OTLP/HTTP protobuf only (gRPC is rejected at config load). The `telemetry:` block is as in section 3 except `service.version` and `deployment.environment` default from `Hooks::app_version()` and the Loco environment, and `resource` is a flat map. The provider is built in `logger::init_context`, which the CLI calls, so an app does not override `init_logger`. `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_EXPORTER_OTLP_TIMEOUT`, `OTEL_TRACES_SAMPLER`, `OTEL_SERVICE_NAME` and `OTEL_RESOURCE_ATTRIBUTES` override the config. Spans are flushed on shutdown. The Prometheus exporter, `MetricsLayer` and the `prometheus` and `opentelemetry-prometheus` dependencies are gone.

Not built: `trace_id` in JSON log lines, Redis queue depth sampling, OTLP over gRPC.

## Appendix A: `/_metrics` sample

Produced by a booted test app (`tests/controller/monitoring.rs`, `sample_payload_has_every_family`):

```
LOCO_METRICS_SAMPLE_OUT=sample.txt cargo test --features agui,a2a,cable_redis --test mod monitoring::sample
```

HTTP, instance, runtime, DB pool and build families come from the running app. Queue, agui and cable values were driven through the public recorders (the calls the worker, agent runtime and cable transport make) because the test app has no live queue, model or WebSocket client. The sample is a fixture: values are illustrative.

```
# HELP loco_build_info Build information about the running Loco application.
# TYPE loco_build_info gauge
loco_build_info{version="test",loco_version="1.4.0",rustc_version="rustc 1.98.1 (48a229cea 2026-09-01)",profile="debug",target="x86_64-unknown-linux-gnu",environment="test"} 1
# HELP loco_routes_total Number of routes registered in the application.
# TYPE loco_routes_total gauge
loco_routes_total 5
# HELP loco_uptime_seconds Seconds since the server booted.
# TYPE loco_uptime_seconds gauge
loco_uptime_seconds 0.049626608
# HELP loco_start_time_seconds Unix timestamp of when the server booted.
# TYPE loco_start_time_seconds gauge
loco_start_time_seconds 1796302375.9563024
# HELP loco_instance_info Identity of this process (always 1); the `instance` label tells replicas apart.
# TYPE loco_instance_info gauge
loco_instance_info{instance="2e580e6a-c703-4386-9548-50b87c8ff4a3"} 1
# HELP loco_runtime_workers Number of worker threads used by the Tokio runtime.
# TYPE loco_runtime_workers gauge
loco_runtime_workers 1
# HELP loco_runtime_alive_tasks Current number of alive tasks in the Tokio runtime.
# TYPE loco_runtime_alive_tasks gauge
loco_runtime_alive_tasks 8
# HELP loco_runtime_global_queue_depth Number of tasks in the runtime's global queue.
# TYPE loco_runtime_global_queue_depth gauge
loco_runtime_global_queue_depth 0
# HELP loco_db_pool_connections Database pool connections, by pool and state.
# TYPE loco_db_pool_connections gauge
loco_db_pool_connections{pool="app",state="idle"} 1
loco_db_pool_connections{pool="app",state="in_use"} 0
# HELP loco_db_pool_max_connections Configured maximum connections of a database pool.
# TYPE loco_db_pool_max_connections gauge
loco_db_pool_max_connections{pool="app"} 1
# HELP loco_agui_llm_request_duration_seconds LLM request duration in seconds, by model and outcome.
# TYPE loco_agui_llm_request_duration_seconds histogram
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="1"} 0
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="2.5"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="5"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="10"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="20"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="40"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="80"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="160"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="320"} 1
loco_agui_llm_request_duration_seconds_bucket{model="claude-sonnet",outcome="ok",le="+Inf"} 1
loco_agui_llm_request_duration_seconds_sum{model="claude-sonnet",outcome="ok"} 1.8
loco_agui_llm_request_duration_seconds_count{model="claude-sonnet",outcome="ok"} 1
# HELP loco_agui_llm_requests_total LLM requests, by model and outcome.
# TYPE loco_agui_llm_requests_total counter
loco_agui_llm_requests_total{model="claude-sonnet",outcome="ok"} 1
# HELP loco_agui_run_duration_seconds Agent run duration in seconds, by agent and outcome.
# TYPE loco_agui_run_duration_seconds histogram
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="1"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="2.5"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="5"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="10"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="20"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="40"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="80"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="160"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="320"} 1
loco_agui_run_duration_seconds_bucket{agent="support",outcome="success",le="+Inf"} 1
loco_agui_run_duration_seconds_sum{agent="support",outcome="success"} 0.000021622
loco_agui_run_duration_seconds_count{agent="support",outcome="success"} 1
# HELP loco_agui_runs_active Agent runs currently executing on this instance.
# TYPE loco_agui_runs_active gauge
loco_agui_runs_active 0
# HELP loco_agui_runs_total Agent runs finished, by agent and outcome.
# TYPE loco_agui_runs_total counter
loco_agui_runs_total{agent="support",outcome="success"} 1
# HELP loco_agui_tokens_total LLM tokens, by model and kind (input, output, cached, cache_write).
# TYPE loco_agui_tokens_total counter
loco_agui_tokens_total{model="claude-sonnet",kind="cached"} 800
loco_agui_tokens_total{model="claude-sonnet",kind="input"} 1200
loco_agui_tokens_total{model="claude-sonnet",kind="output"} 310
# HELP loco_agui_tool_calls_total Agent tool calls executed, by tool and outcome.
# TYPE loco_agui_tool_calls_total counter
loco_agui_tool_calls_total{tool="search_docs",outcome="ok"} 1
# HELP loco_agui_tool_duration_seconds Agent tool call duration in seconds, by tool and outcome.
# TYPE loco_agui_tool_duration_seconds histogram
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.005"} 0
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.01"} 0
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.025"} 0
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.05"} 0
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.1"} 0
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.25"} 1
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="0.5"} 1
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="1"} 1
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="2.5"} 1
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="5"} 1
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="10"} 1
loco_agui_tool_duration_seconds_bucket{tool="search_docs",outcome="ok",le="+Inf"} 1
loco_agui_tool_duration_seconds_sum{tool="search_docs",outcome="ok"} 0.12
loco_agui_tool_duration_seconds_count{tool="search_docs",outcome="ok"} 1
# HELP loco_cable_connections Open cable connections (WebSocket and SSE), by channel.
# TYPE loco_cable_connections gauge
loco_cable_connections{channel="ChatChannel"} 1
# HELP loco_cable_messages_total Messages published to the cable, by topic namespace.
# TYPE loco_cable_messages_total counter
loco_cable_messages_total{channel="chat"} 2
# HELP loco_http_request_duration_seconds HTTP request latencies in seconds.
# TYPE loco_http_request_duration_seconds histogram
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.005"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.01"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.025"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.05"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.1"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.25"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="0.5"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="1"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="2.5"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="5"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="10"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_health",le="+Inf"} 1
loco_http_request_duration_seconds_sum{method="GET",path="/_health"} 0.000162183
loco_http_request_duration_seconds_count{method="GET",path="/_health"} 1
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.005"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.01"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.025"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.05"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.1"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.25"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="0.5"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="1"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="2.5"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="5"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="10"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="/_ping",le="+Inf"} 2
loco_http_request_duration_seconds_sum{method="GET",path="/_ping"} 0.000518821
loco_http_request_duration_seconds_count{method="GET",path="/_ping"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.005"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.01"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.025"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.05"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.1"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.25"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="0.5"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="1"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="2.5"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="5"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="10"} 2
loco_http_request_duration_seconds_bucket{method="GET",path="unmatched",le="+Inf"} 2
loco_http_request_duration_seconds_sum{method="GET",path="unmatched"} 0.000107728
loco_http_request_duration_seconds_count{method="GET",path="unmatched"} 2
# HELP loco_http_requests_in_flight Number of HTTP requests currently being served.
# TYPE loco_http_requests_in_flight gauge
loco_http_requests_in_flight 1
# HELP loco_http_requests_total Total number of HTTP requests handled.
# TYPE loco_http_requests_total counter
loco_http_requests_total{method="GET",path="/_health",status="200"} 1
loco_http_requests_total{method="GET",path="/_ping",status="200"} 2
loco_http_requests_total{method="GET",path="unmatched",status="404"} 2
# HELP loco_metrics_dropped_series_total Series folded into the `other` label because a family hit its series cap.
# TYPE loco_metrics_dropped_series_total counter
# HELP loco_queue_job_duration_seconds Time spent running a job, by worker.
# TYPE loco_queue_job_duration_seconds histogram
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="0.01"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="0.05"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="0.1"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="0.5"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="1"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="2.5"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="5"} 0
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="10"} 1
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="30"} 1
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="60"} 1
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="300"} 1
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="900"} 1
loco_queue_job_duration_seconds_bucket{worker="ReportBuilder",le="+Inf"} 1
loco_queue_job_duration_seconds_sum{worker="ReportBuilder"} 7
loco_queue_job_duration_seconds_count{worker="ReportBuilder"} 1
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="0.01"} 0
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="0.05"} 0
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="0.1"} 0
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="0.5"} 1
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="1"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="2.5"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="5"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="10"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="30"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="60"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="300"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="900"} 2
loco_queue_job_duration_seconds_bucket{worker="SendEmail",le="+Inf"} 2
loco_queue_job_duration_seconds_sum{worker="SendEmail"} 1.12
loco_queue_job_duration_seconds_count{worker="SendEmail"} 2
# HELP loco_queue_job_wait_seconds Time between a job becoming due and a worker starting it, by worker.
# TYPE loco_queue_job_wait_seconds histogram
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="0.01"} 0
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="0.05"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="0.1"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="0.5"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="1"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="2.5"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="5"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="10"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="30"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="60"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="300"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="900"} 1
loco_queue_job_wait_seconds_bucket{worker="SendEmail",le="+Inf"} 1
loco_queue_job_wait_seconds_sum{worker="SendEmail"} 0.04
loco_queue_job_wait_seconds_count{worker="SendEmail"} 1
# HELP loco_queue_jobs Background jobs by status, sampled from the queue table.
# TYPE loco_queue_jobs gauge
loco_queue_jobs{status="cancelled"} 0
loco_queue_jobs{status="completed"} 340
loco_queue_jobs{status="failed"} 3
loco_queue_jobs{status="processing"} 2
loco_queue_jobs{status="queued"} 12
# HELP loco_queue_jobs_processed_total Job attempts finished, by worker and outcome.
# TYPE loco_queue_jobs_processed_total counter
loco_queue_jobs_processed_total{worker="ReportBuilder",outcome="ok"} 1
loco_queue_jobs_processed_total{worker="SendEmail",outcome="error"} 1
loco_queue_jobs_processed_total{worker="SendEmail",outcome="ok"} 1
# HELP loco_queue_oldest_queued_age_seconds Seconds the longest-waiting due job has been queued.
# TYPE loco_queue_oldest_queued_age_seconds gauge
loco_queue_oldest_queued_age_seconds 4.5
```
