//! Prometheus-format metrics for the `/_metrics` monitoring endpoint.
//!
//! Loco does not pull in a metrics backend of its own. Instead, the
//! [`/_metrics`](crate::controller::monitoring::metrics) endpoint renders a
//! set of always-available runtime metrics in the
//! [Prometheus text exposition format][exposition] and appends whatever an
//! application chooses to expose through
//! [`Hooks::metrics`](crate::app::Hooks::metrics). This keeps the framework
//! dependency-free while letting applications opt into richer metrics.
//!
//! The core metrics (always emitted) are:
//!
//! - `loco_build_info{...}` — a labeled gauge (always `1`) carrying the
//!   application/framework versions, build profile, target and environment.
//! - `loco_routes_total` — number of registered routes.
//! - `loco_uptime_seconds` — seconds since the server booted.
//! - `loco_start_time_seconds` — unix timestamp of when the server booted.
//!
//! # Automatic `loco_*` families
//!
//! Beyond the core gauges, `/_metrics` renders the process-wide
//! [registry](registry), which Loco's own instrumentation fills in:
//!
//! | Family | Type | Labels | Source |
//! |---|---|---|---|
//! | `loco_http_requests_total` | counter | `method`, `path`, `status` | [`http`] |
//! | `loco_http_request_duration_seconds` | histogram | `method`, `path` | [`http`] |
//! | `loco_http_requests_in_flight` | gauge | | [`http`] |
//! | `loco_runtime_{workers,alive_tasks,global_queue_depth}` | gauge | | [`runtime`] |
//! | `loco_instance_info` | gauge | `instance` | [`instance`] |
//! | `loco_db_pool_connections` | gauge | `pool`, `state` | [`db`] |
//! | `loco_db_pool_max_connections` | gauge | `pool` | [`db`] |
//! | `loco_queue_jobs` | gauge | `status` | [`queue`] (sampled) |
//! | `loco_queue_oldest_queued_age_seconds` | gauge | | [`queue`] (sampled) |
//! | `loco_queue_jobs_processed_total` | counter | `worker`, `outcome` | [`queue`] |
//! | `loco_queue_job_duration_seconds` | histogram | `worker` | [`queue`] |
//! | `loco_queue_job_wait_seconds` | histogram | `worker` | [`queue`] |
//! | `loco_agui_*` | | | `agui` feature |
//! | `loco_cable_*` | | | `cable` feature |
//! | `loco_metrics_dropped_series_total` | counter | `family` | [`registry`] |
//!
//! `path` is the route template and `unmatched` for a request that matched no
//! route. Every family is capped at 500 series (see [`registry`]).
//!
//! # Your own metrics
//!
//! Register families in the same registry and they are rendered, capped and
//! labelled like Loco's own:
//!
//! ```rust,ignore
//! use std::sync::LazyLock;
//! use loco_rs::metrics::registry::registry;
//!
//! static ORDERS: LazyLock<std::sync::Arc<loco_rs::metrics::registry::Counter>> =
//!     LazyLock::new(|| registry().counter("myapp_orders_total", "Orders placed.", &["tier"]));
//!
//! ORDERS.inc(&["pro"]);
//! ```
//!
//! Or return Prometheus text from [`Hooks::metrics`](crate::app::Hooks::metrics),
//! which is appended after the Loco families (a family Loco already emitted is
//! dropped from that text, so a hook that still calls the old
//! `http::render` / `runtime::render` helpers does not produce duplicates).
//!
//! # Access control
//!
//! `/_metrics` and `/_server` are guarded by `server.monitoring` (see
//! [`crate::config::Monitoring`]): a bearer token, and per-endpoint enable
//! switches.
//!
//! [exposition]: https://prometheus.io/docs/instrumenting/exposition_formats/

#[cfg(feature = "agui")]
pub mod agui;
#[cfg(feature = "cable")]
pub mod cable;
pub mod db;
pub mod http;
pub mod instance;
pub mod queue;
pub mod registry;
pub mod runtime;

use std::{
    fmt::Write,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use crate::{app::AppContext, server_info::ServerInfo};

/// Records when the process booted so uptime can be computed per scrape.
///
/// Stored in the application [`SharedStore`](crate::app::SharedStore) during
/// boot.
#[derive(Debug, Clone, Copy)]
pub struct BootTime {
    /// Monotonic clock reading captured at boot (used for uptime).
    pub started: Instant,
    /// Wall-clock time captured at boot (used for the start timestamp).
    pub started_at: SystemTime,
}

impl BootTime {
    /// Capture the current time as the boot time.
    #[must_use]
    pub fn now() -> Self {
        Self {
            started: Instant::now(),
            started_at: SystemTime::now(),
        }
    }
}

impl Default for BootTime {
    fn default() -> Self {
        Self::now()
    }
}

/// A per-scrape renderer for application-provided metrics.
///
/// Populated at boot from [`Hooks::metrics`](crate::app::Hooks::metrics) and
/// invoked on every request to `/_metrics`, so the values it returns can be
/// fully dynamic. A plain function pointer is used (rather than a boxed closure)
/// so the value is `'static + Send + Sync` without constraining the boot-time
/// `Hooks` type parameter.
pub struct MetricsHook(pub fn(&AppContext) -> String);

/// Escape a string for use as a Prometheus label value.
pub(crate) fn escape_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// Render the core Loco metrics plus any application-provided metrics in
/// Prometheus text exposition format.
#[must_use]
pub fn render(ctx: &AppContext) -> String {
    let mut out = String::new();

    if let Some(info) = ctx.shared_store.get_ref::<ServerInfo>() {
        let _ = writeln!(
            out,
            "# HELP loco_build_info Build information about the running Loco application."
        );
        let _ = writeln!(out, "# TYPE loco_build_info gauge");
        let _ = writeln!(
            out,
            "loco_build_info{{version=\"{}\",loco_version=\"{}\",rustc_version=\"{}\",profile=\"{}\",target=\"{}\",environment=\"{}\"}} 1",
            escape_label(&info.version),
            escape_label(info.build.loco_version),
            escape_label(info.build.rustc_version),
            escape_label(info.build.profile),
            escape_label(info.build.target),
            escape_label(&info.environment),
        );

        let _ = writeln!(
            out,
            "# HELP loco_routes_total Number of routes registered in the application."
        );
        let _ = writeln!(out, "# TYPE loco_routes_total gauge");
        let _ = writeln!(out, "loco_routes_total {}", info.routes.len());
    }

    if let Some(boot) = ctx.shared_store.get_ref::<BootTime>() {
        let _ = writeln!(
            out,
            "# HELP loco_uptime_seconds Seconds since the server booted."
        );
        let _ = writeln!(out, "# TYPE loco_uptime_seconds gauge");
        let _ = writeln!(
            out,
            "loco_uptime_seconds {}",
            boot.started.elapsed().as_secs_f64()
        );

        if let Ok(since_epoch) = boot.started_at.duration_since(UNIX_EPOCH) {
            let _ = writeln!(
                out,
                "# HELP loco_start_time_seconds Unix timestamp of when the server booted."
            );
            let _ = writeln!(out, "# TYPE loco_start_time_seconds gauge");
            let _ = writeln!(out, "loco_start_time_seconds {}", since_epoch.as_secs_f64());
        }
    }

    out.push_str(&instance::render());
    out.push_str(&runtime::render());
    out.push_str(&db::render(ctx));
    out.push_str(&registry::registry().render());

    if let Some(hook) = ctx.shared_store.get_ref::<MetricsHook>() {
        // A hook that still renders the helpers Loco now emits itself would
        // repeat their families, which Prometheus rejects. Keep only what the
        // hook adds.
        let known = family_names(&out);
        let extra = filter_families(&(hook.0)(ctx), |name| !known.contains(name));
        if !extra.trim().is_empty() {
            out.push_str(extra.trim_end());
            out.push('\n');
        }
    }

    out
}

/// The metric family a line of exposition text belongs to, if it names one.
/// `histogram_bases` holds the families declared `histogram`/`summary`, so
/// `x_bucket`, `x_sum` and `x_count` map back to `x`.
fn line_family<'a>(
    line: &'a str,
    histogram_bases: &std::collections::HashSet<&str>,
) -> Option<&'a str> {
    let line = line.trim_start();
    if let Some(rest) = line
        .strip_prefix("# HELP ")
        .or_else(|| line.strip_prefix("# TYPE "))
    {
        return rest.split_whitespace().next();
    }
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let end = line.find(['{', ' ', '\t']).unwrap_or(line.len());
    let name = &line[..end];
    for suffix in ["_bucket", "_sum", "_count"] {
        if let Some(base) = name.strip_suffix(suffix)
            && histogram_bases.contains(base)
        {
            return Some(base);
        }
    }
    Some(name)
}

fn histogram_bases(text: &str) -> std::collections::HashSet<&str> {
    text.lines()
        .filter_map(|l| l.trim_start().strip_prefix("# TYPE "))
        .filter_map(|rest| {
            let mut it = rest.split_whitespace();
            let name = it.next()?;
            matches!(it.next()?, "histogram" | "summary").then_some(name)
        })
        .collect()
}

/// Names of every family declared (`# TYPE`) or sampled in `text`.
pub(crate) fn family_names(text: &str) -> std::collections::HashSet<String> {
    let bases = histogram_bases(text);
    text.lines()
        .filter_map(|l| line_family(l, &bases))
        .map(str::to_owned)
        .collect()
}

/// Keep the lines of `text` whose family satisfies `keep`. Comment lines that
/// name no family are dropped.
pub(crate) fn filter_families(text: &str, keep: impl Fn(&str) -> bool) -> String {
    let bases = histogram_bases(text);
    let mut out = String::new();
    for line in text.lines() {
        if let Some(family) = line_family(line, &bases)
            && keep(family)
        {
            out.push_str(line);
            out.push('\n');
        }
    }
    out
}

/// Register every family Loco records into, so `/_metrics` shows them (as
/// `# HELP` / `# TYPE` lines) from the first scrape. Called at boot.
pub(crate) fn register_all(ctx: &AppContext) {
    registry::register();
    http::register();
    queue::register();
    #[cfg(feature = "agui")]
    agui::register();
    #[cfg(feature = "cable")]
    cable::register();
    // Resolve the instance id now so it is fixed from boot.
    let _ = instance::id();
    let _ = ctx;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_keeps_histogram_suffixes_with_their_family() {
        let text = "# HELP a_seconds A.\n# TYPE a_seconds histogram\n\
                    a_seconds_bucket{le=\"1\"} 1\na_seconds_sum 1\na_seconds_count 1\n\
                    # TYPE b gauge\nb 2\n";
        let kept = filter_families(text, |n| n == "a_seconds");
        assert!(kept.contains("a_seconds_bucket"));
        assert!(kept.contains("a_seconds_count"));
        assert!(!kept.contains("b 2"));
        let known = family_names(text);
        assert!(known.contains("a_seconds") && known.contains("b"));
        assert!(!known.contains("a_seconds_bucket"));
    }
}
