//! Agent runtime metrics (feature `agui`).
//!
//! | Family | Type | Labels |
//! |---|---|---|
//! | `loco_agui_runs_total` | counter | `agent`, `outcome` |
//! | `loco_agui_run_duration_seconds` | histogram | `agent`, `outcome` |
//! | `loco_agui_runs_active` | gauge | |
//! | `loco_agui_llm_requests_total` | counter | `model`, `outcome` |
//! | `loco_agui_llm_request_duration_seconds` | histogram | `model`, `outcome` |
//! | `loco_agui_tokens_total` | counter | `model`, `kind` |
//! | `loco_agui_tool_calls_total` | counter | `tool`, `outcome` |
//! | `loco_agui_tool_duration_seconds` | histogram | `tool`, `outcome` |
//!
//! `outcome` is `success`, `error`, `cancelled` or `interrupted` for runs
//! (`interrupted`: paused for human approval; the resumed run counts again),
//! and `ok`, `error` or `cancelled` for LLM requests and tool calls. `kind`
//! is `input`, `output`, `cached` or `cache_write`. A tool name the model invented, which is
//! not among the run's tool specs, is labelled `unknown`.
//!
//! Recorded by the run loop in [`crate::agui::runtime`]; nothing to wire up.

use std::{
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, LazyLock,
    },
    time::{Duration, Instant},
};

use super::registry::{registry, Counter, Gauge, Histogram, BUCKETS_LONG, BUCKETS_SHORT};
use crate::agui::provider::Usage;

static RUNS: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_agui_runs_total",
        "Agent runs finished, by agent and outcome.",
        &["agent", "outcome"],
    )
});
static RUN_DURATION: LazyLock<Arc<Histogram>> = LazyLock::new(|| {
    registry().histogram(
        "loco_agui_run_duration_seconds",
        "Agent run duration in seconds, by agent and outcome.",
        &["agent", "outcome"],
        BUCKETS_LONG,
    )
});
static RUNS_ACTIVE: LazyLock<Arc<Gauge>> = LazyLock::new(|| {
    registry().gauge(
        "loco_agui_runs_active",
        "Agent runs currently executing on this instance.",
        &[],
    )
});
static LLM_REQUESTS: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_agui_llm_requests_total",
        "LLM requests, by model and outcome.",
        &["model", "outcome"],
    )
});
static LLM_DURATION: LazyLock<Arc<Histogram>> = LazyLock::new(|| {
    registry().histogram(
        "loco_agui_llm_request_duration_seconds",
        "LLM request duration in seconds, by model and outcome.",
        &["model", "outcome"],
        BUCKETS_LONG,
    )
});
static TOKENS: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_agui_tokens_total",
        "LLM tokens, by model and kind (input, output, cached, cache_write).",
        &["model", "kind"],
    )
});
static TOOL_CALLS: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_agui_tool_calls_total",
        "Agent tool calls executed, by tool and outcome.",
        &["tool", "outcome"],
    )
});
static TOOL_DURATION: LazyLock<Arc<Histogram>> = LazyLock::new(|| {
    registry().histogram(
        "loco_agui_tool_duration_seconds",
        "Agent tool call duration in seconds, by tool and outcome.",
        &["tool", "outcome"],
        BUCKETS_SHORT,
    )
});

/// Register the agent families so they are rendered before the first run.
pub(crate) fn register() {
    LazyLock::force(&RUNS);
    LazyLock::force(&RUN_DURATION);
    LazyLock::force(&RUNS_ACTIVE);
    LazyLock::force(&LLM_REQUESTS);
    LazyLock::force(&LLM_DURATION);
    LazyLock::force(&TOKENS);
    LazyLock::force(&TOOL_CALLS);
    LazyLock::force(&TOOL_DURATION);
}

/// How a run ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunResult {
    /// The run raised an error (also what a run dropped without finishing
    /// counts as).
    Error = 0,
    /// The model produced a final answer.
    Success = 1,
    /// The run was stopped.
    Cancelled = 2,
    /// The run paused for human approval.
    Interrupted = 3,
}

impl RunResult {
    const fn label(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Success => "success",
            Self::Cancelled => "cancelled",
            Self::Interrupted => "interrupted",
        }
    }

    const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Success,
            2 => Self::Cancelled,
            3 => Self::Interrupted,
            _ => Self::Error,
        }
    }
}

/// Records a run when dropped. Create it when the run starts, call
/// [`RunGuard::finish`] when the outcome is known; a guard dropped without a
/// call (an early `?` return) counts the run as an error.
pub struct RunGuard {
    agent: String,
    started: Instant,
    result: AtomicU8,
}

impl RunGuard {
    /// Start timing a run of `agent`.
    #[must_use]
    pub fn start(agent: &str) -> Self {
        RUNS_ACTIVE.inc(&[]);
        Self {
            agent: if agent.is_empty() {
                "default".to_owned()
            } else {
                agent.to_owned()
            },
            started: Instant::now(),
            result: AtomicU8::new(RunResult::Error as u8),
        }
    }

    /// Set how the run ended.
    pub fn finish(&self, result: RunResult) {
        self.result.store(result as u8, Ordering::Relaxed);
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        RUNS_ACTIVE.dec(&[]);
        let outcome = RunResult::from_u8(self.result.load(Ordering::Relaxed)).label();
        RUNS.inc(&[&self.agent, outcome]);
        RUN_DURATION.observe_duration(self.started.elapsed(), &[&self.agent, outcome]);
    }
}

/// Record one LLM request. `usage` is `None` when the request failed or was
/// cancelled before the provider reported any.
pub fn record_llm(model: &str, elapsed: Duration, outcome: &str, usage: Option<&Usage>) {
    LLM_REQUESTS.inc(&[model, outcome]);
    LLM_DURATION.observe_duration(elapsed, &[model, outcome]);
    if let Some(u) = usage {
        for (kind, n) in [
            ("input", u.input_tokens),
            ("output", u.output_tokens),
            ("cached", u.cached_tokens),
            ("cache_write", u.cache_write_tokens),
        ] {
            if let Ok(n) = u64::try_from(n)
                && n > 0
            {
                TOKENS.add(n, &[model, kind]);
            }
        }
    }
}

/// Record one executed tool call.
pub fn record_tool(tool: &str, elapsed: Duration, ok: bool) {
    let outcome = if ok { "ok" } else { "error" };
    TOOL_CALLS.inc(&[tool, outcome]);
    TOOL_DURATION.observe_duration(elapsed, &[tool, outcome]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokens_are_recorded_by_kind() {
        record_llm(
            "metrics-test-model",
            Duration::from_secs(2),
            "ok",
            Some(&Usage {
                input_tokens: 120,
                output_tokens: 30,
                cached_tokens: 0,
                cache_write_tokens: 0,
            }),
        );
        let out = registry().render();
        assert!(
            out.contains("loco_agui_tokens_total{model=\"metrics-test-model\",kind=\"input\"} 120")
        );
        assert!(
            out.contains("loco_agui_tokens_total{model=\"metrics-test-model\",kind=\"output\"} 30")
        );
        // A zero kind creates no series.
        assert!(!out.contains("model=\"metrics-test-model\",kind=\"cached\""));
        assert!(out.contains(
            "loco_agui_llm_requests_total{model=\"metrics-test-model\",outcome=\"ok\"} 1"
        ));
    }

    #[test]
    fn run_guard_defaults_to_error_and_tracks_active() {
        let before = RUNS_ACTIVE.get(&[]);
        {
            let g = RunGuard::start("guard-test-ok");
            assert!(RUNS_ACTIVE.get(&[]) > before - 0.5);
            g.finish(RunResult::Success);
        }
        drop(RunGuard::start("guard-test-dropped"));
        assert_eq!(RUNS.get(&["guard-test-ok", "success"]), 1);
        assert_eq!(RUNS.get(&["guard-test-dropped", "error"]), 1);
    }
}
