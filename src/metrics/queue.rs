//! Background queue metrics.
//!
//! Recorded by the job runner of every queue backend:
//!
//! - `loco_queue_jobs_processed_total{worker,outcome}` — attempts finished,
//!   `outcome` being `ok` or `error`. A job retried after a failure counts one
//!   `error` per failed attempt.
//! - `loco_queue_job_duration_seconds{worker}` — time spent in `perform`.
//! - `loco_queue_job_wait_seconds{worker}` — time between a job becoming due
//!   and a worker starting it (Postgres and `SQLite` queues).
//!
//! `worker` is the worker's class name, so it is bounded by the code.
//!
//! Depth needs a database query, which `Hooks::metrics` (a synchronous
//! function) cannot make, so a background sampler ([`spawn_sampler`]) runs it
//! on an interval and sets two gauges:
//!
//! - `loco_queue_jobs{status}` — jobs by status (`queued`, `processing`,
//!   `completed`, `failed`, `cancelled`).
//! - `loco_queue_oldest_queued_age_seconds` — how long the longest-waiting due
//!   job has been due; `0` when nothing is waiting.
//!
//! Every replica reads the same table, so the values are identical on every
//! task: query them with `max`, never `sum`.
//!
//! The sampler runs where the app starts (`boot::start`), for the Postgres and
//! `SQLite` queues, every `server.monitoring.queue_sample_interval_secs`
//! (default 15, `0` disables it), and stops on shutdown.

use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::registry::{registry, Counter, Gauge, Histogram, BUCKETS_JOB};
use crate::{app::AppContext, bgworker::Queue};

/// Statuses reported by `loco_queue_jobs`, so a status with no jobs reads `0`
/// instead of being absent.
pub const STATUSES: [&str; 5] = ["queued", "processing", "completed", "failed", "cancelled"];

/// One sample of the queue table.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueueStats {
    /// Job counts by status name.
    pub by_status: Vec<(String, u64)>,
    /// Age in seconds of the oldest due, still queued job.
    pub oldest_queued_age_secs: Option<f64>,
}

static JOBS: LazyLock<Arc<Gauge>> = LazyLock::new(|| {
    registry().gauge(
        "loco_queue_jobs",
        "Background jobs by status, sampled from the queue table.",
        &["status"],
    )
});

static OLDEST: LazyLock<Arc<Gauge>> = LazyLock::new(|| {
    registry().gauge(
        "loco_queue_oldest_queued_age_seconds",
        "Seconds the longest-waiting due job has been queued.",
        &[],
    )
});

static PROCESSED: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        "loco_queue_jobs_processed_total",
        "Job attempts finished, by worker and outcome.",
        &["worker", "outcome"],
    )
});

static DURATION: LazyLock<Arc<Histogram>> = LazyLock::new(|| {
    registry().histogram(
        "loco_queue_job_duration_seconds",
        "Time spent running a job, by worker.",
        &["worker"],
        BUCKETS_JOB,
    )
});

static WAIT: LazyLock<Arc<Histogram>> = LazyLock::new(|| {
    registry().histogram(
        "loco_queue_job_wait_seconds",
        "Time between a job becoming due and a worker starting it, by worker.",
        &["worker"],
        BUCKETS_JOB,
    )
});

/// Register the families a queue produces without sampling (job outcomes and
/// durations). The depth gauges are registered by the sampler.
pub(crate) fn register() {
    LazyLock::force(&PROCESSED);
    LazyLock::force(&DURATION);
    LazyLock::force(&WAIT);
}

/// Record one finished attempt of `worker`.
pub fn record_job(worker: &str, elapsed: Duration, ok: bool) {
    PROCESSED.inc(&[worker, if ok { "ok" } else { "error" }]);
    DURATION.observe_duration(elapsed, &[worker]);
}

/// Record how long `worker`'s job waited after becoming due.
pub fn record_wait(worker: &str, wait: Duration) {
    WAIT.observe_duration(wait, &[worker]);
}

/// Publish one [`QueueStats`] sample into the depth gauges.
pub fn publish(stats: &QueueStats) {
    for status in STATUSES {
        JOBS.set(0.0, &[status]);
    }
    for (status, n) in &stats.by_status {
        #[allow(clippy::cast_precision_loss)]
        JOBS.set(*n as f64, &[status]);
    }
    OLDEST.set(stats.oldest_queued_age_secs.unwrap_or(0.0).max(0.0), &[]);
}

/// Take one sample from `queue` and publish it. Returns whether the queue
/// supports sampling.
///
/// # Errors
/// Returns the database error if the sample query fails.
pub async fn sample_once(queue: &Queue) -> crate::Result<bool> {
    let stats = queue.stats().await?;
    let supported = stats.is_some();
    if let Some(stats) = stats {
        publish(&stats);
    }
    Ok(supported)
}

/// Stops the sampler when dropped.
pub struct SamplerGuard {
    token: CancellationToken,
    handle: Option<JoinHandle<()>>,
}

impl SamplerGuard {
    /// Stop the sampler and wait for it to finish.
    pub async fn stop(mut self) {
        self.token.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
    }
}

impl Drop for SamplerGuard {
    fn drop(&mut self) {
        self.token.cancel();
    }
}

/// Spawn the queue depth sampler, if the app has a queue that supports
/// sampling and sampling is enabled. The returned guard cancels it on drop.
#[must_use]
pub fn spawn_sampler(ctx: &AppContext) -> Option<SamplerGuard> {
    let secs = ctx.config.server.monitoring.queue_sample_interval_secs;
    if secs == 0 {
        return None;
    }
    let queue = ctx.queue_provider.clone()?;
    if !queue.supports_stats() {
        return None;
    }
    // Make the gauges exist from the first scrape rather than after the
    // first sample.
    LazyLock::force(&JOBS);
    LazyLock::force(&OLDEST);

    let token = CancellationToken::new();
    let child = token.clone();
    let handle = tokio::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_secs(secs));
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = child.cancelled() => break,
                _ = ticks.tick() => {
                    if let Err(err) = sample_once(&queue).await {
                        tracing::warn!(error = %err, "queue metrics sample failed");
                    }
                }
            }
        }
    });
    Some(SamplerGuard {
        token,
        handle: Some(handle),
    })
}

/// Serializes tests that publish a depth sample into the process-global gauges.
#[cfg(test)]
pub(crate) static TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publish_defaults_missing_statuses_to_zero() {
        let _lock = TEST_LOCK.lock().unwrap();
        publish(&QueueStats {
            by_status: vec![("queued".to_string(), 3)],
            oldest_queued_age_secs: Some(12.5),
        });
        let out = registry().render();
        assert!(out.contains("loco_queue_jobs{status=\"queued\"} 3"));
        assert!(out.contains("loco_queue_jobs{status=\"failed\"} 0"));
        assert!(out.contains("loco_queue_oldest_queued_age_seconds 12.5"));
    }

    #[test]
    fn job_outcomes_are_counted_per_worker() {
        record_job("QueueTestWorker", Duration::from_millis(20), true);
        record_job("QueueTestWorker", Duration::from_millis(20), false);
        record_job("QueueTestWorker", Duration::from_millis(20), false);
        record_wait("QueueTestWorker", Duration::from_millis(5));
        let out = registry().render();
        assert!(out.contains(
            "loco_queue_jobs_processed_total{worker=\"QueueTestWorker\",outcome=\"ok\"} 1"
        ));
        assert!(out.contains(
            "loco_queue_jobs_processed_total{worker=\"QueueTestWorker\",outcome=\"error\"} 2"
        ));
        assert!(out.contains("loco_queue_job_duration_seconds_count{worker=\"QueueTestWorker\"} 3"));
        assert!(out.contains("loco_queue_job_wait_seconds_count{worker=\"QueueTestWorker\"} 1"));
    }
}
