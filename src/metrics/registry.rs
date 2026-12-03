//! A small, dependency-free metrics registry.
//!
//! Counters, gauges and histograms are created once (usually in a
//! `static LazyLock`) from the process-wide [`registry`], recorded into with a
//! slice of label values, and rendered in the Prometheus text exposition format
//! by [`Registry::render`].
//!
//! # Cardinality
//!
//! Every family holds at most [`MAX_SERIES`] series. A label set that would
//! create the 500th series is folded into a single overflow series whose label
//! values are all [`OVERFLOW_LABEL`] (`other`), and the fold is counted in
//! `loco_metrics_dropped_series_total{family}`. A caller that labels with an
//! unbounded value therefore costs bounded memory and bounded scrape size, at
//! the price of losing detail.
//!
//! Callers should still never label by an unbounded identifier (user, org,
//! run, job id, raw URL). The cap is a safety net, not a design tool.
//!
//! The registry is process-global on purpose: instrumentation sites (job
//! runner, agent runtime, cable) have no handle on the application context.
//! Tests that boot several apps in one process share it.

use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc, LazyLock, RwLock,
    },
    time::Duration,
};

use dashmap::{mapref::entry::Entry, DashMap};

use super::escape_label;

/// Maximum number of series a single family holds, overflow series included.
pub const MAX_SERIES: usize = 500;

/// Label value every label of the overflow series carries.
pub const OVERFLOW_LABEL: &str = "other";

/// Separator inside the joined series key. Not valid in sanitized values.
const SEP: char = '\u{1f}';

/// Name of the family counting series folded into [`OVERFLOW_LABEL`].
const DROPPED_FAMILY: &str = "loco_metrics_dropped_series_total";

/// Default histogram buckets for HTTP and queue latencies, in seconds.
pub const BUCKETS_SHORT: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// Histogram buckets for LLM requests and agent runs, in seconds.
pub const BUCKETS_LONG: &[f64] = &[1.0, 2.5, 5.0, 10.0, 20.0, 40.0, 80.0, 160.0, 320.0];

/// Histogram buckets for background jobs and queue waits, in seconds.
pub const BUCKETS_JOB: &[f64] = &[
    0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 900.0,
];

fn join_key(values: &[&str]) -> String {
    let mut key = String::new();
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            key.push(SEP);
        }
        key.extend(v.chars().map(|c| if c == SEP { ' ' } else { c }));
    }
    key
}

fn overflow_key(labels: usize) -> String {
    join_key(&vec![OVERFLOW_LABEL; labels])
}

/// Series storage shared by the three metric kinds: a capped map from joined
/// label values to the kind's value type.
struct Series<T> {
    name: &'static str,
    labels: &'static [&'static str],
    make: Box<dyn Fn() -> T + Send + Sync>,
    map: DashMap<String, Arc<T>>,
    /// Series created so far, overflow series excluded.
    count: AtomicUsize,
}

impl<T> Series<T> {
    fn new(
        name: &'static str,
        labels: &'static [&'static str],
        make: impl Fn() -> T + Send + Sync + 'static,
    ) -> Self {
        Self {
            name,
            labels,
            make: Box::new(make),
            map: DashMap::new(),
            count: AtomicUsize::new(0),
        }
    }

    /// The value for `values`, creating it, or the overflow series when the
    /// family is full.
    fn slot(&self, values: &[&str]) -> Arc<T> {
        debug_assert_eq!(
            values.len(),
            self.labels.len(),
            "label count mismatch for {}",
            self.name
        );
        let key = join_key(values);
        if let Some(v) = self.map.get(&key) {
            return Arc::clone(&v);
        }
        // Reserve a slot first so concurrent inserts cannot overshoot the cap.
        // One slot stays free for the overflow series itself.
        let n = self.count.fetch_add(1, Ordering::AcqRel);
        if n + 1 >= MAX_SERIES {
            self.count.fetch_sub(1, Ordering::AcqRel);
            dropped(self.name);
            return Arc::clone(
                &self
                    .map
                    .entry(overflow_key(self.labels.len()))
                    .or_insert_with(|| Arc::new((self.make)())),
            );
        }
        match self.map.entry(key) {
            Entry::Occupied(e) => {
                self.count.fetch_sub(1, Ordering::AcqRel);
                Arc::clone(e.get())
            }
            Entry::Vacant(e) => Arc::clone(&e.insert(Arc::new((self.make)()))),
        }
    }

    /// Series sorted by key, so output is stable between scrapes.
    fn sorted(&self) -> Vec<(String, Arc<T>)> {
        let mut out: Vec<_> = self
            .map
            .iter()
            .map(|e| (e.key().clone(), Arc::clone(e.value())))
            .collect();
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    fn clear(&self) {
        self.map.clear();
        self.count.store(0, Ordering::Release);
    }

    fn len(&self) -> usize {
        self.map.len()
    }

    fn label_string(&self, key: &str) -> String {
        let mut out = String::new();
        let values: Vec<&str> = if self.labels.is_empty() {
            Vec::new()
        } else {
            key.split(SEP).collect()
        };
        for (i, name) in self.labels.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(
                out,
                "{name}=\"{}\"",
                escape_label(values.get(i).copied().unwrap_or(""))
            );
        }
        out
    }
}

fn header(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn braces(labels: &str) -> String {
    if labels.is_empty() {
        String::new()
    } else {
        format!("{{{labels}}}")
    }
}

/// A monotonically increasing counter.
pub struct Counter {
    help: &'static str,
    series: Series<AtomicU64>,
}

impl Counter {
    /// Add one to the series for `labels`.
    pub fn inc(&self, labels: &[&str]) {
        self.add(1, labels);
    }

    /// Add `n` to the series for `labels`.
    pub fn add(&self, n: u64, labels: &[&str]) {
        self.series.slot(labels).fetch_add(n, Ordering::Relaxed);
    }

    /// Current value of the series for `labels` (creating it at zero).
    #[must_use]
    pub fn get(&self, labels: &[&str]) -> u64 {
        self.series.slot(labels).load(Ordering::Relaxed)
    }

    /// Number of series.
    #[must_use]
    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    fn render(&self, out: &mut String) {
        header(out, self.series.name, self.help, "counter");
        for (key, v) in self.series.sorted() {
            let _ = writeln!(
                out,
                "{}{} {}",
                self.series.name,
                braces(&self.series.label_string(&key)),
                v.load(Ordering::Relaxed)
            );
        }
    }
}

/// A value that can go up and down.
pub struct Gauge {
    help: &'static str,
    series: Series<AtomicF64>,
}

/// An `f64` stored in an `AtomicU64`.
#[derive(Default)]
struct AtomicF64(AtomicU64);

impl AtomicF64 {
    fn load(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::Relaxed))
    }

    fn store(&self, v: f64) {
        self.0.store(v.to_bits(), Ordering::Relaxed);
    }

    fn add(&self, delta: f64) {
        let mut cur = self.0.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(cur) + delta).to_bits();
            match self
                .0
                .compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Gauge {
    /// Set the series for `labels` to `v`.
    pub fn set(&self, v: f64, labels: &[&str]) {
        self.series.slot(labels).store(v);
    }

    /// Add one to the series for `labels`.
    pub fn inc(&self, labels: &[&str]) {
        self.series.slot(labels).add(1.0);
    }

    /// Subtract one from the series for `labels`.
    pub fn dec(&self, labels: &[&str]) {
        self.series.slot(labels).add(-1.0);
    }

    /// Current value of the series for `labels` (creating it at zero).
    #[must_use]
    pub fn get(&self, labels: &[&str]) -> f64 {
        self.series.slot(labels).load()
    }

    /// Drop every series. For sampled gauges whose label values can vanish
    /// (a queue status with no jobs), so a stale value is not reported.
    pub fn clear(&self) {
        self.series.clear();
    }

    /// Number of series.
    #[must_use]
    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    fn render(&self, out: &mut String) {
        header(out, self.series.name, self.help, "gauge");
        for (key, v) in self.series.sorted() {
            let _ = writeln!(
                out,
                "{}{} {}",
                self.series.name,
                braces(&self.series.label_string(&key)),
                v.load()
            );
        }
    }
}

/// Accumulated observations for one histogram series.
struct HistData {
    /// One counter per bucket (non-cumulative), plus a final `+Inf` slot.
    buckets: Vec<AtomicU64>,
    count: AtomicU64,
    sum: AtomicF64,
}

/// A histogram with fixed buckets.
pub struct Histogram {
    help: &'static str,
    bounds: &'static [f64],
    series: Series<HistData>,
}

impl Histogram {
    /// Record `value` (seconds, for duration histograms).
    pub fn observe(&self, value: f64, labels: &[&str]) {
        let data = self.data(labels);
        let idx = self
            .bounds
            .iter()
            .position(|b| value <= *b)
            .unwrap_or(self.bounds.len());
        data.buckets[idx].fetch_add(1, Ordering::Relaxed);
        data.count.fetch_add(1, Ordering::Relaxed);
        data.sum.add(value);
    }

    /// Record a [`Duration`] in seconds.
    pub fn observe_duration(&self, elapsed: Duration, labels: &[&str]) {
        self.observe(elapsed.as_secs_f64(), labels);
    }

    /// Number of observations in the series for `labels`.
    #[must_use]
    pub fn count(&self, labels: &[&str]) -> u64 {
        self.data(labels).count.load(Ordering::Relaxed)
    }

    /// Number of series.
    #[must_use]
    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    fn data(&self, labels: &[&str]) -> Arc<HistData> {
        self.series.slot(labels)
    }

    fn render(&self, out: &mut String) {
        header(out, self.series.name, self.help, "histogram");
        for (key, d) in self.series.sorted() {
            let labels = self.series.label_string(&key);
            let sep = if labels.is_empty() { "" } else { "," };
            let mut cumulative = 0u64;
            for (i, bound) in self.bounds.iter().enumerate() {
                cumulative += d.buckets.get(i).map_or(0, |b| b.load(Ordering::Relaxed));
                let _ = writeln!(
                    out,
                    "{}_bucket{{{labels}{sep}le=\"{bound}\"}} {cumulative}",
                    self.series.name
                );
            }
            cumulative += d
                .buckets
                .get(self.bounds.len())
                .map_or(0, |b| b.load(Ordering::Relaxed));
            let _ = writeln!(
                out,
                "{}_bucket{{{labels}{sep}le=\"+Inf\"}} {cumulative}",
                self.series.name
            );
            let _ = writeln!(
                out,
                "{}_sum{} {}",
                self.series.name,
                braces(&labels),
                d.sum.load()
            );
            let _ = writeln!(
                out,
                "{}_count{} {}",
                self.series.name,
                braces(&labels),
                d.count.load(Ordering::Relaxed)
            );
        }
    }
}

enum Family {
    Counter(Arc<Counter>),
    Gauge(Arc<Gauge>),
    Histogram(Arc<Histogram>),
}

/// The set of metric families rendered on `/_metrics`.
pub struct Registry {
    families: RwLock<BTreeMap<&'static str, Family>>,
}

impl Registry {
    fn new() -> Self {
        Self {
            families: RwLock::new(BTreeMap::new()),
        }
    }

    /// Get or create the counter family `name`.
    ///
    /// # Panics
    /// Panics if `name` is already registered as another kind of metric.
    #[must_use]
    pub fn counter(
        &self,
        name: &'static str,
        help: &'static str,
        labels: &'static [&'static str],
    ) -> Arc<Counter> {
        let mut families = self.families.write().expect("registry lock");
        match families.get(name) {
            Some(Family::Counter(c)) => return Arc::clone(c),
            Some(_) => panic!("metric {name} registered with a different type"),
            None => {}
        }
        let c = Arc::new(Counter {
            help,
            series: Series::new(name, labels, || AtomicU64::new(0)),
        });
        if labels.is_empty() {
            c.series.slot(&[]);
        }
        families.insert(name, Family::Counter(Arc::clone(&c)));
        c
    }

    /// Get or create the gauge family `name`.
    ///
    /// # Panics
    /// Panics if `name` is already registered as another kind of metric.
    #[must_use]
    pub fn gauge(
        &self,
        name: &'static str,
        help: &'static str,
        labels: &'static [&'static str],
    ) -> Arc<Gauge> {
        let mut families = self.families.write().expect("registry lock");
        match families.get(name) {
            Some(Family::Gauge(g)) => return Arc::clone(g),
            Some(_) => panic!("metric {name} registered with a different type"),
            None => {}
        }
        let g = Arc::new(Gauge {
            help,
            series: Series::new(name, labels, AtomicF64::default),
        });
        if labels.is_empty() {
            g.series.slot(&[]);
        }
        families.insert(name, Family::Gauge(Arc::clone(&g)));
        g
    }

    /// Get or create the histogram family `name` with the given bucket upper
    /// bounds (seconds, ascending, without `+Inf`).
    ///
    /// # Panics
    /// Panics if `name` is already registered as another kind of metric.
    #[must_use]
    pub fn histogram(
        &self,
        name: &'static str,
        help: &'static str,
        labels: &'static [&'static str],
        bounds: &'static [f64],
    ) -> Arc<Histogram> {
        let mut families = self.families.write().expect("registry lock");
        match families.get(name) {
            Some(Family::Histogram(h)) => return Arc::clone(h),
            Some(_) => panic!("metric {name} registered with a different type"),
            None => {}
        }
        let h = Arc::new(Histogram {
            help,
            bounds,
            series: Series::new(name, labels, move || HistData {
                buckets: (0..=bounds.len()).map(|_| AtomicU64::new(0)).collect(),
                count: AtomicU64::new(0),
                sum: AtomicF64::default(),
            }),
        });
        families.insert(name, Family::Histogram(Arc::clone(&h)));
        h
    }

    /// Render every family, sorted by name, in the Prometheus text format.
    ///
    /// # Panics
    /// If the registry lock is poisoned.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = String::new();
        {
            let families = self.families.read().expect("registry lock");
            for family in families.values() {
                match family {
                    Family::Counter(c) => c.render(&mut out),
                    Family::Gauge(g) => g.render(&mut out),
                    Family::Histogram(h) => h.render(&mut out),
                }
            }
        }
        out
    }
}

static REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::new);

/// The process-wide registry.
#[must_use]
pub fn registry() -> &'static Registry {
    &REGISTRY
}

static DROPPED: LazyLock<Arc<Counter>> = LazyLock::new(|| {
    registry().counter(
        DROPPED_FAMILY,
        "Series folded into the `other` label because a family hit its series cap.",
        &["family"],
    )
});

/// Count one fold into the overflow series. The dropped-series family does not
/// count its own overflow, which would recurse.
fn dropped(family: &str) {
    if family != DROPPED_FAMILY {
        DROPPED.inc(&[family]);
    }
}

/// Register the registry's own families so they show up before first use.
pub(crate) fn register() {
    LazyLock::force(&DROPPED);
}

#[cfg(test)]
mod tests {
    use super::*;

    static TEST_NAMES: [&str; 3] = ["a", "b", "c"];

    #[test]
    fn counter_gauge_histogram_render() {
        let reg = Registry::new();
        let c = reg.counter("t_requests_total", "Requests.", &["method"]);
        c.inc(&["GET"]);
        c.add(2, &["GET"]);
        c.inc(&["POST"]);
        let g = reg.gauge("t_in_flight", "In flight.", &[]);
        g.inc(&[]);
        g.inc(&[]);
        g.dec(&[]);
        let h = reg.histogram("t_latency_seconds", "Latency.", &["path"], &[0.1, 1.0]);
        h.observe(0.05, &["/x"]);
        h.observe(0.5, &["/x"]);
        h.observe(5.0, &["/x"]);

        let out = reg.render();
        assert!(out.contains("# TYPE t_requests_total counter"));
        assert!(out.contains("t_requests_total{method=\"GET\"} 3"));
        assert!(out.contains("t_requests_total{method=\"POST\"} 1"));
        assert!(out.contains("t_in_flight 1"));
        assert!(out.contains("t_latency_seconds_bucket{path=\"/x\",le=\"0.1\"} 1"));
        assert!(out.contains("t_latency_seconds_bucket{path=\"/x\",le=\"1\"} 2"));
        assert!(out.contains("t_latency_seconds_bucket{path=\"/x\",le=\"+Inf\"} 3"));
        assert!(out.contains("t_latency_seconds_count{path=\"/x\"} 3"));
        assert!(out.contains("t_latency_seconds_sum{path=\"/x\"} 5.55"));
        let _ = TEST_NAMES;
    }

    #[test]
    fn label_values_are_escaped() {
        let reg = Registry::new();
        let c = reg.counter("t_escape_total", "Escaping.", &["v"]);
        c.inc(&["a\"b\\c\nd"]);
        assert!(reg
            .render()
            .contains("t_escape_total{v=\"a\\\"b\\\\c\\nd\"} 1"));
    }

    #[test]
    fn series_cap_folds_overflow_into_other() {
        let reg = Registry::new();
        let c = reg.counter("t_capped_cnt_total", "Capped.", &["id"]);
        let h = reg.histogram("t_capped_hist_seconds", "Capped.", &["id"], &[1.0]);
        for i in 0..2000 {
            let id = format!("id-{i}");
            c.inc(&[&id]);
            h.observe(0.5, &[&id]);
        }
        assert_eq!(c.series_count(), MAX_SERIES);
        assert_eq!(h.series_count(), MAX_SERIES);
        let out = reg.render();
        // 499 real series plus the overflow one, 1501 increments folded.
        assert!(out.contains("t_capped_cnt_total{id=\"other\"} 1501"));
        assert!(out.contains("t_capped_hist_seconds_count{id=\"other\"} 1501"));
        assert_eq!(
            out.lines()
                .filter(|l| l.starts_with("t_capped_cnt_total{"))
                .count(),
            MAX_SERIES
        );
        // Existing series keep counting after the cap is reached.
        c.inc(&["id-0"]);
        assert_eq!(c.get(&["id-0"]), 2);
    }

    #[test]
    fn overflow_is_counted_in_the_dropped_family() {
        let reg = registry();
        let c = reg.counter("t_dropped_probe_total", "Probe.", &["id"]);
        for i in 0..(MAX_SERIES + 10) {
            c.inc(&[&format!("p-{i}")]);
        }
        let out = reg.render();
        let line = out
            .lines()
            .find(|l| {
                l.starts_with("loco_metrics_dropped_series_total{family=\"t_dropped_probe_total\"}")
            })
            .expect("dropped counter present");
        let n: u64 = line.rsplit(' ').next().unwrap().parse().unwrap();
        assert!(n >= 11, "expected at least 11 dropped, got {n}");
    }

    #[test]
    fn gauge_clear_removes_series() {
        let reg = Registry::new();
        let g = reg.gauge("t_clear", "Clear.", &["s"]);
        g.set(3.0, &["queued"]);
        assert!(reg.render().contains("t_clear{s=\"queued\"} 3"));
        g.clear();
        assert!(!reg.render().contains("t_clear{"));
    }
}
