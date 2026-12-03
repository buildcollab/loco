//! Database connection pool metrics.
//!
//! Read straight from the pools at scrape time (no background task: reading a
//! pool's size is a few atomic loads):
//!
//! - `loco_db_pool_connections{pool,state}` — connections held by a pool,
//!   `state` being `idle` or `in_use`.
//! - `loco_db_pool_max_connections{pool}` — the pool's configured maximum.
//!
//! `pool` is `app` for the application's database connection and `queue` for
//! the background queue's own pool (Postgres and `SQLite` queues).
//!
//! Usage ratio is `sum by (pool) (loco_db_pool_connections{state="in_use"}) /
//! sum by (pool) (loco_db_pool_max_connections)`.

use std::fmt::Write;

use crate::app::AppContext;

/// Usage of one connection pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolStats {
    /// Connections currently open (idle plus in use).
    pub size: u32,
    /// Open connections not checked out.
    pub idle: u32,
    /// Configured maximum.
    pub max: u32,
}

impl PoolStats {
    /// Connections checked out.
    #[must_use]
    pub const fn in_use(&self) -> u32 {
        self.size.saturating_sub(self.idle)
    }

    pub(crate) fn from_parts(size: u32, idle: usize, max: u32) -> Self {
        Self {
            size,
            idle: u32::try_from(idle).unwrap_or(u32::MAX).min(size),
            max,
        }
    }
}

/// Stats of the application database pool, if the connection is a pooled one.
#[cfg(feature = "with-db")]
fn app_pool(ctx: &AppContext) -> Option<PoolStats> {
    use sea_orm::DbBackend;

    match ctx.db.get_database_backend() {
        #[cfg(feature = "db-postgres")]
        DbBackend::Postgres => {
            let pool = ctx.db.get_postgres_connection_pool();
            Some(PoolStats::from_parts(
                pool.size(),
                pool.num_idle(),
                pool.options().get_max_connections(),
            ))
        }
        #[cfg(feature = "db-sqlite")]
        DbBackend::Sqlite => {
            let pool = ctx.db.get_sqlite_connection_pool();
            Some(PoolStats::from_parts(
                pool.size(),
                pool.num_idle(),
                pool.options().get_max_connections(),
            ))
        }
        _ => None,
    }
}

#[cfg(not(feature = "with-db"))]
fn app_pool(_ctx: &AppContext) -> Option<PoolStats> {
    None
}

/// Render the pool families for the pools this app has.
#[must_use]
pub fn render(ctx: &AppContext) -> String {
    let mut pools: Vec<(&str, PoolStats)> = Vec::new();
    // A mock or unpooled connection reports nothing. The pool accessors panic
    // on a backend mismatch, so a probe that cannot be answered is skipped.
    if let Some(stats) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| app_pool(ctx)))
        .ok()
        .flatten()
    {
        pools.push(("app", stats));
    }
    if let Some(stats) = ctx.queue_provider.as_ref().and_then(|q| q.pool_stats()) {
        pools.push(("queue", stats));
    }
    if pools.is_empty() {
        return String::new();
    }

    let mut out = String::new();
    let _ = writeln!(
        out,
        "# HELP loco_db_pool_connections Database pool connections, by pool and state."
    );
    let _ = writeln!(out, "# TYPE loco_db_pool_connections gauge");
    for (pool, s) in &pools {
        let _ = writeln!(
            out,
            "loco_db_pool_connections{{pool=\"{pool}\",state=\"idle\"}} {}",
            s.idle
        );
        let _ = writeln!(
            out,
            "loco_db_pool_connections{{pool=\"{pool}\",state=\"in_use\"}} {}",
            s.in_use()
        );
    }
    let _ = writeln!(
        out,
        "# HELP loco_db_pool_max_connections Configured maximum connections of a database pool."
    );
    let _ = writeln!(out, "# TYPE loco_db_pool_max_connections gauge");
    for (pool, s) in &pools {
        let _ = writeln!(
            out,
            "loco_db_pool_max_connections{{pool=\"{pool}\"}} {}",
            s.max
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::PoolStats;

    #[test]
    fn in_use_is_size_minus_idle() {
        let s = PoolStats::from_parts(5, 2, 10);
        assert_eq!(s.in_use(), 3);
        // idle never exceeds size even if the pool is mid-update.
        let s = PoolStats::from_parts(1, 4, 10);
        assert_eq!((s.idle, s.in_use()), (1, 0));
    }
}
