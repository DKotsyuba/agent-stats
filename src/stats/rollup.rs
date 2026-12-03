//! Hourly and daily rollups per (harness, provider, model, effort), written with the raw samples.
//!
//! Every newly inserted sample is added to its hour row and its UTC day row in the same
//! transaction, so a duplicate never counts and a failed batch leaves no partial rollup. Counts,
//! token sums, minima, maxima and sums are exact; quantiles come from mergeable histograms.
use super::{
    Error, HOUR_NS, RETENTION_NS,
    histogram::{Dist, Parts},
    normalize::Sample,
};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// One UTC day.
pub(super) const DAY_NS: i64 = 24 * HOUR_NS;
/// Daily rollups keep a compact history after raw samples and hourly rollups expire.
pub(super) const DAILY_RETENTION_NS: i64 = 400 * DAY_NS;
/// Speed-eligibility rules and histogram format; a different stored value rebuilds rollups.
const DEFINITION: &str = "1";
/// Rows deleted per table in one expiry pass.
const EXPIRY_BATCH: i64 = 512;
/// Aggregate columns shared by both rollup tables, after the key columns.
const VALUES: &str = "calls, input_tokens, output_tokens, cache_read_tokens, cache_creation_tokens,
    reasoning_tokens, speed_n, speed_sum, speed_min, speed_max, speed_estimated_n, speed_hist,
    ttft_n, ttft_sum, ttft_min, ttft_max, ttft_hist";

/// Rollup granularity and its table.
#[derive(Clone, Copy)]
pub(super) enum Table {
    Hour,
    Day,
}

impl Table {
    /// SQLite table name.
    fn name(self) -> &'static str {
        match self {
            Self::Hour => "rollup_hour",
            Self::Day => "rollup_day",
        }
    }
}

/// Create both rollup tables and the metadata table if they are absent.
pub(super) fn create(conn: &Connection) -> Result<(), Error> {
    let mut sql = String::new();
    for table in [Table::Hour, Table::Day] {
        // Empty effort encodes a missing effort so the unique key never contains NULL.
        sql.push_str(&format!(
            "CREATE TABLE IF NOT EXISTS {} (
                 start_ns INTEGER NOT NULL,
                 harness TEXT NOT NULL,
                 provider TEXT NOT NULL,
                 model TEXT NOT NULL,
                 effort TEXT NOT NULL,
                 calls INTEGER NOT NULL,
                 input_tokens INTEGER,
                 output_tokens INTEGER,
                 cache_read_tokens INTEGER,
                 cache_creation_tokens INTEGER,
                 reasoning_tokens INTEGER,
                 speed_n INTEGER NOT NULL,
                 speed_sum REAL,
                 speed_min REAL,
                 speed_max REAL,
                 speed_estimated_n INTEGER NOT NULL,
                 speed_hist BLOB,
                 ttft_n INTEGER NOT NULL,
                 ttft_sum REAL,
                 ttft_min REAL,
                 ttft_max REAL,
                 ttft_hist BLOB,
                 UNIQUE(start_ns, harness, provider, model, effort)
             ) STRICT;",
            table.name()
        ));
    }
    sql.push_str(
        "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;",
    );
    conn.execute_batch(&sql)?;
    Ok(())
}

/// Minimum output tokens for a speed sample.
const SPEED_MIN_OUTPUT_TOKENS: i64 = 100;
/// Minimum share of the request duration spent after the first token for a speed sample.
const SPEED_MIN_GENERATION_SHARE: f64 = 0.2;

/// Output speed in tokens per second, when the call is eligible.
///
/// Speed needs a real streaming window: at least 100 output tokens (a fixed end-of-stream tail
/// dominates shorter answers) and generation taking at least a fifth of the request (otherwise
/// the body arrived as one burst, e.g. after unstreamed thinking or a buffering gateway).
fn speed(output: Option<i64>, duration: Option<f64>, ttft: Option<f64>) -> Option<f64> {
    let (output, duration, ttft) = (output?, duration?, ttft?);
    let generation = duration - ttft;
    if output < SPEED_MIN_OUTPUT_TOKENS
        || generation < 50.0
        || generation < duration * SPEED_MIN_GENERATION_SHARE
    {
        return None;
    }
    Some(output as f64 * 1000.0 / generation).filter(|speed| speed.is_finite())
}

/// Identity of one rollup row inside its time bucket.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Key {
    pub harness: String,
    pub provider: String,
    pub model: String,
    pub effort: Option<String>,
}

/// Metrics of a set of calls; every field merges exactly.
#[derive(Clone, Debug, Default)]
pub(super) struct Agg {
    calls: u64,
    /// Sums of reported input, output, cache read, cache creation and reasoning tokens.
    tokens: [Option<i64>; 5],
    speed: Dist,
    speed_estimated: u64,
    ttft: Dist,
}

impl Agg {
    /// Count one call, with independent eligibility for speed and TTFT.
    pub(super) fn push(
        &mut self,
        tokens: [Option<i64>; 5],
        duration: Option<f64>,
        ttft: Option<f64>,
        estimated: bool,
    ) {
        self.calls += 1;
        for (sum, value) in self.tokens.iter_mut().zip(tokens) {
            *sum = add_tokens(*sum, value);
        }
        if let Some(value) = ttft {
            self.ttft.push(value);
        }
        if let Some(value) = speed(tokens[1], duration, ttft) {
            self.speed.push(value);
            self.speed_estimated += u64::from(estimated);
        }
    }

    /// Combine with another set of calls.
    pub(super) fn merge(&mut self, other: &Self) {
        self.calls += other.calls;
        for (sum, value) in self.tokens.iter_mut().zip(other.tokens) {
            *sum = add_tokens(*sum, value);
        }
        self.speed.merge(&other.speed);
        self.speed_estimated += other.speed_estimated;
        self.ttft.merge(&other.ttft);
    }

    /// Wire metrics with separate eligible counts and explicit empty summaries.
    pub(super) fn finish(&self) -> Value {
        json!({
            "count": self.calls,
            "speed_tokens_per_second": self.speed.summary(),
            "speed_estimated": self.speed_estimated > 0,
            "ttft_ms": self.ttft.summary(),
        })
    }
}

/// Sum reported token counts; absent when nothing was reported, saturating on overflow.
fn add_tokens(sum: Option<i64>, value: Option<i64>) -> Option<i64> {
    match (sum, value) {
        (Some(sum), Some(value)) => Some(sum.saturating_add(value)),
        (sum, value) => sum.or(value),
    }
}

/// Floor a Unix nanosecond time to a UTC-aligned multiple of `width`.
pub(super) fn floor(time: i64, width: i64) -> i64 {
    time.div_euclid(width) * width
}

/// Ceil a Unix nanosecond time to a UTC-aligned multiple of `width`.
pub(super) fn ceil(time: i64, width: i64) -> i64 {
    let floor = floor(time, width);
    if floor == time { floor } else { floor + width }
}

/// Calls accumulated per (hour, key) before one upsert per row.
#[derive(Default)]
pub(super) struct Pending(BTreeMap<(i64, Key), Agg>);

impl Pending {
    /// Add one newly stored sample with the duration and provenance it was stored with.
    pub(super) fn sample(&mut self, sample: &Sample, duration: Option<f64>, estimated: bool) {
        let key = Key {
            harness: sample.harness.to_owned(),
            provider: sample.provider.clone(),
            model: sample.model.clone(),
            effort: sample.effort.clone(),
        };
        let [input, output, cache_read, cache_creation, ..] = sample.tokens;
        let tokens = [
            input,
            output,
            cache_read,
            cache_creation,
            sample.reasoning_tokens,
        ];
        self.add(
            sample.time_ns,
            key,
            tokens,
            duration,
            sample.ttft_ms,
            estimated,
        );
    }

    /// Add one call to its hour.
    pub(super) fn add(
        &mut self,
        time_ns: i64,
        key: Key,
        tokens: [Option<i64>; 5],
        duration: Option<f64>,
        ttft: Option<f64>,
        estimated: bool,
    ) {
        self.0
            .entry((floor(time_ns, HOUR_NS), key))
            .or_default()
            .push(tokens, duration, ttft, estimated);
    }

    /// Accumulated rows by hour start and key.
    pub(super) fn into_rows(self) -> impl Iterator<Item = ((i64, Key), Agg)> {
        self.0.into_iter()
    }

    /// Merge the accumulated calls into their hour and day rows; returns the rows written.
    pub(super) fn flush(self, tx: &Transaction<'_>) -> Result<usize, Error> {
        let mut days: BTreeMap<(i64, Key), Agg> = BTreeMap::new();
        let mut written = 0;
        for ((hour, key), agg) in self.0 {
            days.entry((floor(hour, DAY_NS), key.clone()))
                .or_default()
                .merge(&agg);
            upsert(tx, Table::Hour, hour, &key, agg)?;
            written += 1;
        }
        for ((day, key), agg) in days {
            upsert(tx, Table::Day, day, &key, agg)?;
            written += 1;
        }
        Ok(written)
    }
}

/// Stored aggregate columns in `VALUES` order.
type Stored = (i64, [Option<i64>; 5], i64, Parts, Parts);

/// Read the aggregate columns starting at column `at`.
fn stored(row: &Row<'_>, at: usize) -> rusqlite::Result<Stored> {
    let parts = |at: usize| -> rusqlite::Result<Parts> {
        Ok((
            row.get(at)?,
            row.get(at + 1)?,
            row.get(at + 2)?,
            row.get(at + 3)?,
            row.get(at + 4)?,
        ))
    };
    let speed = (
        row.get(at + 6)?,
        row.get(at + 7)?,
        row.get(at + 8)?,
        row.get(at + 9)?,
        row.get(at + 11)?,
    );
    Ok((
        row.get(at)?,
        [
            row.get(at + 1)?,
            row.get(at + 2)?,
            row.get(at + 3)?,
            row.get(at + 4)?,
            row.get(at + 5)?,
        ],
        row.get(at + 10)?,
        speed,
        parts(at + 12)?,
    ))
}

/// Validate stored columns into an aggregate.
fn agg((calls, tokens, speed_estimated, speed, ttft): Stored) -> Result<Agg, Error> {
    let corrupt = || Error("database_failure");
    let agg = Agg {
        calls: u64::try_from(calls).map_err(|_| corrupt())?,
        tokens,
        speed: Dist::from_parts(speed)?,
        speed_estimated: u64::try_from(speed_estimated).map_err(|_| corrupt())?,
        ttft: Dist::from_parts(ttft)?,
    };
    if agg.speed_estimated > agg.speed.count()
        || agg.speed.count() > agg.calls
        || agg.ttft.count() > agg.calls
    {
        return Err(corrupt());
    }
    Ok(agg)
}

/// Merge calls into one stored row inside the writer's transaction.
fn upsert(
    tx: &Transaction<'_>,
    table: Table,
    start: i64,
    key: &Key,
    mut agg: Agg,
) -> Result<(), Error> {
    let effort = key.effort.as_deref().unwrap_or("");
    let existing = tx
        .prepare_cached(&format!(
            "SELECT {VALUES} FROM {} WHERE start_ns = ? AND harness = ? AND provider = ?
             AND model = ? AND effort = ?",
            table.name()
        ))?
        .query_row(
            params![start, key.harness, key.provider, key.model, effort],
            |row| stored(row, 0),
        )
        .optional()?;
    if let Some(existing) = existing {
        agg.merge(&self::agg(existing)?);
    }
    let count = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
    let speed = agg.speed.parts();
    let ttft = agg.ttft.parts();
    tx.prepare_cached(&format!(
        "INSERT OR REPLACE INTO {} (start_ns, harness, provider, model, effort, {VALUES})
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        table.name()
    ))?
    .execute(params![
        start,
        key.harness,
        key.provider,
        key.model,
        effort,
        count(agg.calls),
        agg.tokens[0],
        agg.tokens[1],
        agg.tokens[2],
        agg.tokens[3],
        agg.tokens[4],
        speed.0,
        speed.1,
        speed.2,
        speed.3,
        count(agg.speed_estimated),
        speed.4,
        ttft.0,
        ttft.1,
        ttft.2,
        ttft.3,
        ttft.4,
    ])?;
    Ok(())
}

/// Visit rows whose start is in `[from, to)`, optionally for one model; at most `limit` rows.
pub(super) fn scan(
    conn: &Connection,
    table: Table,
    (from, to): (i64, i64),
    model: Option<&str>,
    limit: usize,
    mut visit: impl FnMut(i64, Key, Agg) -> Result<(), Error>,
) -> Result<usize, Error> {
    if from >= to {
        return Ok(0);
    }
    let mut statement = conn.prepare(&format!(
        "SELECT start_ns, harness, provider, model, effort, {VALUES} FROM {}
         WHERE start_ns >= ?1 AND start_ns < ?2 AND (?3 IS NULL OR model = ?3) LIMIT ?4",
        table.name()
    ))?;
    let mut rows = statement.query(params![
        from,
        to,
        model,
        i64::try_from(limit).unwrap_or(i64::MAX).saturating_add(1)
    ])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > limit {
            return Err(Error("query_too_large"));
        }
        let effort: String = row.get(4)?;
        let key = Key {
            harness: row.get(1)?,
            provider: row.get(2)?,
            model: row.get(3)?,
            effort: (!effort.is_empty()).then_some(effort),
        };
        visit(row.get(0)?, key, agg(stored(row, 5)?)?)?;
    }
    Ok(count)
}

/// Rebuild rollups from raw samples one UTC day per transaction, unless the stored definition
/// is current. Each day's rows are deleted and rewritten, so an interrupted run can repeat.
/// Returns the number of days that had samples.
pub(super) fn backfill(conn: &mut Connection) -> Result<usize, Error> {
    let current: Option<String> = conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'rollup_definition'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if current.as_deref() == Some(DEFINITION) {
        return Ok(0);
    }
    let (first, last): (Option<i64>, Option<i64>) = conn.query_row(
        "SELECT min(time_ns), max(time_ns) FROM samples",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let mut days = 0;
    if let (Some(first), Some(last)) = (first, last) {
        let mut day = floor(first, DAY_NS);
        while day <= last {
            let tx = conn.transaction()?;
            tx.execute(
                "DELETE FROM rollup_hour WHERE start_ns >= ?1 AND start_ns < ?2",
                params![day, day + DAY_NS],
            )?;
            tx.execute("DELETE FROM rollup_day WHERE start_ns = ?1", [day])?;
            let mut pending = Pending::default();
            {
                let mut statement = tx.prepare(
                    "SELECT time_ns, harness, provider, model, effort, input_tokens, output_tokens,
                            cache_read_tokens, cache_creation_tokens, reasoning_tokens,
                            duration_ms, ttft_ms, duration_source IS 'estimated'
                     FROM samples WHERE time_ns >= ?1 AND time_ns < ?2",
                )?;
                let mut rows = statement.query(params![day, day + DAY_NS])?;
                while let Some(row) = rows.next()? {
                    let key = Key {
                        harness: row.get(1)?,
                        provider: row.get(2)?,
                        model: row.get(3)?,
                        effort: row.get(4)?,
                    };
                    let tokens = [
                        row.get(5)?,
                        row.get(6)?,
                        row.get(7)?,
                        row.get(8)?,
                        row.get(9)?,
                    ];
                    pending.add(
                        row.get(0)?,
                        key,
                        tokens,
                        row.get(10)?,
                        row.get(11)?,
                        row.get(12)?,
                    );
                }
            }
            if !pending.0.is_empty() {
                days += 1;
            }
            pending.flush(&tx)?;
            tx.commit()?;
            day += DAY_NS;
        }
    }
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('rollup_definition', ?1)",
        [DEFINITION],
    )?;
    Ok(days)
}

/// Expire at most 512 rows per table: hours wholly before the raw-sample window and days
/// wholly before the daily window. The hour and day holding each boundary are kept.
pub(super) fn expire(conn: &Connection, now: i64) -> Result<usize, Error> {
    let mut deleted = 0;
    for (table, cutoff) in [
        (Table::Hour, floor(now - RETENTION_NS, HOUR_NS)),
        (Table::Day, floor(now - DAILY_RETENTION_NS, DAY_NS)),
    ] {
        deleted += conn.execute(
            &format!(
                "DELETE FROM {0} WHERE rowid IN (
                     SELECT rowid FROM {0} WHERE start_ns < ?1 ORDER BY start_ns LIMIT ?2
                 )",
                table.name()
            ),
            params![cutoff, EXPIRY_BATCH],
        )?;
    }
    Ok(deleted)
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
mod tests {
    use super::*;

    /// Output, window and generation-share thresholds are inclusive; only eligible estimates flag a group.
    #[test]
    fn speed_thresholds_and_provenance() {
        let mut metrics = Agg::default();
        let output = |n| [None, Some(n), None, None, None];
        metrics.push(output(99), Some(1000.0), Some(100.0), true);
        metrics.push(output(100), Some(149.0), Some(100.0), true);
        metrics.push(output(100), Some(1000.0), Some(801.0), true);
        metrics.push(output(100), Some(1000.0), Some(800.0), false);
        let result = metrics.finish();
        assert_eq!(result["count"], 4);
        assert_eq!(result["ttft_ms"]["count"], 4);
        assert_eq!(result["speed_tokens_per_second"]["count"], 1);
        assert_eq!(result["speed_tokens_per_second"]["mean"], 500.0);
        assert_eq!(result["speed_estimated"], false);
        assert_eq!(metrics.tokens[1], Some(399));
        assert_eq!(metrics.tokens[0], None);
    }

    /// Alignment helpers floor and ceil to UTC multiples, including negative times.
    #[test]
    fn alignment() {
        assert_eq!(floor(HOUR_NS + 1, HOUR_NS), HOUR_NS);
        assert_eq!(ceil(HOUR_NS + 1, HOUR_NS), 2 * HOUR_NS);
        assert_eq!(ceil(HOUR_NS, HOUR_NS), HOUR_NS);
        assert_eq!(floor(-1, HOUR_NS), -HOUR_NS);
        assert_eq!(ceil(-1, HOUR_NS), 0);
    }
}
