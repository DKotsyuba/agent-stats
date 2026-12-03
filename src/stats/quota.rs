//! Quota % per task (docs/task-records.md §13.2): Agent Quota `pace_snapshot` polls, finalized
//! reset cycles, per-key calibration of pp per driver unit, and leave-one-out validation.
use super::{
    Error, HOUR_NS, RETENTION_NS,
    prices::Table,
    rollup::DAILY_RETENTION_NS,
    task::{Record, exact},
    taskstore,
};
use rusqlite::{Connection, Transaction, params};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::timeout,
};

/// Interval between `pace_snapshot` polls.
pub(super) const POLL_INTERVAL: Duration = Duration::from_secs(300);
/// Deadline for one poll, connect to last byte.
const POLL_TIMEOUT: Duration = Duration::from_secs(5);
/// Largest accepted `pace_snapshot` response.
const MAX_RESPONSE: u64 = 8 * 1024 * 1024;
/// A cycle is finalized this long after its reset, so records of tasks spanning it can arrive.
const FINALIZE_AFTER_NS: i64 = 2 * HOUR_NS;
/// Cycle resets are identified to the minute; providers report sub-second jitter.
const RESET_GRAIN_NS: i64 = 60_000_000_000;
/// Well-covered cycles per driver used for k.
const CYCLES: usize = 8;
/// Fewest well-covered cycles that give an estimate.
const MIN_CYCLES: usize = 3;
/// Minimum observed share of the period for a well-covered cycle.
const MIN_COVERAGE: f64 = 0.8;
/// Minimum consumption, in pp, of a well-covered cycle or a solo validation interval.
const MIN_CONSUMED_PP: f64 = 2.0;
/// Largest increase between consecutive polls of a well-covered cycle, in pp.
const MAX_RISE_PP: f64 = 1.0;
/// Rows deleted per table in one expiry pass.
const EXPIRY_BATCH: i64 = 512;

/// Create the poll, cycle and calibration tables if they are absent.
pub(super) fn create(conn: &Connection) -> Result<(), Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS quota_polls (
             quota_key TEXT NOT NULL,
             window_name TEXT NOT NULL,
             observed_ns INTEGER NOT NULL,
             period_s INTEGER NOT NULL,
             remaining REAL NOT NULL,
             reset_ns INTEGER NOT NULL,
             owner_reserve INTEGER NOT NULL,
             poll_ns INTEGER NOT NULL,
             PRIMARY KEY (quota_key, window_name, observed_ns)
         ) STRICT;
         CREATE INDEX IF NOT EXISTS quota_polls_observed ON quota_polls(observed_ns);
         CREATE TABLE IF NOT EXISTS quota_cycles (
             quota_key TEXT NOT NULL,
             window_name TEXT NOT NULL,
             reset_ns INTEGER NOT NULL,
             period_s INTEGER NOT NULL,
             first_ns INTEGER NOT NULL,
             last_ns INTEGER NOT NULL,
             polls INTEGER NOT NULL,
             consumed_pp REAL NOT NULL,
             coverage REAL NOT NULL,
             max_rise REAL NOT NULL,
             d_usd REAL,
             d_calls REAL,
             finalized_ns INTEGER NOT NULL,
             PRIMARY KEY (quota_key, window_name, reset_ns)
         ) STRICT;
         CREATE TABLE IF NOT EXISTS quota_calibration (
             quota_key TEXT NOT NULL,
             period_label TEXT NOT NULL,
             period_s INTEGER NOT NULL,
             driver TEXT,
             k REAL,
             cycles INTEGER NOT NULL,
             k_cv REAL,
             validation_n INTEGER NOT NULL,
             median_rel_error REAL,
             p90_rel_error REAL,
             upper_bound INTEGER NOT NULL,
             last_reset_ns INTEGER,
             PRIMARY KEY (quota_key, period_label)
         ) STRICT;",
    )?;
    Ok(())
}

/// Period label: `5h`, `7d`, or `<n>s` for any other period.
pub(super) fn label(period_s: i64) -> String {
    match period_s {
        18_000 => "5h".into(),
        604_800 => "7d".into(),
        other => format!("{other}s"),
    }
}

/// One observed window of one quota key.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Poll {
    pub key: String,
    pub window: String,
    pub period_s: i64,
    pub remaining: f64,
    pub reset_ns: i64,
    pub observed_ns: i64,
    pub owner_reserve: bool,
}

/// Convert finite, non-negative epoch seconds to nanoseconds.
fn seconds_ns(value: &Value) -> Option<i64> {
    let seconds = value
        .as_f64()
        .filter(|value| value.is_finite() && *value >= 0.0)?;
    let ns = (seconds * 1e9).round();
    (ns < i64::MAX as f64).then_some(ns as i64)
}

/// Project a `pace_snapshot` result (schema 1) to polls. Windows without a period, balance, reset
/// or observation, and keys that are not labels, are skipped. An account is shared with the owner
/// when any of its bindings carries a `reserve`.
pub(super) fn parse_snapshot(result: &Value) -> Result<Vec<Poll>, Error> {
    let invalid = || Error("invalid_quota_snapshot");
    if result["schema_version"].as_u64() != Some(1) {
        return Err(invalid());
    }
    let accounts = result["accounts"].as_array().ok_or_else(invalid)?;
    let mut polls = Vec::new();
    for account in accounts {
        let Some(name) = account["account"].as_str() else {
            continue;
        };
        let owner_reserve = account["bindings"]
            .as_array()
            .is_some_and(|bindings| bindings.iter().any(|binding| !binding["reserve"].is_null()));
        for window in account["windows"].as_array().into_iter().flatten() {
            let (Some(lane), Some(kind)) = (window["lane"].as_str(), window["window"].as_str())
            else {
                continue;
            };
            let key = format!("{name}::{lane}");
            let period = window["period_seconds"]
                .as_f64()
                .filter(|period| period.is_finite() && *period >= 1.0 && *period <= 1e9)
                .map(|period| period.round() as i64);
            let remaining = window["remaining_percent"]
                .as_f64()
                .filter(|value| value.is_finite() && (0.0..=1000.0).contains(value));
            let (Some(period_s), Some(remaining), Some(reset), Some(observed)) = (
                period,
                remaining,
                seconds_ns(&window["reset_at"]),
                seconds_ns(&window["observed_at"]),
            ) else {
                continue;
            };
            if !super::normalize::label(&key) || !super::normalize::label(kind) {
                continue;
            }
            polls.push(Poll {
                key,
                window: kind.into(),
                period_s,
                remaining,
                reset_ns: (reset + RESET_GRAIN_NS / 2).div_euclid(RESET_GRAIN_NS) * RESET_GRAIN_NS,
                observed_ns: observed,
                owner_reserve,
            });
        }
    }
    Ok(polls)
}

/// Read one `pace_snapshot` from Agent Quota, verifying the server's kernel UID first.
pub(super) async fn fetch(path: &Path, server_uid: u32) -> Result<Value, Error> {
    timeout(POLL_TIMEOUT, async {
        let mut stream = UnixStream::connect(path)
            .await
            .map_err(|_| Error("quota_unavailable"))?;
        if stream.peer_cred().map(|peer| peer.uid()).ok() != Some(server_uid) {
            return Err(Error("quota_untrusted"));
        }
        stream
            .write_all(b"{\"version\":1,\"method\":\"pace_snapshot\",\"accounts\":[]}\n")
            .await
            .map_err(|_| Error("quota_unavailable"))?;
        let mut frame = Vec::new();
        BufReader::new((&mut stream).take(MAX_RESPONSE))
            .read_until(b'\n', &mut frame)
            .await
            .map_err(|_| Error("quota_unavailable"))?;
        let reply: Value =
            serde_json::from_slice(&frame).map_err(|_| Error("invalid_quota_snapshot"))?;
        if reply["version"].as_u64() != Some(1) || !reply["result"].is_object() {
            return Err(Error("invalid_quota_snapshot"));
        }
        Ok(reply["result"].clone())
    })
    .await
    .map_err(|_| Error("quota_timeout"))?
}

/// Outcome of storing one poll pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Stored {
    pub polls: usize,
    pub cycles: usize,
}

/// Store new observations, finalize due cycles and recompute calibration in one transaction.
pub(super) fn store(
    conn: &mut Connection,
    polls: &[Poll],
    now: i64,
    prices: Option<&Table>,
) -> Result<Stored, Error> {
    let tx = conn.transaction()?;
    let mut stored = 0;
    {
        let mut insert = tx.prepare_cached(
            "INSERT OR IGNORE INTO quota_polls (quota_key, window_name, observed_ns, period_s,
                 remaining, reset_ns, owner_reserve, poll_ns) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )?;
        for poll in polls {
            stored += insert.execute(params![
                poll.key,
                poll.window,
                poll.observed_ns,
                poll.period_s,
                poll.remaining,
                poll.reset_ns,
                poll.owner_reserve,
                now,
            ])?;
        }
    }
    let tasks = tasks(&tx, prices)?;
    let cycles = finalize(&tx, now, &tasks)?;
    calibrate(&tx, &tasks)?;
    tx.commit()?;
    Ok(Stored {
        polls: stored,
        cycles,
    })
}

/// Expire polls after 30 days and cycles after 400 days, at most 512 rows each.
pub(super) fn expire(conn: &Connection, now: i64) -> Result<usize, Error> {
    let mut deleted = conn.execute(
        "DELETE FROM quota_polls WHERE rowid IN (
             SELECT rowid FROM quota_polls WHERE observed_ns < ? ORDER BY observed_ns LIMIT ?)",
        params![now - RETENTION_NS, EXPIRY_BATCH],
    )?;
    deleted += conn.execute(
        "DELETE FROM quota_cycles WHERE rowid IN (
             SELECT rowid FROM quota_cycles WHERE reset_ns < ? ORDER BY reset_ns LIMIT ?)",
        params![now - DAILY_RETENTION_NS, EXPIRY_BATCH],
    )?;
    Ok(deleted)
}

/// The quota-relevant part of one stored record.
struct Task {
    keys: Vec<String>,
    start: i64,
    end: i64,
    usd: Option<f64>,
    calls: Option<f64>,
}

impl Task {
    /// The task's share of its run that falls inside `[from, to]`.
    fn overlap(&self, from: i64, to: i64) -> f64 {
        if self.end <= self.start {
            return if (from..=to).contains(&self.start) {
                1.0
            } else {
                0.0
            };
        }
        let inside = (self.end.min(to) - self.start.max(from)).max(0);
        inside as f64 / (self.end - self.start) as f64
    }

    /// Driver value: USD at current prices or model calls.
    fn driver(&self, driver: Driver) -> Option<f64> {
        match driver {
            Driver::Usd => self.usd,
            Driver::Calls => self.calls,
        }
    }
}

/// Stored records with quota keys that started, with costs at the given prices.
fn tasks(conn: &Connection, prices: Option<&Table>) -> Result<Vec<Task>, Error> {
    let mut statement = conn.prepare("SELECT record FROM tasks")?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let record = taskstore::parse(&row.get::<_, String>(0)?)?;
        if let Some(task) = lite(&record, prices.and_then(|table| table.cost(&record))) {
            out.push(task);
        }
    }
    Ok(out)
}

/// Project a record for quota accounting; records that never started or have no keys are skipped.
fn lite(record: &Record, usd: Option<f64>) -> Option<Task> {
    let start = record.started_ns()?;
    (!record.quota_keys.is_empty()).then(|| Task {
        keys: record.quota_keys.clone(),
        start,
        end: record.finished_ns(),
        usd,
        calls: record.model_calls.map(|calls| calls as f64),
    })
}

/// Consumption drivers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Driver {
    Usd,
    Calls,
}

impl Driver {
    /// Wire label.
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Usd => "usd",
            Self::Calls => "model_calls",
        }
    }

    /// Parse a stored label.
    fn parse(text: &str) -> Option<Self> {
        match text {
            "usd" => Some(Self::Usd),
            "model_calls" => Some(Self::Calls),
            _ => None,
        }
    }
}

/// Finalize every cycle whose reset is at least 2 h old and that has no row yet.
fn finalize(tx: &Transaction<'_>, now: i64, tasks: &[Task]) -> Result<usize, Error> {
    let due: Vec<(String, String, i64, i64)> = {
        let mut statement = tx.prepare(
            "SELECT DISTINCT p.quota_key, p.window_name, p.reset_ns, p.period_s FROM quota_polls p
             WHERE p.reset_ns + ?1 <= ?2 AND NOT EXISTS (
                 SELECT 1 FROM quota_cycles c WHERE c.quota_key = p.quota_key
                 AND c.window_name = p.window_name AND c.reset_ns = p.reset_ns)",
        )?;
        statement
            .query_map(params![FINALIZE_AFTER_NS, now], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<Result<_, _>>()?
    };
    let mut points = tx.prepare(
        "SELECT observed_ns, remaining FROM quota_polls
         WHERE quota_key = ? AND window_name = ? AND reset_ns = ? ORDER BY observed_ns",
    )?;
    for (key, window, reset, period_s) in &due {
        let polls: Vec<(i64, f64)> = points
            .query_map(params![key, window, reset], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<Result<_, _>>()?;
        let (Some(first), Some(last)) = (polls.first(), polls.last()) else {
            continue;
        };
        let max_rise = polls
            .windows(2)
            .map(|pair| pair[1].1 - pair[0].1)
            .fold(0.0, f64::max);
        let driver = |driver: Driver| -> Option<f64> {
            let mut sum = 0.0;
            for task in tasks.iter().filter(|task| task.keys.contains(key)) {
                let share = task.overlap(first.0, last.0);
                if share > 0.0 {
                    sum += task.driver(driver)? * share;
                }
            }
            Some(sum)
        };
        tx.execute(
            "INSERT OR IGNORE INTO quota_cycles (quota_key, window_name, reset_ns, period_s,
                 first_ns, last_ns, polls, consumed_pp, coverage, max_rise, d_usd, d_calls,
                 finalized_ns) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                key,
                window,
                reset,
                period_s,
                first.0,
                last.0,
                polls.len() as i64,
                first.1 - last.1,
                (last.0 - first.0) as f64 / (*period_s as f64 * 1e9),
                max_rise,
                driver(Driver::Usd),
                driver(Driver::Calls),
                now,
            ],
        )?;
    }
    Ok(due.len())
}

/// One finalized cycle.
struct Cycle {
    window: String,
    reset_ns: i64,
    consumed: f64,
    coverage: f64,
    max_rise: f64,
    d: [Option<f64>; 2],
}

impl Cycle {
    /// `k = consumed / D` for a well-covered cycle and driver.
    fn k(&self, driver: Driver) -> Option<f64> {
        let d = self.d[driver as usize]?;
        (self.coverage >= MIN_COVERAGE
            && self.consumed >= MIN_CONSUMED_PP
            && d > 0.0
            && self.max_rise <= MAX_RISE_PP)
            .then(|| self.consumed / d)
    }
}

/// Median of sorted values.
fn median(sorted: &[f64]) -> Option<f64> {
    exact(sorted, 0.5)
}

/// k and its MAD/median dispersion from the newest well-covered cycles with a reset before
/// `before`; `cycles` sorted newest first. Returns `(k, k_cv, cycles used)`.
fn estimate(cycles: &[Cycle], driver: Driver, before: i64) -> Option<(f64, f64, usize)> {
    let mut ks: Vec<f64> = cycles
        .iter()
        .filter(|cycle| cycle.reset_ns < before)
        .filter_map(|cycle| cycle.k(driver))
        .take(CYCLES)
        .collect();
    if ks.len() < MIN_CYCLES {
        return None;
    }
    ks.sort_by(f64::total_cmp);
    let k = median(&ks)?;
    let mut deviations: Vec<f64> = ks.iter().map(|value| (value - k).abs()).collect();
    deviations.sort_by(f64::total_cmp);
    let mad = median(&deviations)?;
    let cv = if k > 0.0 { mad / k } else { f64::INFINITY };
    Some((k, cv, ks.len()))
}

/// Lower `k_cv` wins; a tie or a missing calls estimate selects USD.
fn choose(
    usd: Option<(f64, f64, usize)>,
    calls: Option<(f64, f64, usize)>,
) -> Option<(Driver, (f64, f64, usize))> {
    match (usd, calls) {
        (Some(usd), Some(calls)) if calls.1 < usd.1 => Some((Driver::Calls, calls)),
        (Some(usd), _) => Some((Driver::Usd, usd)),
        (None, Some(calls)) => Some((Driver::Calls, calls)),
        (None, None) => None,
    }
}

/// One observed point of a window.
struct Point {
    observed: i64,
    remaining: f64,
    reset: i64,
}

/// Recompute `quota_calibration` from finalized cycles, polls and stored records.
fn calibrate(tx: &Transaction<'_>, tasks: &[Task]) -> Result<(), Error> {
    let mut groups: BTreeMap<(String, String), (i64, Vec<Cycle>)> = BTreeMap::new();
    {
        let mut statement = tx.prepare(
            "SELECT quota_key, window_name, reset_ns, period_s, consumed_pp, coverage, max_rise,
                    d_usd, d_calls FROM quota_cycles ORDER BY reset_ns DESC",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let period_s: i64 = row.get(3)?;
            let entry = groups
                .entry((row.get(0)?, label(period_s)))
                .or_insert_with(|| (period_s, Vec::new()));
            entry.1.push(Cycle {
                window: row.get(1)?,
                reset_ns: row.get(2)?,
                consumed: row.get(4)?,
                coverage: row.get(5)?,
                max_rise: row.get(6)?,
                d: [row.get(7)?, row.get(8)?],
            });
        }
    }
    let mut points: HashMap<(String, String), Vec<Point>> = HashMap::new();
    let mut reserve: HashMap<String, bool> = HashMap::new();
    {
        let mut statement = tx.prepare(
            "SELECT quota_key, window_name, observed_ns, remaining, reset_ns, owner_reserve
             FROM quota_polls ORDER BY observed_ns",
        )?;
        let mut rows = statement.query([])?;
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            reserve.insert(key.clone(), row.get(5)?);
            points.entry((key, row.get(1)?)).or_default().push(Point {
                observed: row.get(2)?,
                remaining: row.get(3)?,
                reset: row.get(4)?,
            });
        }
    }
    tx.execute("DELETE FROM quota_calibration", [])?;
    let mut insert = tx.prepare(
        "INSERT INTO quota_calibration (quota_key, period_label, period_s, driver, k, cycles, k_cv,
             validation_n, median_rel_error, p90_rel_error, upper_bound, last_reset_ns)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )?;
    for ((key, period_label), (period_s, cycles)) in &groups {
        let usd = estimate(cycles, Driver::Usd, i64::MAX);
        let calls = estimate(cycles, Driver::Calls, i64::MAX);
        let chosen = choose(usd, calls);
        let mut errors = Vec::new();
        if let Some((driver, _)) = chosen {
            let windows: Vec<&String> = {
                let mut names: Vec<&String> = cycles.iter().map(|cycle| &cycle.window).collect();
                names.sort();
                names.dedup();
                names
            };
            let keyed: Vec<&Task> = tasks
                .iter()
                .filter(|task| task.keys.contains(key))
                .collect();
            for window in windows {
                let Some(series) = points.get(&(key.clone(), window.clone())) else {
                    continue;
                };
                for task in &keyed {
                    if let Some(error) = validate(task, &keyed, series, cycles, driver) {
                        errors.push(error);
                    }
                }
            }
        }
        errors.sort_by(f64::total_cmp);
        let fallback = usd
            .map_or(0, |usd| usd.2)
            .max(calls.map_or(0, |calls| calls.2));
        insert.execute(params![
            key,
            period_label,
            period_s,
            chosen.map(|(driver, _)| driver.as_str()),
            chosen.map(|(_, (k, _, _))| k),
            chosen.map_or(fallback, |(_, (_, _, used))| used) as i64,
            chosen.map(|(_, (_, cv, _))| cv).filter(|cv| cv.is_finite()),
            errors.len() as i64,
            median(&errors),
            exact(&errors, 0.9),
            reserve.get(key).copied().unwrap_or(false),
            cycles.iter().map(|cycle| cycle.reset_ns).max(),
        ])?;
    }
    Ok(())
}

/// Relative error of one solo interval: polls bracketing the task in one cycle, no other task of
/// the key overlapping them, at least 2 pp consumed, predicted with k from earlier cycles only.
fn validate(
    task: &Task,
    keyed: &[&Task],
    series: &[Point],
    cycles: &[Cycle],
    driver: Driver,
) -> Option<f64> {
    let after_start = series.partition_point(|point| point.observed <= task.start);
    let before = series.get(after_start.checked_sub(1)?)?;
    let after = series.get(series.partition_point(|point| point.observed < task.end))?;
    let observed = before.remaining - after.remaining;
    if before.reset != after.reset || observed < MIN_CONSUMED_PP {
        return None;
    }
    let solo = keyed.iter().all(|other| {
        std::ptr::eq(*other, task) || other.end < before.observed || other.start > after.observed
    });
    if !solo {
        return None;
    }
    let (k, _, _) = estimate(cycles, driver, before.reset)?;
    let predicted = task.driver(driver)? * k;
    Some((predicted - observed).abs() / observed)
}

/// Calibration of one quota key and period label, as read by `task_stats`.
#[derive(Clone, Debug)]
pub(super) struct Calibration {
    pub driver: Option<Driver>,
    pub k: Option<f64>,
    pub cycles: i64,
    pub validation_n: i64,
    pub median_rel_error: Option<f64>,
    pub upper_bound: bool,
}

/// Every calibration row, keyed by period label and then quota key.
pub(super) fn calibrations(
    conn: &Connection,
) -> Result<BTreeMap<String, BTreeMap<String, Calibration>>, Error> {
    let mut statement = conn.prepare(
        "SELECT quota_key, period_label, driver, k, cycles, validation_n, median_rel_error,
                upper_bound FROM quota_calibration",
    )?;
    let mut rows = statement.query([])?;
    let mut out: BTreeMap<String, BTreeMap<String, Calibration>> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let driver: Option<String> = row.get(2)?;
        out.entry(row.get(1)?).or_default().insert(
            row.get(0)?,
            Calibration {
                driver: driver.as_deref().and_then(Driver::parse),
                k: row.get(3)?,
                cycles: row.get(4)?,
                validation_n: row.get(5)?,
                median_rel_error: row.get(6)?,
                upper_bound: row.get(7)?,
            },
        );
    }
    Ok(out)
}

/// The `quota_calibration` read op.
pub(super) fn report(conn: &Connection) -> Result<Value, Error> {
    let mut statement = conn.prepare(
        "SELECT quota_key, period_label, period_s, driver, k, cycles, k_cv, validation_n,
                median_rel_error, p90_rel_error, upper_bound, last_reset_ns
         FROM quota_calibration ORDER BY quota_key, period_label",
    )?;
    let keys = statement
        .query_map([], |row| {
            Ok(json!({
                "quota_key": row.get::<_, String>(0)?,
                "period_label": row.get::<_, String>(1)?,
                "period_seconds": row.get::<_, i64>(2)?,
                "driver": row.get::<_, Option<String>>(3)?,
                "k": row.get::<_, Option<f64>>(4)?,
                "cycles": row.get::<_, i64>(5)?,
                "k_cv": row.get::<_, Option<f64>>(6)?,
                "validation_n": row.get::<_, i64>(7)?,
                "median_rel_error": row.get::<_, Option<f64>>(8)?,
                "p90_rel_error": row.get::<_, Option<f64>>(9)?,
                "upper_bound": row.get::<_, bool>(10)?,
                "last_reset_unix_ns": row.get::<_, Option<i64>>(11)?.map(|ns| ns.to_string()),
            }))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(json!({"keys": keys}))
}

/// The estimate for one task and label: the largest `driver × k` over its calibrated keys.
pub(super) fn estimate_task<'a>(
    record: &Record,
    usd: Option<f64>,
    calibrations: &'a BTreeMap<String, Calibration>,
) -> Option<(f64, &'a String, &'a Calibration)> {
    let calls = record.model_calls.map(|calls| calls as f64);
    record
        .quota_keys
        .iter()
        .filter_map(|key| {
            let (key, calibration) = calibrations.get_key_value(key)?;
            let value = match calibration.driver? {
                Driver::Usd => usd?,
                Driver::Calls => calls?,
            } * calibration.k?;
            Some((value, key, calibration))
        })
        .max_by(|left, right| left.0.total_cmp(&right.0))
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
mod tests {
    use super::*;

    /// Period labels follow the contract, including Codex minute windows.
    #[test]
    fn period_labels() {
        assert_eq!(label(18_000), "5h");
        assert_eq!(label(604_800), "7d");
        assert_eq!(label(2_592_000), "2592000s");
    }

    /// Snapshot projection keys windows by `<account>::<lane>`, rounds resets to the minute,
    /// skips unusable windows and flags accounts with an owner reserve.
    #[test]
    fn snapshot_projection() {
        let snapshot = json!({"schema_version": 1, "accounts": [
            {"account": "acct-glm", "bindings": [{"reserve": null}], "windows": [
                {"lane": "primary", "window": "five_hour", "period_seconds": 18000.0,
                 "remaining_percent": 98.0, "reset_at": 1796336937.914, "observed_at": 1796320204.5},
                {"lane": "primary", "window": "seven_day", "period_seconds": null,
                 "remaining_percent": 95.0, "reset_at": 1796860000.0, "observed_at": 1796320204.5}]},
            {"account": "sub", "bindings": [{"reserve": {"threshold_percent": 10.0}}], "windows": [
                {"lane": "secondary", "window": "seven_day", "period_seconds": 604800.0,
                 "remaining_percent": 97.0, "reset_at": 1796878799.665, "observed_at": 1796320000.0}]}
        ]});
        let polls = parse_snapshot(&snapshot).expect("snapshot");
        assert_eq!(polls.len(), 2);
        assert_eq!(polls[0].key, "acct-glm::primary");
        assert_eq!(polls[0].reset_ns, 1_796_336_940_000_000_000);
        assert_eq!(polls[0].observed_ns, 1_796_320_204_500_000_000);
        assert!(!polls[0].owner_reserve);
        assert_eq!(polls[1].key, "sub::secondary");
        assert!(polls[1].owner_reserve);
        assert!(parse_snapshot(&json!({"schema_version": 2, "accounts": []})).is_err());
    }

    /// k is the median of the newest eight well-covered cycles, at least three, with MAD/median.
    #[test]
    fn estimates_and_driver_choice() {
        let cycle = |reset: i64, consumed: f64, usd: f64, calls: Option<f64>| Cycle {
            window: "five_hour".into(),
            reset_ns: reset,
            consumed,
            coverage: 0.9,
            max_rise: 0.0,
            d: [Some(usd), calls],
        };
        let mut cycles: Vec<Cycle> = (0..10)
            .rev()
            .map(|at| cycle(at, 10.0, 10.0 / (1.0 + at as f64 / 10.0), Some(100.0)))
            .collect();
        // Badly covered cycles never count.
        cycles[0].coverage = 0.5;
        let (k, cv, used) = estimate(&cycles, Driver::Usd, i64::MAX).expect("usd");
        assert_eq!(used, 8);
        assert!((k - 1.45).abs() < 1e-9, "{k}");
        assert!(cv > 0.0);
        let calls = estimate(&cycles, Driver::Calls, i64::MAX).expect("calls");
        assert_eq!((calls.0, calls.1), (0.1, 0.0));
        assert_eq!(
            choose(Some((k, cv, 8)), Some(calls)).map(|c| c.0),
            Some(Driver::Calls)
        );
        assert_eq!(
            choose(Some((k, 0.0, 8)), Some(calls)).map(|c| c.0),
            Some(Driver::Usd)
        );
        assert_eq!(
            choose(Some((k, cv, 8)), None).map(|c| c.0),
            Some(Driver::Usd)
        );
        // Leave-one-out: only cycles strictly before the reset count; three are needed.
        assert!(estimate(&cycles, Driver::Usd, 2).is_none());
        assert_eq!(
            estimate(&cycles, Driver::Usd, 3).map(|estimate| estimate.2),
            Some(3)
        );
        // Each well-covered condition is required.
        let mut bad = cycle(0, 1.9, 1.0, None);
        assert!(bad.k(Driver::Usd).is_none());
        bad.consumed = 5.0;
        bad.max_rise = 1.5;
        assert!(bad.k(Driver::Usd).is_none());
        bad.max_rise = 1.0;
        assert_eq!(bad.k(Driver::Usd), Some(5.0));
        bad.d[0] = Some(0.0);
        assert!(bad.k(Driver::Usd).is_none());
        assert!(bad.k(Driver::Calls).is_none());
    }

    /// Partial overlap scales a task's driver by the share of its run inside the span.
    #[test]
    fn overlap_share() {
        let task = Task {
            keys: vec!["k".into()],
            start: 100,
            end: 200,
            usd: Some(1.0),
            calls: None,
        };
        assert_eq!(task.overlap(150, 400), 0.5);
        assert_eq!(task.overlap(0, 400), 1.0);
        assert_eq!(task.overlap(300, 400), 0.0);
        let instant = Task { end: 100, ..task };
        assert_eq!(instant.overlap(50, 150), 1.0);
    }
}
