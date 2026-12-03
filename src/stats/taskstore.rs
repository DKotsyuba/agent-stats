//! Task record storage: idempotent upserts, derived ratings, and the 30-day fold of task records
//! and ratings into daily aggregates kept 400 days (docs/task-records.md §9, §11, §13.1).
use super::{
    Error, RETENTION_NS,
    fold::Fold,
    prices::Table,
    rollup::{DAILY_RETENTION_NS, DAY_NS, floor},
    task::{self, Checked, Outcome, Record, RunVerdict},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::collections::{BTreeMap, HashMap};

/// Records, ratings and aggregate rows handled per table in one expiry pass.
const EXPIRY_BATCH: i64 = 512;

/// Create the task tables and the rating fold table if they are absent.
pub(super) fn create(conn: &Connection) -> Result<(), Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS tasks (
             agent_id TEXT NOT NULL,
             sequence INTEGER NOT NULL,
             revision INTEGER NOT NULL,
             finished_ns INTEGER NOT NULL,
             received_ns INTEGER NOT NULL,
             model TEXT NOT NULL,
             tier TEXT,
             record TEXT NOT NULL,
             PRIMARY KEY (agent_id, sequence)
         ) STRICT;
         CREATE INDEX IF NOT EXISTS tasks_finished ON tasks(finished_ns, sequence, agent_id);
         CREATE TABLE IF NOT EXISTS task_day (
             day_ns INTEGER NOT NULL,
             harness TEXT NOT NULL,
             provider TEXT NOT NULL,
             model TEXT NOT NULL,
             tier TEXT NOT NULL,
             effort TEXT NOT NULL,
             agg TEXT NOT NULL,
             PRIMARY KEY (day_ns, harness, provider, model, tier, effort)
         ) STRICT;
         CREATE TABLE IF NOT EXISTS rating_day (
             day_ns INTEGER NOT NULL,
             provider TEXT NOT NULL,
             model TEXT NOT NULL,
             tier TEXT NOT NULL,
             effort TEXT NOT NULL,
             source TEXT NOT NULL,
             accepted INTEGER NOT NULL,
             accepted_after_fixes INTEGER NOT NULL,
             rejected INTEGER NOT NULL,
             rounds_sum INTEGER NOT NULL,
             reasons TEXT NOT NULL,
             PRIMARY KEY (day_ns, provider, model, tier, effort, source)
         ) STRICT;",
    )?;
    Ok(())
}

/// Effect of one `record_task` write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Upsert {
    Inserted,
    Updated,
    Unchanged,
    Stale,
}

impl Upsert {
    /// Wire result label.
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Inserted => "inserted",
            Self::Updated => "updated",
            Self::Unchanged => "unchanged",
            Self::Stale => "stale",
        }
    }
}

/// Store one validated record keyed by `(agent_id, sequence)`, replacing only an older revision.
/// Inserted and updated records refresh the agent's derived rating in the same transaction.
/// Returns the effect and the revision stored afterwards.
pub(super) fn record(
    conn: &mut Connection,
    checked: &Checked,
    now: i64,
) -> Result<(Upsert, u64), Error> {
    let record = &checked.record;
    let tx = conn.transaction()?;
    let stored: Option<(i64, String)> = tx
        .query_row(
            "SELECT revision, record FROM tasks WHERE agent_id = ? AND sequence = ?",
            params![record.agent_id, record.sequence as i64],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let sent = record.revision;
    let effect = match stored {
        Some((revision, _)) if (revision as u64) > sent => {
            return Ok((Upsert::Stale, revision as u64));
        }
        Some((revision, text)) if revision as u64 == sent => {
            return if text == checked.canonical {
                Ok((Upsert::Unchanged, sent))
            } else {
                Err(Error("revision_conflict"))
            };
        }
        Some(_) => Upsert::Updated,
        None => Upsert::Inserted,
    };
    tx.execute(
        "INSERT INTO tasks (agent_id, sequence, revision, finished_ns, received_ns, model, tier, record)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
         ON CONFLICT(agent_id, sequence) DO UPDATE SET
             revision = excluded.revision, finished_ns = excluded.finished_ns,
             received_ns = excluded.received_ns, model = excluded.model, tier = excluded.tier,
             record = excluded.record",
        params![
            record.agent_id,
            record.sequence as i64,
            sent as i64,
            checked.finished_ns,
            now,
            record.model,
            record.tier_str(),
            checked.canonical,
        ],
    )?;
    derive_rating(&tx, &record.agent_id, now)?;
    tx.commit()?;
    Ok((effect, sent))
}

/// Every stored record of one agent, ordered by sequence.
pub(super) fn agent_records(conn: &Connection, agent_id: &str) -> Result<Vec<Record>, Error> {
    let mut statement =
        conn.prepare_cached("SELECT record FROM tasks WHERE agent_id = ? ORDER BY sequence")?;
    let mut rows = statement.query([agent_id])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(parse(&row.get::<_, String>(0)?)?);
    }
    Ok(out)
}

/// Parse a stored canonical record.
pub(super) fn parse(text: &str) -> Result<Record, Error> {
    serde_json::from_str(text).map_err(|_| Error("database_failure"))
}

/// Upsert the agent's derived rating from its latest unit whose last record carries a current
/// verdict, never over an explicit rating; without such a unit, drop a derived rating.
fn derive_rating(tx: &Transaction<'_>, agent_id: &str, now: i64) -> Result<(), Error> {
    let records = agent_records(tx, agent_id)?;
    let refs: Vec<&Record> = records.iter().collect();
    let (units, _) = task::units(&refs);
    let rated = units.iter().rev().find_map(|unit| {
        let last = refs[unit.last];
        let current = last.next_resume_reason != Some(task::Resume::Rework);
        last.verdict
            .filter(|_| current)
            .map(|verdict| (refs[unit.start], last, verdict, unit.rounds))
    });
    let Some((start, last, verdict, rounds)) = rated else {
        tx.execute(
            "DELETE FROM ratings WHERE agent_id = ? AND source = 'run'",
            [agent_id],
        )?;
        return Ok(());
    };
    let label = match (verdict, rounds) {
        (RunVerdict::Accept, 0) => "accepted",
        (RunVerdict::Accept, _) => "accepted_after_fixes",
        (RunVerdict::Reject, _) => "rejected",
    };
    // An accepted-first-time rating carries no reason, as with `rate_result`.
    let reason = last
        .verdict_reason
        .filter(|_| label != "accepted")
        .map(super::Reason::as_str);
    tx.execute(
        "INSERT INTO ratings (agent_id, model, provider, effort, tier, verdict, rounds, reason,
             checks_passed, checks_failed, checks_not_run, note, created_ns, updated_ns, source)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, NULL, NULL, NULL, NULL, ?9, ?9, 'run')
         ON CONFLICT(agent_id) DO UPDATE SET
             model = excluded.model, provider = excluded.provider, effort = excluded.effort,
             tier = excluded.tier, verdict = excluded.verdict, rounds = excluded.rounds,
             reason = excluded.reason, updated_ns = max(excluded.updated_ns, ratings.updated_ns)
         WHERE ratings.source = 'run' AND NOT (
             ratings.model IS excluded.model AND ratings.provider IS excluded.provider
             AND ratings.effort IS excluded.effort AND ratings.tier IS excluded.tier
             AND ratings.verdict IS excluded.verdict AND ratings.rounds IS excluded.rounds
             AND ratings.reason IS excluded.reason)",
        params![
            agent_id,
            start.model,
            start.provider,
            start.effort,
            start.tier_str(),
            label,
            rounds as i64,
            reason,
            now,
        ],
    )?;
    Ok(())
}

/// Rows folded and pruned by one expiry pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Folded {
    pub tasks: usize,
    pub ratings: usize,
    pub days: usize,
}

/// `task_day` key: UTC day, harness, provider, model, tier and effort; `''` stands for null.
type DayKey = (i64, String, String, String, String, String);

/// Fold up to 512 expiring records into `task_day` and delete them, and likewise ratings into
/// `rating_day`, in one transaction; then prune aggregate days older than 400 days.
pub(super) fn expire(
    conn: &mut Connection,
    now: i64,
    prices: Option<&Table>,
) -> Result<Folded, Error> {
    let cutoff = now - RETENTION_NS;
    let tx = conn.transaction()?;
    let expiring: Vec<(String, i64, String)> = {
        let mut statement = tx.prepare(
            "SELECT agent_id, sequence, record FROM tasks WHERE finished_ns < ?
             ORDER BY finished_ns, sequence, agent_id LIMIT ?",
        )?;
        statement
            .query_map(params![cutoff, EXPIRY_BATCH], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<Result<_, _>>()?
    };
    let mut agents: HashMap<String, Vec<Record>> = HashMap::new();
    let mut days: BTreeMap<DayKey, Fold> = BTreeMap::new();
    for (agent_id, _, text) in &expiring {
        let record = parse(text)?;
        let key = (
            floor(record.finished_ns(), DAY_NS),
            record.harness.as_str().to_owned(),
            record.provider.clone().unwrap_or_default(),
            record.model.clone(),
            record.tier_str().unwrap_or_default().to_owned(),
            record.effort.clone().unwrap_or_default(),
        );
        let fold = days.entry(key).or_default();
        fold.add_record(&record, prices.and_then(|table| table.cost(&record)));
        if record.starts_unit() {
            if !agents.contains_key(agent_id) {
                agents.insert(agent_id.clone(), agent_records(&tx, agent_id)?);
            }
            let stored = agents.get(agent_id).map(Vec::as_slice).unwrap_or_default();
            let refs: Vec<&Record> = stored.iter().collect();
            let (units, _) = task::units(&refs);
            if let Some(unit) = units
                .into_iter()
                .find(|unit| refs[unit.start].sequence == record.sequence)
            {
                // The rest of the unit is still stored, so the outcome is final; a unit still
                // waiting for its fix round folds as no signal.
                let outcome = match task::outcome(&refs, unit, now) {
                    Outcome::Pending => Outcome::NoSignal,
                    outcome => outcome,
                };
                fold.add_unit(outcome, unit.rounds);
            }
        }
    }
    for (key, fold) in &days {
        let (day, harness, provider, model, tier, effort) = key;
        let mut merged = fold.clone();
        if let Some(text) = tx
            .query_row(
                "SELECT agg FROM task_day WHERE day_ns = ? AND harness = ? AND provider = ?
                 AND model = ? AND tier = ? AND effort = ?",
                params![day, harness, provider, model, tier, effort],
                |row| row.get::<_, String>(0),
            )
            .optional()?
        {
            merged.merge(&Fold::decode(&text)?);
        }
        tx.execute(
            "INSERT OR REPLACE INTO task_day (day_ns, harness, provider, model, tier, effort, agg)
             VALUES (?, ?, ?, ?, ?, ?, ?)",
            params![
                day,
                harness,
                provider,
                model,
                tier,
                effort,
                merged.encode()?
            ],
        )?;
    }
    for (agent_id, sequence, _) in &expiring {
        tx.execute(
            "DELETE FROM tasks WHERE agent_id = ? AND sequence = ?",
            params![agent_id, sequence],
        )?;
    }
    let ratings = fold_ratings(&tx, cutoff)?;
    let mut pruned = 0;
    for table in ["task_day", "rating_day"] {
        pruned += tx.execute(
            &format!(
                "DELETE FROM {table} WHERE rowid IN (
                     SELECT rowid FROM {table} WHERE day_ns < ?1 ORDER BY day_ns LIMIT ?2
                 )"
            ),
            params![floor(now - DAILY_RETENTION_NS, DAY_NS), EXPIRY_BATCH],
        )?;
    }
    tx.commit()?;
    Ok(Folded {
        tasks: expiring.len(),
        ratings,
        days: pruned,
    })
}

/// `rating_day` key: UTC day, provider, model, tier, effort and source; `''` stands for null.
type RatingKey = (i64, String, String, String, String, String);

/// Counts per verdict, the rounds sum and reason counts of one `rating_day` row.
#[derive(Default)]
struct RatingDay {
    verdicts: [i64; 3],
    rounds: i64,
    reasons: BTreeMap<String, i64>,
}

/// Fold up to 512 ratings last changed before `cutoff` into `rating_day` and delete them.
fn fold_ratings(tx: &Transaction<'_>, cutoff: i64) -> Result<usize, Error> {
    type Row = (
        String,
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let rows: Vec<(Row, String, i64, Option<String>, String, i64)> = {
        let mut statement = tx.prepare(
            "SELECT agent_id, model, provider, effort, tier, verdict, rounds, reason, source, updated_ns
             FROM ratings WHERE updated_ns < ? ORDER BY updated_ns, agent_id LIMIT ?",
        )?;
        statement
            .query_map(params![cutoff, EXPIRY_BATCH], |row| {
                Ok((
                    (
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ),
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                ))
            })?
            .collect::<Result<_, _>>()?
    };
    let mut days: BTreeMap<RatingKey, RatingDay> = BTreeMap::new();
    for ((_, model, provider, effort, tier), verdict, rounds, reason, source, updated) in &rows {
        let key = (
            floor(*updated, DAY_NS),
            provider.clone().unwrap_or_default(),
            model.clone(),
            tier.clone().unwrap_or_default(),
            effort.clone().unwrap_or_default(),
            source.clone(),
        );
        let day = days.entry(key).or_default();
        match verdict.as_str() {
            "accepted" => day.verdicts[0] += 1,
            "accepted_after_fixes" => day.verdicts[1] += 1,
            _ => day.verdicts[2] += 1,
        }
        day.rounds += rounds;
        if let Some(reason) = reason {
            *day.reasons.entry(reason.clone()).or_default() += 1;
        }
    }
    for (key, mut day) in days {
        let (at, provider, model, tier, effort, source) = &key;
        let stored: Option<(i64, i64, i64, i64, String)> = tx
            .query_row(
                "SELECT accepted, accepted_after_fixes, rejected, rounds_sum, reasons FROM rating_day
                 WHERE day_ns = ? AND provider = ? AND model = ? AND tier = ? AND effort = ? AND source = ?",
                params![at, provider, model, tier, effort, source],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
            )
            .optional()?;
        if let Some((accepted, after_fixes, rejected, rounds, reasons)) = stored {
            day.verdicts[0] += accepted;
            day.verdicts[1] += after_fixes;
            day.verdicts[2] += rejected;
            day.rounds += rounds;
            let reasons: BTreeMap<String, i64> =
                serde_json::from_str(&reasons).map_err(|_| Error("database_failure"))?;
            for (reason, count) in reasons {
                *day.reasons.entry(reason).or_default() += count;
            }
        }
        tx.execute(
            "INSERT OR REPLACE INTO rating_day (day_ns, provider, model, tier, effort, source,
                 accepted, accepted_after_fixes, rejected, rounds_sum, reasons)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                at,
                provider,
                model,
                tier,
                effort,
                source,
                day.verdicts[0],
                day.verdicts[1],
                day.verdicts[2],
                day.rounds,
                serde_json::to_string(&day.reasons).map_err(|_| Error("database_failure"))?,
            ],
        )?;
    }
    for ((agent_id, ..), ..) in &rows {
        tx.execute("DELETE FROM ratings WHERE agent_id = ?", [agent_id])?;
    }
    Ok(rows.len())
}
