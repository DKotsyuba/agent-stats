//! Read ops `task_stats` and `task_list` (docs/task-records.md §12): exact percentiles over
//! stored records within 30 days, log-bucket histograms with daily aggregates beyond.
use super::{
    Error, RETENTION_NS, Window,
    fold::Fold,
    histogram,
    prices::Table,
    quota::{self, Calibration},
    rollup::{DAY_NS, ceil},
    task::{self, DISTS, FINISHES, OUTCOMES, Outcome, Record, STATUSES, WORK},
    taskstore,
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet, HashMap};

/// Stored records one request may touch.
const MAX_ROWS: usize = 100_000;
/// Groups one response may hold.
const MAX_GROUPS: usize = 1024;
/// Default and largest `task_list` page.
const DEFAULT_PAGE: i64 = 20;
const MAX_PAGE: i64 = 100;
/// Tier letters accepted by filters.
const TIERS: [&str; 7] = ["S", "A", "B", "C", "D", "E", "F"];

/// `task_stats` grouping dimensions besides the model.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TaskGroup {
    Model,
    ModelTier,
    ModelEffort,
    ProviderModel,
    HarnessModel,
}

impl TaskGroup {
    /// Parse the wire name.
    fn parse(text: &str) -> Result<Self, Error> {
        Ok(match text {
            "model" => Self::Model,
            "model+tier" => Self::ModelTier,
            "model+effort" => Self::ModelEffort,
            "provider+model" => Self::ProviderModel,
            "harness+model" => Self::HarnessModel,
            _ => return Err(Error("invalid_group_by")),
        })
    }

    /// Name of the extra key dimension, if any.
    fn dimension(self) -> Option<&'static str> {
        match self {
            Self::Model => None,
            Self::ModelTier => Some("tier"),
            Self::ModelEffort => Some("effort"),
            Self::ProviderModel => Some("provider"),
            Self::HarnessModel => Some("harness"),
        }
    }

    /// Group key of a record or daily aggregate.
    fn key(self, dims: &Dims<'_>) -> Key {
        let extra = match self {
            Self::Model => None,
            Self::ModelTier => dims.tier.map(str::to_owned),
            Self::ModelEffort => dims.effort.map(str::to_owned),
            Self::ProviderModel => dims.provider.map(str::to_owned),
            Self::HarnessModel => Some(dims.harness.to_owned()),
        };
        (dims.model.to_owned(), extra)
    }
}

/// Group key: model and the requested dimension (null when missing).
type Key = (String, Option<String>);

/// Key dimensions of one record or aggregate row.
struct Dims<'a> {
    model: &'a str,
    harness: &'a str,
    provider: Option<&'a str>,
    effort: Option<&'a str>,
    tier: Option<&'a str>,
}

impl<'a> Dims<'a> {
    /// Dimensions of a record.
    fn of(record: &'a Record) -> Self {
        Self {
            model: &record.model,
            harness: record.harness.as_str(),
            provider: record.provider.as_deref(),
            effort: record.effort.as_deref(),
            tier: record.tier_str(),
        }
    }
}

/// Optional model and tier filters; `Some(None)` selects untiered records.
struct Filter {
    model: Option<String>,
    tier: Option<Option<String>>,
}

impl Filter {
    /// Validate filter values with their own error codes.
    fn new(model: Option<String>, tier: Option<String>) -> Result<Self, Error> {
        if model
            .as_deref()
            .is_some_and(|model| !super::normalize::label(model))
        {
            return Err(Error("invalid_model"));
        }
        let tier = match tier.as_deref() {
            None => None,
            Some("none") => Some(None),
            Some(letter) if TIERS.contains(&letter) => Some(Some(letter.to_owned())),
            Some(_) => return Err(Error("invalid_tier")),
        };
        Ok(Self { model, tier })
    }

    /// Whether a record or aggregate passes both filters.
    fn admits(&self, dims: &Dims<'_>) -> bool {
        self.model
            .as_deref()
            .is_none_or(|model| model == dims.model)
            && self
                .tier
                .as_ref()
                .is_none_or(|tier| tier.as_deref() == dims.tier)
    }
}

/// One group: mergeable aggregates plus exact values from stored records.
#[derive(Default)]
struct Acc {
    fold: Fold,
    exact: [Vec<f64>; DISTS.len()],
    work: [Vec<f64>; WORK.len()],
    shares: Vec<f64>,
    /// Per period label: each estimated task's value and its contributing key's calibration.
    quota: BTreeMap<String, Vec<(f64, String, Calibration)>>,
    /// Each priced task's subscription cost, with its window label and calibration cycles.
    subscription: Vec<(f64, String, i64)>,
    /// Records with a quota key on an account that has a plan.
    plan_priced: u64,
}

impl Acc {
    /// Count one stored record.
    fn add(&mut self, record: &Record, cost: Option<f64>) {
        self.fold.add_record(record, cost);
        for (values, value) in self.exact.iter_mut().zip(record.dists(cost)) {
            values.extend(value);
        }
        if let Some(work) = &record.work {
            for (values, value) in self.work.iter_mut().zip(work.values()) {
                values.extend(value);
            }
            if let Some((batched, turns)) = work.batched_share() {
                self.shares.push(batched as f64 / turns as f64);
            }
        }
    }

    /// Wire group; quantiles are exact over stored values or read from the merged histograms.
    fn finish(mut self, exact: bool) -> Value {
        let fold = &self.fold;
        let mut dist = Map::new();
        for (at, name) in DISTS.iter().enumerate() {
            let histogram = &fold.dists[at];
            let count = histogram.count();
            let quantiles = if count == 0 {
                vec![None; 3]
            } else if exact {
                let values = &mut self.exact[at];
                values.sort_by(f64::total_cmp);
                [0.1, 0.5, 0.9]
                    .iter()
                    .map(|p| task::exact(values, *p))
                    .collect()
            } else {
                histogram
                    .quantiles(&[0.1, 0.5, 0.9])
                    .into_iter()
                    .map(Some)
                    .collect()
            };
            let mean = (count > 0).then(|| histogram.sum() / count as f64);
            dist.insert(
                (*name).into(),
                json!({"count": count, "mean": mean, "p10": quantiles[0], "p50": quantiles[1],
                    "p90": quantiles[2]}),
            );
        }
        let mut work = Map::new();
        for (at, name) in WORK.iter().enumerate() {
            let (n, sum) = fold.work[at];
            let values = &mut self.work[at];
            values.sort_by(f64::total_cmp);
            work.insert(
                (*name).into(),
                json!({"n": n, "sum": sum, "mean": (n > 0).then_some(sum / n as f64),
                    "p50": if exact { task::exact(values, 0.5) } else { None }}),
            );
        }
        let (share_n, batched, turns) = fold.share;
        work.insert(
            "batched_turn_share".into(),
            json!({"n": share_n, "pooled": (turns > 0).then_some(batched as f64 / turns as f64),
                "p50": if exact { task::exact(&self.shares, 0.5) } else { None }}),
        );
        let rated: u64 = fold.outcomes[..6].iter().sum();
        let mut outcome = Map::new();
        outcome.insert("units".into(), json!(fold.units));
        outcome.insert("rated".into(), json!(rated));
        for (name, count) in OUTCOMES.iter().zip(fold.outcomes) {
            outcome.insert((*name).into(), json!(count));
        }
        outcome.insert(
            "mean_score".into(),
            json!((rated > 0).then_some(fold.score_sum / rated as f64)),
        );
        outcome.insert(
            "mean_rework_rounds".into(),
            json!((fold.units > 0).then_some(fold.rework_sum as f64 / fold.units as f64)),
        );
        let denominator = fold.count - fold.status[3];
        let status: Map<String, Value> = STATUSES
            .iter()
            .zip(fold.status)
            .map(|(name, count)| ((*name).into(), json!(count)))
            .collect();
        let finish: Map<String, Value> = FINISHES
            .iter()
            .zip(fold.finish)
            .map(|(name, count)| ((*name).into(), json!(count)))
            .collect();
        let quota: Map<String, Value> = self
            .quota
            .into_iter()
            .map(|(label, estimates)| (label, quota_group(estimates)))
            .collect();
        let subscription = &mut self.subscription;
        subscription.sort_by(|left, right| left.0.total_cmp(&right.0));
        // Subscription figures need per-task estimates, so they exist for windows of at most 30 days.
        let priced = exact && !subscription.is_empty();
        let mut windows: BTreeSet<&str> = subscription
            .iter()
            .map(|(_, label, _)| label.as_str())
            .collect();
        let (window, period_seconds) = match (windows.len(), windows.pop_first()) {
            (1, Some(only)) => (only, window_seconds(only)),
            _ => ("mixed", None),
        };
        let mut group = json!({
            "count": fold.count, "status": status, "finish_status": finish,
            "success_rate": (denominator > 0).then(|| fold.status[0] as f64 / denominator as f64),
            "dist": dist, "priced": fold.priced, "cost_usd_total": fold.cost_total,
            "quota_pct": quota, "outcome": outcome, "work": work,
        });
        if priced {
            group["subscription_cost_usd"] = subscription_group(subscription);
            group["subscription_basis"] = json!({
                "window": window, "period_seconds": period_seconds,
                "cycles": subscription.iter().map(|(_, _, cycles)| *cycles).min()});
        } else {
            group["subscription_cost_usd"] = Value::Null;
            group["subscription_basis"] = Value::Null;
        }
        group["plan_priced"] = json!(if exact { self.plan_priced } else { 0 });
        group
    }
}

/// Seconds of a window label: `5h`, `7d` or `<n>s`.
fn window_seconds(window: &str) -> Option<i64> {
    match window {
        "5h" => Some(18_000),
        "7d" => Some(604_800),
        other => other.strip_suffix('s')?.parse().ok(),
    }
}

/// Summarize one group's subscription costs, sorted by cost.
fn subscription_group(sorted: &[(f64, String, i64)]) -> Value {
    let values: Vec<f64> = sorted.iter().map(|(cost, _, _)| *cost).collect();
    let count = values.len();
    json!({
        "count": count,
        "mean": (count > 0).then(|| values.iter().sum::<f64>() / count as f64),
        "p10": task::exact(&values, 0.1), "p50": task::exact(&values, 0.5),
        "p90": task::exact(&values, 0.9),
    })
}

/// Summarize one label's estimates: exact distribution, basis and validation figures.
fn quota_group(mut estimates: Vec<(f64, String, Calibration)>) -> Value {
    estimates.sort_by(|left, right| left.0.total_cmp(&right.0));
    let values: Vec<f64> = estimates.iter().map(|estimate| estimate.0).collect();
    let mut keys: BTreeMap<&String, &Calibration> = BTreeMap::new();
    for (_, key, calibration) in &estimates {
        keys.insert(key, calibration);
    }
    let drivers: BTreeSet<&str> = keys
        .values()
        .filter_map(|calibration| calibration.driver.map(quota::Driver::as_str))
        .collect();
    let basis = match drivers.len() {
        1 => drivers.first().copied().unwrap_or("mixed"),
        _ => "mixed",
    };
    let mut errors: Vec<f64> = estimates
        .iter()
        .filter_map(|(_, _, calibration)| calibration.median_rel_error)
        .collect();
    errors.sort_by(f64::total_cmp);
    json!({
        "tasks": values.len(),
        "mean": values.iter().sum::<f64>() / values.len().max(1) as f64,
        "p10": task::exact(&values, 0.1), "p50": task::exact(&values, 0.5),
        "p90": task::exact(&values, 0.9), "basis": basis,
        "cycles_min": keys.values().map(|calibration| calibration.cycles).min(),
        "validation_n": keys.values().map(|calibration| calibration.validation_n).sum::<i64>(),
        "median_rel_error": task::exact(&errors, 0.5),
        "upper_bound": keys.values().any(|calibration| calibration.upper_bound),
    })
}

/// One stored record.
struct Row {
    record: Record,
}

/// Load stored records finished at or after `from`, ordered by agent and sequence, refusing
/// more than [`MAX_ROWS`].
fn load(conn: &Connection, from: i64) -> Result<Vec<Row>, Error> {
    let mut statement = conn.prepare(
        "SELECT record FROM tasks WHERE finished_ns >= ?
         ORDER BY agent_id, sequence LIMIT ?",
    )?;
    let mut rows = statement.query(params![from, (MAX_ROWS + 1) as i64])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        if out.len() == MAX_ROWS {
            return Err(Error("query_too_large"));
        }
        out.push(Row {
            record: taskstore::parse(&row.get::<_, String>(0)?)?,
        });
    }
    Ok(out)
}

/// The `task_stats` read op.
pub(super) fn stats(
    conn: &Connection,
    window: &str,
    group_by: &str,
    model: Option<String>,
    tier: Option<String>,
    now: i64,
    prices: Option<&Table>,
) -> Result<Value, Error> {
    let window_value: Window = serde_json::from_value(Value::String(window.to_owned()))
        .map_err(|_| Error("invalid_window"))?;
    let group_by = TaskGroup::parse(group_by)?;
    let filter = Filter::new(model, tier)?;
    let span = window_value.nanos();
    let exact = span <= RETENTION_NS;
    let start = if exact {
        now - span
    } else {
        ceil(now - span, DAY_NS)
    };
    let quota_start = now - span.min(RETENTION_NS);
    let calibrations = quota::calibrations(conn)?;
    let plans = quota::plans(conn)?;
    let rows = load(conn, start)?;
    let mut groups: BTreeMap<Key, Acc> = BTreeMap::new();
    let inside = |time: i64| (start..=now).contains(&time);
    for row in &rows {
        let record = &row.record;
        let dims = Dims::of(record);
        if !inside(record.finished_ns()) || !filter.admits(&dims) {
            continue;
        }
        let cost = prices.and_then(|table| table.cost(record));
        let acc = group(&mut groups, group_by.key(&dims))?;
        acc.add(record, cost);
        if record.finished_ns() >= quota_start {
            if record
                .quota_keys
                .iter()
                .any(|key| plans.contains_key(quota::account(key)))
            {
                acc.plan_priced += 1;
            }
            if let Some(cost) = quota::subscription_cost(record, cost, &calibrations, &plans) {
                let (usd, label, cycles) = cost;
                acc.subscription.push((usd, label.to_owned(), cycles));
            }
            for (label, keys) in &calibrations {
                if let Some((value, key, calibration)) = quota::estimate_task(record, cost, keys) {
                    acc.quota.entry(label.clone()).or_default().push((
                        value,
                        key.clone(),
                        calibration.clone(),
                    ));
                }
            }
        }
    }
    // Units are counted where their start record is; `rows` is ordered by agent and sequence.
    let mut at = 0;
    while at < rows.len() {
        let agent = &rows[at].record.agent_id;
        let end = at + rows[at..].partition_point(|row| row.record.agent_id == *agent);
        let records: Vec<&Record> = rows[at..end].iter().map(|row| &row.record).collect();
        let (units, _) = task::units(&records);
        for unit in units {
            let first = records[unit.start];
            let dims = Dims::of(first);
            if inside(first.finished_ns()) && filter.admits(&dims) {
                let outcome = task::outcome(&records, unit, now);
                group(&mut groups, group_by.key(&dims))?
                    .fold
                    .add_unit(outcome, unit.rounds);
            }
        }
        at = end;
    }
    if !exact {
        let mut statement = conn.prepare(
            "SELECT harness, provider, model, tier, effort, agg FROM task_day
             WHERE day_ns >= ?1 AND (?2 IS NULL OR model = ?2) LIMIT ?3",
        )?;
        let mut days = statement.query(params![start, filter.model, (MAX_ROWS + 1) as i64])?;
        let mut count = 0;
        while let Some(day) = days.next()? {
            count += 1;
            if count > MAX_ROWS {
                return Err(Error("query_too_large"));
            }
            let text: [String; 5] = [
                day.get(0)?,
                day.get(1)?,
                day.get(2)?,
                day.get(3)?,
                day.get(4)?,
            ];
            let dims = Dims {
                harness: &text[0],
                provider: optional(&text[1]),
                model: &text[2],
                tier: optional(&text[3]),
                effort: optional(&text[4]),
            };
            if filter.admits(&dims) {
                let fold = Fold::decode(&day.get::<_, String>(5)?)?;
                group(&mut groups, group_by.key(&dims))?.fold.merge(&fold);
            }
        }
    }
    let versions: BTreeSet<u64> = groups
        .values()
        .flat_map(|acc| acc.fold.versions.iter().copied())
        .collect();
    let dimension = group_by.dimension();
    let groups: Vec<Value> = groups
        .into_iter()
        .map(|((model, extra), acc)| {
            let mut key = json!({"model": model});
            if let Some(name) = dimension {
                key[name] = json!(extra);
            }
            let mut group = acc.finish(exact);
            group["key"] = key;
            group
        })
        .collect();
    Ok(json!({
        "window": window, "group_by": group_by_name(group_by),
        "window_start_unix_ns": start.to_string(),
        "percentile_method": if exact { "exact" } else { histogram::METHOD },
        "outcome_rules": task::OUTCOME_RULES, "metrics_versions": versions, "groups": groups,
    }))
}

/// The accumulator of one group, refusing more than [`MAX_GROUPS`] groups.
fn group(groups: &mut BTreeMap<Key, Acc>, key: Key) -> Result<&mut Acc, Error> {
    if !groups.contains_key(&key) && groups.len() >= MAX_GROUPS {
        return Err(Error("query_too_large"));
    }
    Ok(groups.entry(key).or_default())
}

/// `None` for the empty string that stands for null in aggregate keys.
fn optional(value: &str) -> Option<&str> {
    (!value.is_empty()).then_some(value)
}

/// Wire name of a grouping.
fn group_by_name(group_by: TaskGroup) -> &'static str {
    match group_by {
        TaskGroup::Model => "model",
        TaskGroup::ModelTier => "model+tier",
        TaskGroup::ModelEffort => "model+effort",
        TaskGroup::ProviderModel => "provider+model",
        TaskGroup::HarnessModel => "harness+model",
    }
}

/// Arguments of one `task_list` page.
pub(super) struct ListQuery {
    pub limit: Option<i64>,
    pub cursor: Option<String>,
    pub model: Option<String>,
    pub agent_id: Option<String>,
    pub tier: Option<String>,
}

/// The `task_list` read op: stored records newest first by `(finished, sequence, agent_id)`.
pub(super) fn list(
    conn: &Connection,
    query: ListQuery,
    now: i64,
    prices: Option<&Table>,
) -> Result<Value, Error> {
    let limit = query.limit.unwrap_or(DEFAULT_PAGE);
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(Error("invalid_limit"));
    }
    let filter = Filter::new(query.model, query.tier)?;
    if query
        .agent_id
        .as_deref()
        .is_some_and(|agent| !super::normalize::label(agent))
    {
        return Err(Error("invalid_agent_id"));
    }
    let after = match query.cursor.as_deref() {
        None => None,
        Some(cursor) => {
            let invalid = || Error("invalid_cursor");
            let mut parts = cursor.splitn(3, ':');
            let finished: i64 = parts
                .next()
                .and_then(|part| part.parse().ok())
                .ok_or_else(invalid)?;
            let sequence: i64 = parts
                .next()
                .and_then(|part| part.parse().ok())
                .ok_or_else(invalid)?;
            let agent = parts
                .next()
                .filter(|agent| super::normalize::label(agent))
                .ok_or_else(invalid)?;
            Some((finished, sequence, agent.to_owned()))
        }
    };
    let (tier_mode, tier) = match &filter.tier {
        None => (0, None),
        Some(None) => (1, None),
        Some(Some(letter)) => (2, Some(letter.clone())),
    };
    let mut statement = conn.prepare(
        "SELECT finished_ns, sequence, agent_id, received_ns, record FROM tasks
         WHERE finished_ns >= ?1 AND (?2 IS NULL OR model = ?2) AND (?3 IS NULL OR agent_id = ?3)
           AND (?4 = 0 OR (?4 = 1 AND tier IS NULL) OR (?4 = 2 AND tier = ?5))
           AND (?6 IS NULL OR (finished_ns, sequence, agent_id) < (?6, ?7, ?8))
         ORDER BY finished_ns DESC, sequence DESC, agent_id DESC LIMIT ?9",
    )?;
    let mut rows = statement.query(params![
        now - RETENTION_NS,
        filter.model,
        query.agent_id,
        tier_mode,
        tier,
        after.as_ref().map(|after| after.0),
        after.as_ref().map(|after| after.1),
        after.as_ref().map(|after| after.2.clone()),
        limit + 1,
    ])?;
    let mut page: Vec<(i64, i64, String, i64, String)> = Vec::new();
    let mut more = false;
    while let Some(row) = rows.next()? {
        if page.len() == limit as usize {
            more = true;
            break;
        }
        page.push((
            row.get(0)?,
            row.get(1)?,
            row.get(2)?,
            row.get(3)?,
            row.get(4)?,
        ));
    }
    let mut agents: HashMap<String, Vec<Record>> = HashMap::new();
    let mut tasks = Vec::with_capacity(page.len());
    for (_, sequence, agent_id, received, text) in &page {
        let mut item: Value = serde_json::from_str(text).map_err(|_| Error("database_failure"))?;
        let record = taskstore::parse(text)?;
        if !agents.contains_key(agent_id) {
            agents.insert(agent_id.clone(), taskstore::agent_records(conn, agent_id)?);
        }
        let stored = agents.get(agent_id).map(Vec::as_slice).unwrap_or_default();
        let refs: Vec<&Record> = stored.iter().collect();
        let (units, member) = task::units(&refs);
        let unit = refs
            .iter()
            .position(|other| other.sequence as i64 == *sequence)
            .and_then(|at| member[at])
            .map(|unit| {
                let unit = units[unit];
                let outcome: Outcome = task::outcome(&refs, unit, now);
                json!({"start_sequence": refs[unit.start].sequence, "outcome": outcome.as_str(),
                    "score": outcome.score()})
            });
        item["received_unix_ns"] = json!(received.to_string());
        item["cost_usd"] = json!(prices.and_then(|table| table.cost(&record)));
        item["unit"] = unit.unwrap_or(Value::Null);
        tasks.push(item);
    }
    let next = more
        .then(|| page.last())
        .flatten()
        .map(|(finished, sequence, agent, ..)| format!("{finished}:{sequence}:{agent}"));
    Ok(json!({"tasks": tasks, "next_cursor": next}))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, reason = "Fixture assertions")]
mod tests {
    use super::*;

    /// The subscription distribution and basis are exact; one window names itself, several are
    /// `mixed`, and nothing is reported without a cost.
    #[test]
    fn subscription_distribution_and_basis() {
        let costs = || {
            vec![
                (1.0, "7d".to_owned(), 6),
                (3.0, "7d".to_owned(), 4),
                (10.0, "7d".to_owned(), 5),
            ]
        };
        let group = subscription_group(&costs());
        // task::exact interpolates between the three values: p10 = 1.4, p90 = 8.6.
        assert_eq!(group["count"], 3);
        assert!((group["mean"].as_f64().unwrap() - 14.0 / 3.0).abs() < 1e-12);
        assert!((group["p10"].as_f64().unwrap() - 1.4).abs() < 1e-9);
        assert_eq!(group["p50"], 3.0);
        assert!((group["p90"].as_f64().unwrap() - 8.6).abs() < 1e-9);
        assert_eq!(
            subscription_group(&[]),
            json!({"count": 0, "mean": null, "p10": null, "p50": null, "p90": null})
        );
        assert_eq!(window_seconds("7d"), Some(604_800));
        assert_eq!(window_seconds("2592000s"), Some(2_592_000));
        assert_eq!(window_seconds("mixed"), None);
        let acc = |plan_priced, exact| {
            let mut acc = Acc {
                plan_priced,
                ..Acc::default()
            };
            acc.subscription = costs();
            acc.finish(exact)
        };
        let group = acc(3, true);
        assert_eq!(group["subscription_cost_usd"]["p50"], 3.0);
        assert_eq!(
            group["subscription_basis"],
            json!({"window": "7d", "period_seconds": 604800, "cycles": 4})
        );
        assert_eq!(group["plan_priced"], 3);
        let mixed = {
            let mut acc = Acc {
                plan_priced: 3,
                ..Acc::default()
            };
            acc.subscription = costs();
            acc.subscription[0].1 = "2592000s".into();
            acc.finish(true)
        };
        assert_eq!(mixed["subscription_basis"]["window"], "mixed");
        assert_eq!(mixed["subscription_basis"]["period_seconds"], Value::Null);
        // No estimate, or a window beyond the stored records: null with no priced tasks.
        let empty = Acc::default().finish(true);
        assert_eq!(empty["subscription_cost_usd"], Value::Null);
        assert_eq!(empty["subscription_basis"], Value::Null);
        let folded = acc(3, false);
        assert_eq!(folded["subscription_cost_usd"], Value::Null);
        assert_eq!(folded["plan_priced"], 0);
    }
}
