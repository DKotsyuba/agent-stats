//! Versioned read operations over rollups and recent raw samples, with bounded aggregates.
use super::{
    Counters, Error, HOUR_NS, RATING_RETENTION_NS, RETENTION_NS, histogram, prices, quota,
    rollup::{self, Agg, DAY_NS, Pending, Table},
    task, taskread,
};
use clap::ValueEnum;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Ratings and raw samples read per request; raw samples only fill partial hours.
const MAX_ROWS: usize = 100_000;
/// Rollup rows read per request, a guard far above a 30-day window of active keys.
const MAX_ROLLUP_ROWS: usize = 500_000;
const MAX_GROUPS: usize = 1024;

/// Supported rolling windows use fixed UTC durations.
#[derive(Clone, Copy, Deserialize, Serialize, ValueEnum)]
pub(crate) enum Window {
    #[serde(rename = "24h")]
    #[value(name = "24h")]
    Day,
    #[serde(rename = "7d")]
    #[value(name = "7d")]
    Week,
    #[serde(rename = "30d")]
    #[value(name = "30d")]
    Month,
    /// Older than 30 days is served from daily rollups starting at the first whole UTC day.
    #[serde(rename = "90d")]
    #[value(name = "90d")]
    Quarter,
    #[serde(rename = "365d")]
    #[value(name = "365d")]
    Year,
}

impl Window {
    /// Convert the rolling window to nanoseconds.
    pub(super) fn nanos(self) -> i64 {
        match self {
            Self::Day => DAY_NS,
            Self::Week => 7 * DAY_NS,
            Self::Month => RETENTION_NS,
            Self::Quarter => 90 * DAY_NS,
            Self::Year => 365 * DAY_NS,
        }
    }
}

/// Which store serves each part of a window.
#[derive(Debug, PartialEq, Eq)]
struct Sources {
    /// Effective inclusive start: `now − window`, or the next UTC day for windows longer than
    /// raw retention, whose leading partial day has no stored detail.
    start: i64,
    /// Daily rollups serve `[start, hours.0)` when the window is longer than raw retention.
    days: (i64, i64),
    /// Hourly rollups serve whole hours.
    hours: (i64, i64),
    /// Raw samples serve the partial hours at both ends (inclusive ranges).
    raw: Vec<(i64, i64)>,
}

impl Sources {
    /// Split a window ending at `now` into daily, hourly and raw parts that never overlap.
    fn new(window: Window, now: i64) -> Self {
        let nominal = now - window.nanos();
        let hours_end = rollup::floor(now, HOUR_NS);
        if window.nanos() > RETENTION_NS {
            let start = rollup::ceil(nominal, DAY_NS);
            let days_end = rollup::ceil(now - RETENTION_NS, DAY_NS);
            return Self {
                start,
                days: (start, days_end),
                hours: (days_end, hours_end),
                raw: vec![(hours_end, now)],
            };
        }
        let hours_start = rollup::ceil(nominal, HOUR_NS);
        if hours_start >= hours_end {
            return Self {
                start: nominal,
                days: (nominal, nominal),
                hours: (hours_start, hours_start),
                raw: vec![(nominal, now)],
            };
        }
        let mut raw = vec![(hours_end, now)];
        if nominal < hours_start {
            raw.insert(0, (nominal, hours_start - 1));
        }
        Self {
            start: nominal,
            days: (nominal, nominal),
            hours: (hours_start, hours_end),
            raw,
        }
    }
}

/// Dimensions included in an aggregate group.
#[derive(Clone, Copy, Deserialize, Serialize, ValueEnum)]
pub(crate) enum Group {
    #[serde(rename = "model")]
    Model,
    #[serde(rename = "provider+model")]
    #[value(name = "provider+model")]
    ProviderModel,
    #[serde(rename = "harness+model")]
    #[value(name = "harness+model")]
    HarnessModel,
    #[serde(rename = "model+effort")]
    #[value(name = "model+effort")]
    ModelEffort,
}

/// Orchestrator task tier, from hardest (`S`) to easiest (`F`).
#[derive(Clone, Copy, Debug, Deserialize, Serialize, ValueEnum)]
#[value(rename_all = "verbatim")]
pub(crate) enum Tier {
    S,
    A,
    B,
    C,
    D,
    E,
    F,
}

impl Tier {
    /// Stored and displayed single-letter label.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::S => "S",
            Self::A => "A",
            Self::B => "B",
            Self::C => "C",
            Self::D => "D",
            Self::E => "E",
            Self::F => "F",
        }
    }
}

/// The orchestrator's acceptance decision for one delegated result.
#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub(crate) enum Verdict {
    Accepted,
    AcceptedAfterFixes,
    Rejected,
}

impl Verdict {
    /// Stored and displayed snake_case label.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::AcceptedAfterFixes => "accepted_after_fixes",
            Self::Rejected => "rejected",
        }
    }
}

/// Why a result needed fixes or was rejected.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
#[value(rename_all = "snake_case")]
pub(crate) enum Reason {
    WrongSolution,
    Incomplete,
    MissingAccess,
    BrokeOther,
    Environment,
    Other,
}

impl Reason {
    /// Stored and displayed snake_case label.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::WrongSolution => "wrong_solution",
            Self::Incomplete => "incomplete",
            Self::MissingAccess => "missing_access",
            Self::BrokeOther => "broke_other",
            Self::Environment => "environment",
            Self::Other => "other",
        }
    }
}

/// Counts of verification checks the orchestrator ran on the result.
#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checks {
    #[serde(default)]
    pub passed: u32,
    #[serde(default)]
    pub failed: u32,
    #[serde(default)]
    pub not_run: u32,
}

/// One orchestrator rating, keyed by the delegated Run id; a later rating replaces the earlier one.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rating {
    pub agent_id: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<Tier>,
    pub verdict: Verdict,
    /// Fix rounds before acceptance (or before rejection); defaults by verdict.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rounds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<Reason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checks: Option<Checks>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Maximum fix rounds a rating may record.
const MAX_ROUNDS: u32 = 1000;
/// Maximum note length in characters.
pub(crate) const MAX_NOTE_CHARS: usize = 200;

impl Rating {
    /// Reject malformed or inconsistent ratings with a field-specific stable code.
    pub(crate) fn validate(&self) -> Result<(), Error> {
        let label = |value: &str| super::normalize::label(value);
        if !label(&self.agent_id) {
            return Err(Error("invalid_agent_id"));
        }
        if !label(&self.model) {
            return Err(Error("invalid_model"));
        }
        if self.provider.as_deref().is_some_and(|value| !label(value)) {
            return Err(Error("invalid_provider"));
        }
        if self.effort.as_deref().is_some_and(|value| !label(value)) {
            return Err(Error("invalid_effort"));
        }
        if self.rounds.is_some_and(|rounds| rounds > MAX_ROUNDS) {
            return Err(Error("invalid_rounds"));
        }
        match self.verdict {
            Verdict::Accepted if self.rounds.unwrap_or(0) != 0 => {
                return Err(Error("invalid_rounds"));
            }
            Verdict::AcceptedAfterFixes if self.rounds == Some(0) => {
                return Err(Error("invalid_rounds"));
            }
            _ => {}
        }
        if self.verdict == Verdict::Accepted && self.reason.is_some() {
            return Err(Error("invalid_reason"));
        }
        if self.note.as_deref().is_some_and(|note| {
            note.chars().count() > MAX_NOTE_CHARS || note.chars().any(char::is_control)
        }) {
            return Err(Error("invalid_note"));
        }
        Ok(())
    }

    /// Fix rounds with the verdict's default: one for accepted-after-fixes, otherwise zero.
    pub(crate) fn effective_rounds(&self) -> u32 {
        self.rounds
            .unwrap_or(u32::from(self.verdict == Verdict::AcceptedAfterFixes))
    }
}

/// UTC-aligned series bucket widths.
#[derive(Clone, Copy, Deserialize, Serialize, ValueEnum)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Bucket {
    Hour,
    Day,
}

/// One request per connection, versioned independently of the binary.
#[derive(Deserialize, Serialize)]
pub(super) struct Request {
    pub version: u32,
    #[serde(flatten)]
    pub operation: Operation,
}

/// Socket methods share their typed argument definitions with the CLI.
#[derive(Deserialize, Serialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Operation {
    ModelStats {
        window: Window,
        group_by: Group,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
    },
    ModelSeries {
        model: String,
        bucket: Bucket,
        window: Window,
    },
    Status,
    /// Write: record or replace the rating of one delegated result.
    RateResult(Rating),
    /// Read: newest-first page of recorded ratings.
    Ratings {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    /// Write: store one Run task record (docs/task-records.md §11).
    RecordTask {
        record: Value,
    },
    /// Read: task statistics per group (§12.1). Arguments are validated by the op.
    TaskStats {
        window: String,
        group_by: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tier: Option<String>,
    },
    /// Read: newest-first page of stored task records (§12.2).
    TaskList {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        model: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        agent_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        tier: Option<String>,
    },
    /// Read: quota calibration per key and period (§12.3).
    QuotaCalibration,
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
#[allow(clippy::items_after_test_module, reason = "existing file layout")]
mod tests {
    use super::*;
    use crate::stats::{
        Checks, Counters, Rating, Tier,
        codex::Pairing,
        histogram::tests::{Rng, exact, relative},
        normalize::{Batch, Sample},
        store,
    };

    /// Build a rating with only the fields a case varies.
    fn rating(id: &str, model: &str, verdict: Verdict, rounds: Option<u32>) -> Rating {
        Rating {
            agent_id: id.into(),
            model: model.into(),
            provider: Some("anthropic".into()),
            effort: Some("high".into()),
            tier: Some(Tier::C),
            verdict,
            rounds,
            reason: None,
            checks: None,
            note: None,
        }
    }

    /// Exact acceptance numbers per model and per model+effort, with the window and no-sample groups.
    #[test]
    fn rating_aggregation() {
        // SQLite NOFOLLOW rejects symlinked path components, as in some CI temp roots.
        let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().expect("temp root"))
            .expect("temp directory");
        let mut conn = store::open(&dir.path().join("db")).expect("database");
        let now = 100 * 24 * HOUR_NS;
        let mut write = |mut rating: Rating, reason: Option<Reason>, age_hours: i64| {
            rating.reason = reason;
            store::rate(&mut conn, &rating, now - age_hours * HOUR_NS).expect("rate");
        };
        let m = "claude-sonnet-5-5";
        write(rating("a1", m, Verdict::Accepted, None), None, 1);
        write(rating("a2", m, Verdict::Accepted, Some(0)), None, 2);
        write(
            rating("a3", m, Verdict::AcceptedAfterFixes, Some(2)),
            Some(Reason::Incomplete),
            3,
        );
        write(
            rating("a4", m, Verdict::Rejected, Some(3)),
            Some(Reason::WrongSolution),
            4,
        );
        write(
            rating("a5", m, Verdict::Rejected, Some(1)),
            Some(Reason::WrongSolution),
            5,
        );
        let mut other_effort = rating("a6", m, Verdict::Rejected, None);
        other_effort.effort = None;
        write(other_effort, Some(Reason::Incomplete), 6);
        // Older than the 7d window but inside 30d and inside rating retention.
        write(rating("old", m, Verdict::Rejected, Some(9)), None, 8 * 24);
        // Rated work with no observed calls still appears, without speed data.
        write(rating("g1", "gpt-6", Verdict::Accepted, None), None, 1);
        let mut batch = Batch {
            samples: vec![sample(1, now - HOUR_NS, m, Some("high"))],
            ..Batch::default()
        };
        store::insert(&mut conn, &mut Pairing::default(), &mut batch).expect("sample");

        let run = |group_by, model: Option<&str>| {
            read(
                &conn,
                Operation::ModelStats {
                    window: Window::Week,
                    group_by,
                    model: model.map(str::to_owned),
                },
                now,
                &Counters::default(),
                None,
            )
            .expect("model_stats")
        };
        let data = run(Group::Model, None);
        let groups = data["groups"].as_array().expect("groups");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0]["key"], json!({"model": m}));
        assert_eq!(groups[0]["metrics"]["count"], 1);
        let ratings = &groups[0]["ratings"];
        assert_eq!(ratings["rated"], 6);
        assert_eq!(ratings["accepted"], 3);
        assert_eq!(ratings["accepted_first_time"], 2);
        assert_eq!(ratings["rejected"], 3);
        assert_eq!(ratings["accepted_rate"], 0.5);
        assert_eq!(ratings["accepted_first_time_rate"], 2.0 / 6.0);
        assert_eq!(ratings["mean_rounds"], 1.0);
        assert_eq!(
            ratings["top_reasons"],
            json!([{"reason": "incomplete", "count": 2}, {"reason": "wrong_solution", "count": 2}])
        );
        assert_eq!(groups[1]["key"], json!({"model": "gpt-6"}));
        assert_eq!(groups[1]["metrics"]["count"], 0);
        assert_eq!(groups[1]["ratings"]["accepted_first_time"], 1);

        let by_effort = run(Group::ModelEffort, Some(m));
        let groups = by_effort["groups"].as_array().expect("groups");
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0]["key"], json!({"model": m, "effort": null}));
        assert_eq!(groups[0]["ratings"]["rated"], 1);
        assert!(groups[0]["metrics"]["count"] == 0);
        assert_eq!(groups[1]["key"], json!({"model": m, "effort": "high"}));
        assert_eq!(groups[1]["ratings"]["rated"], 5);
        assert_eq!(groups[1]["ratings"]["mean_rounds"], 6.0 / 5.0);
        assert_eq!(groups[1]["metrics"]["count"], 1);

        // Ratings carry no harness, so those groups report none.
        let by_harness = run(Group::HarnessModel, Some(m));
        assert!(by_harness["groups"][0].get("ratings").is_none());
        // Groups without ratings omit the object entirely.
        let none = run(Group::Model, Some("claude-haiku-5-5"));
        assert!(none["groups"].as_array().expect("groups").is_empty());
    }

    /// Pages are newest first, bounded, resumable by cursor and carry checks and notes.
    #[test]
    fn ratings_pages() {
        // SQLite NOFOLLOW rejects symlinked path components, as in some CI temp roots.
        let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().expect("temp root"))
            .expect("temp directory");
        let mut conn = store::open(&dir.path().join("db")).expect("database");
        let now = 100 * 24 * HOUR_NS;
        for (id, age) in [("b", 3), ("a", 3), ("c", 2), ("d", 1)] {
            let mut rating = rating(id, "m", Verdict::Accepted, None);
            rating.checks = Some(Checks {
                passed: 4,
                failed: 0,
                not_run: 1,
            });
            rating.note = Some("fine".into());
            store::rate(&mut conn, &rating, now - age * HOUR_NS).expect("rate");
        }
        // Beyond rating retention: never listed.
        store::rate(
            &mut conn,
            &rating("gone", "m", Verdict::Accepted, None),
            now - 91 * 24 * HOUR_NS,
        )
        .expect("rate");
        let page = |limit, cursor: Option<&str>| {
            ratings_page(&conn, None, Some(limit), cursor, now).expect("page")
        };
        let first = page(3, None);
        let ids: Vec<_> = first["ratings"]
            .as_array()
            .expect("ratings")
            .iter()
            .map(|row| row["agent_id"].as_str().expect("id").to_owned())
            .collect();
        assert_eq!(ids, ["d", "c", "b"]);
        assert_eq!(first["ratings"][0]["checks"]["not_run"], 1);
        assert_eq!(first["ratings"][0]["note"], "fine");
        let cursor = first["next_cursor"].as_str().expect("cursor").to_owned();
        let second = page(3, Some(&cursor));
        assert_eq!(second["ratings"].as_array().expect("ratings").len(), 1);
        assert_eq!(second["ratings"][0]["agent_id"], "a");
        assert!(second["next_cursor"].is_null());
        assert!(matches!(
            ratings_page(&conn, None, Some(0), None, now),
            Err(Error("invalid_limit"))
        ));
        assert!(matches!(
            ratings_page(&conn, None, Some(101), None, now),
            Err(Error("invalid_limit"))
        ));
        assert!(matches!(
            ratings_page(&conn, None, None, Some("nope"), now),
            Err(Error("invalid_cursor"))
        ));
        let other = ratings_page(&conn, Some("other"), None, None, now).expect("filtered");
        assert!(other["ratings"].as_array().expect("ratings").is_empty());
    }

    /// Verdict, rounds, reason and note combinations are checked before any write.
    #[test]
    fn rating_validation() {
        let base = |verdict, rounds| rating("a", "m", verdict, rounds);
        assert!(base(Verdict::Accepted, None).validate().is_ok());
        assert!(base(Verdict::AcceptedAfterFixes, None).validate().is_ok());
        assert!(base(Verdict::Rejected, Some(1000)).validate().is_ok());
        let code = |rating: Rating| rating.validate().expect_err("invalid").code();
        assert_eq!(code(base(Verdict::Accepted, Some(1))), "invalid_rounds");
        assert_eq!(
            code(base(Verdict::AcceptedAfterFixes, Some(0))),
            "invalid_rounds"
        );
        assert_eq!(code(base(Verdict::Rejected, Some(1001))), "invalid_rounds");
        let mut bad = base(Verdict::Accepted, None);
        bad.reason = Some(Reason::Other);
        assert_eq!(code(bad), "invalid_reason");
        let mut bad = base(Verdict::Rejected, None);
        bad.note = Some("x".repeat(201));
        assert_eq!(code(bad), "invalid_note");
        let mut ok = base(Verdict::Rejected, None);
        ok.note = Some("é".repeat(200));
        assert!(ok.validate().is_ok());
        let mut bad = base(Verdict::Rejected, None);
        bad.note = Some("line\nbreak".into());
        assert_eq!(code(bad), "invalid_note");
        let mut bad = base(Verdict::Rejected, None);
        bad.model = "a b".into();
        assert_eq!(code(bad), "invalid_model");
        let mut bad = base(Verdict::Rejected, None);
        bad.agent_id = String::new();
        assert_eq!(code(bad), "invalid_agent_id");
    }

    /// A temporary database; SQLite NOFOLLOW rejects symlinked path components, as in some CI
    /// temp roots.
    fn database() -> (tempfile::TempDir, Connection) {
        let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().expect("temp root"))
            .expect("temp directory");
        let conn = store::open(&dir.path().join("db")).expect("database");
        (dir, conn)
    }

    /// One call with a controlled identity: 200 output tokens over 1 s with a 200 ms TTFT.
    fn sample(id: u64, time_ns: i64, model: &str, effort: Option<&str>) -> Sample {
        let mut digest = [0; 32];
        digest[..8].copy_from_slice(&id.to_le_bytes());
        Sample {
            harness: "claude-code",
            time_ns,
            digest,
            provider: "anthropic".into(),
            model: model.into(),
            effort: effort.map(str::to_owned),
            tokens: [Some(10), Some(200), None, None, None, None],
            reasoning_tokens: None,
            duration_ms: Some(1000.0),
            ttft_ms: Some(200.0),
        }
    }

    /// Store samples through the writer's insert path.
    fn insert(conn: &mut Connection, samples: Vec<Sample>) -> store::Stored {
        let mut batch = Batch {
            samples,
            ..Batch::default()
        };
        store::insert(conn, &mut Pairing::default(), &mut batch).expect("insert")
    }

    /// A random call within `span` before `now`, over several keys; metrics are sometimes
    /// missing. Speeds and TTFTs are dyadic so float sums do not depend on merge order.
    fn random_sample(rng: &mut Rng, id: u64, now: i64, span: i64) -> Sample {
        let models = ["m-a", "m-b", "m-c"];
        let efforts = [None, Some("high"), Some("low")];
        let time = now - rng.below(span as u64) as i64;
        let mut sample = sample(
            id,
            time,
            models[rng.below(3) as usize],
            efforts[rng.below(3) as usize],
        );
        if rng.below(2) == 0 {
            sample.harness = "codex";
            sample.provider = "openai".into();
        }
        let ttft = (rng.below(4000) + 1) as f64;
        let generation = [40.0, 500.0, 1000.0, 2000.0, 4000.0, 8000.0][rng.below(6) as usize];
        sample.ttft_ms = (rng.below(10) != 0).then_some(ttft);
        sample.duration_ms = (rng.below(10) != 0).then_some(ttft + generation);
        let output = 100 * rng.below(60) as i64;
        sample.tokens[1] = (rng.below(10) != 0).then_some(output);
        sample
    }

    /// Distributions of the previous exact read path: every eligible raw value.
    fn reference(samples: &[&Sample]) -> (Vec<f64>, Vec<f64>) {
        let (mut speed, mut ttft) = (Vec::new(), Vec::new());
        for sample in samples {
            let Some(first) = sample.ttft_ms else {
                continue;
            };
            ttft.push(first);
            if let (Some(output), Some(duration)) = (sample.tokens[1], sample.duration_ms)
                && output >= 100
                && duration - first >= 50.0
                && duration - first >= duration * 0.2
            {
                speed.push(output as f64 * 1000.0 / (duration - first));
            }
        }
        (speed, ttft)
    }

    /// Exact count, min, max and mean; every percentile within 1% of the exact method.
    fn assert_close(actual: &Value, values: &[f64]) {
        assert_eq!(actual["count"], values.len(), "{actual}");
        if values.is_empty() {
            assert!(actual["median"].is_null() && actual["p95"].is_null());
            return;
        }
        let min = values.iter().copied().fold(f64::INFINITY, f64::min);
        let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        assert_eq!(actual["min"], min);
        assert_eq!(actual["max"], max);
        let mean = values.iter().sum::<f64>() / values.len() as f64;
        assert!(relative(actual["mean"].as_f64().expect("mean"), mean) < 1e-12);
        for (field, p) in [("p10", 0.1), ("median", 0.5), ("p90", 0.9), ("p95", 0.95)] {
            let error = relative(actual[field].as_f64().expect("quantile"), exact(values, p));
            assert!(
                error <= histogram::ALPHA + 1e-9,
                "{field}: {error} {actual}"
            );
        }
    }

    /// Run one read at `now`.
    fn run(conn: &Connection, operation: Operation, now: i64) -> Result<Value, Error> {
        read(conn, operation, now, &Counters::default(), None)
    }

    /// Model stats for one window and grouping.
    fn stats(conn: &Connection, window: Window, group_by: Group, now: i64) -> Value {
        run(
            conn,
            Operation::ModelStats {
                window,
                group_by,
                model: None,
            },
            now,
        )
        .expect("model_stats")
    }

    /// The new read path matches the previous exact one on 24h for every grouping and series:
    /// counts, min, max and mean exactly, percentiles within 1%; late, out-of-order and
    /// replayed batches change nothing.
    #[test]
    fn rollup_reads_match_exact_reads() {
        let (_dir, mut conn) = database();
        let now = 100 * DAY_NS + 37 * 60_000_000_000 + 123;
        let mut rng = Rng(42);
        let mut samples: Vec<Sample> = (0..3000)
            .map(|id| random_sample(&mut rng, id, now, 26 * HOUR_NS))
            .collect();
        // Both window edges are inclusive.
        samples.push(sample(10_000, now - DAY_NS, "m-a", None));
        samples.push(sample(10_001, now - DAY_NS - 1, "m-a", None));
        samples.push(sample(10_002, now, "m-a", None));
        // Insert in random batches, then replay one batch: rollups must not change.
        let mut order: Vec<usize> = (0..samples.len()).collect();
        for position in (1..order.len()).rev() {
            order.swap(position, rng.below(position as u64 + 1) as usize);
        }
        let mut stored = 0;
        for chunk in order.chunks(97) {
            let batch = chunk.iter().map(|index| clone(&samples[*index])).collect();
            stored += insert(&mut conn, batch).inserted;
        }
        assert_eq!(stored, samples.len());
        let replay = insert(
            &mut conn,
            order[..97]
                .iter()
                .map(|index| clone(&samples[*index]))
                .collect(),
        );
        assert_eq!(
            (replay.inserted, replay.duplicate, replay.rollup_upserts),
            (0, 97, 0)
        );

        let inside: Vec<&Sample> = samples
            .iter()
            .filter(|sample| (now - DAY_NS..=now).contains(&sample.time_ns))
            .collect();
        for group_by in [
            Group::Model,
            Group::ProviderModel,
            Group::HarnessModel,
            Group::ModelEffort,
        ] {
            let key = |sample: &Sample| match group_by {
                Group::Model => json!({"model": sample.model}),
                Group::ProviderModel => json!({"model": sample.model, "provider": sample.provider}),
                Group::HarnessModel => json!({"model": sample.model, "harness": sample.harness}),
                Group::ModelEffort => json!({"model": sample.model, "effort": sample.effort}),
            };
            let mut expected: BTreeMap<String, Vec<&Sample>> = BTreeMap::new();
            for sample in &inside {
                expected
                    .entry(key(sample).to_string())
                    .or_default()
                    .push(sample);
            }
            let data = stats(&conn, Window::Day, group_by, now);
            assert_eq!(data["percentile_method"], "log_buckets_1pct");
            assert_eq!(data["window_start_unix_ns"], (now - DAY_NS).to_string());
            let groups = data["groups"].as_array().expect("groups");
            assert_eq!(groups.len(), expected.len());
            for group in groups {
                let members = &expected[&group["key"].to_string()];
                let (speed, ttft) = reference(members);
                assert_eq!(group["metrics"]["count"], members.len());
                assert_close(&group["metrics"]["speed_tokens_per_second"], &speed);
                assert_close(&group["metrics"]["ttft_ms"], &ttft);
                assert_eq!(group["metrics"]["speed_estimated"], false);
            }
        }

        for (bucket, width) in [(Bucket::Hour, HOUR_NS), (Bucket::Day, DAY_NS)] {
            let series = run(
                &conn,
                Operation::ModelSeries {
                    model: "m-b".into(),
                    bucket,
                    window: Window::Day,
                },
                now,
            )
            .expect("model_series");
            let buckets = series["buckets"].as_array().expect("buckets");
            let first = rollup::floor(now - DAY_NS, width);
            assert_eq!(buckets[0]["start_unix_ns"], first.to_string());
            for entry in buckets {
                let start: i64 = entry["start_unix_ns"]
                    .as_str()
                    .and_then(|text| text.parse().ok())
                    .expect("start");
                let members: Vec<&Sample> = inside
                    .iter()
                    .copied()
                    .filter(|sample| sample.model == "m-b")
                    .filter(|sample| (start..start + width).contains(&sample.time_ns))
                    .collect();
                let (speed, ttft) = reference(&members);
                assert_eq!(entry["metrics"]["count"], members.len());
                assert_close(&entry["metrics"]["speed_tokens_per_second"], &speed);
                assert_close(&entry["metrics"]["ttft_ms"], &ttft);
            }
        }
        // 7d and 30d succeed for every grouping and cover every stored sample.
        for window in [Window::Week, Window::Month] {
            for group_by in [
                Group::Model,
                Group::ProviderModel,
                Group::HarnessModel,
                Group::ModelEffort,
            ] {
                let data = stats(&conn, window, group_by, now);
                let total: u64 = data["groups"]
                    .as_array()
                    .expect("groups")
                    .iter()
                    .map(|group| group["metrics"]["count"].as_u64().expect("count"))
                    .sum();
                assert_eq!(total, samples.len() as u64);
            }
        }
    }

    /// Copy a sample, which is deliberately not `Clone` in production code.
    fn clone(sample: &Sample) -> Sample {
        Sample {
            harness: sample.harness,
            time_ns: sample.time_ns,
            digest: sample.digest,
            provider: sample.provider.clone(),
            model: sample.model.clone(),
            effort: sample.effort.clone(),
            tokens: sample.tokens,
            reasoning_tokens: sample.reasoning_tokens,
            duration_ms: sample.duration_ms,
            ttft_ms: sample.ttft_ms,
        }
    }

    /// Read the calls of one rollup row, if present.
    fn calls(conn: &Connection, table: &str, start: i64) -> Option<i64> {
        conn.query_row(
            &format!("SELECT sum(calls) FROM {table} WHERE start_ns = ?"),
            [start],
            |row| row.get(0),
        )
        .expect("rollup row")
    }

    /// A three-day-old sample updates its hour and day exactly once; its replay adds nothing.
    #[test]
    fn late_sample_counts_once() {
        let (_dir, mut conn) = database();
        let now = 100 * DAY_NS + HOUR_NS / 2;
        assert_eq!(
            insert(&mut conn, vec![sample(1, now - 60_000_000_000, "m", None)]).inserted,
            1
        );
        let late = now - 3 * DAY_NS + 5;
        let first = insert(&mut conn, vec![sample(2, late, "m", None)]);
        assert_eq!((first.inserted, first.rollup_upserts), (1, 2));
        let replay = insert(&mut conn, vec![sample(2, late, "m", None)]);
        assert_eq!(
            (replay.inserted, replay.duplicate, replay.rollup_upserts),
            (0, 1, 0)
        );
        assert_eq!(
            calls(&conn, "rollup_hour", rollup::floor(late, HOUR_NS)),
            Some(1)
        );
        assert_eq!(
            calls(&conn, "rollup_day", rollup::floor(late, DAY_NS)),
            Some(1)
        );
        let data = stats(&conn, Window::Week, Group::Model, now);
        assert_eq!(data["groups"][0]["metrics"]["count"], 2);
        assert_eq!(data["groups"][0]["metrics"]["ttft_ms"]["p95"], 200.0);
        assert_eq!(
            stats(&conn, Window::Day, Group::Model, now)["groups"][0]["metrics"]["count"],
            1
        );
    }

    /// Every rollup row of both tables, in key order, as comparable text.
    fn dump(conn: &Connection) -> Vec<String> {
        let mut out = Vec::new();
        for table in ["rollup_hour", "rollup_day"] {
            let mut statement = conn
                .prepare(&format!(
                    "SELECT * FROM {table} ORDER BY start_ns, harness, provider, model, effort"
                ))
                .expect("dump");
            let mut rows = statement.query([]).expect("rows");
            while let Some(row) = rows.next().expect("row") {
                let columns: Vec<String> = (0..22)
                    .map(|at| format!("{:?}", row.get_ref(at).expect("column")))
                    .collect();
                out.push(format!("{table}:{}", columns.join(",")));
            }
        }
        out
    }

    /// Backfill from raw samples reproduces the insert-time rollups exactly and can be repeated.
    #[test]
    fn backfill_matches_insert_and_is_idempotent() {
        let (_live_dir, mut live) = database();
        let (_legacy_dir, mut legacy) = database();
        let now = 200 * DAY_NS + 3 * HOUR_NS;
        let mut rng = Rng(9);
        let samples: Vec<Sample> = (0..800)
            .map(|id| random_sample(&mut rng, id, now, 5 * DAY_NS))
            .collect();
        for chunk in samples.chunks(53) {
            insert(&mut live, chunk.iter().map(clone).collect());
            insert(&mut legacy, chunk.iter().map(clone).collect());
        }
        let expected = dump(&live);
        assert!(expected.len() > 50);
        // The previous version stored raw samples only.
        let wipe = |conn: &Connection| {
            conn.execute_batch(
                "DELETE FROM rollup_hour; DELETE FROM rollup_day; DELETE FROM meta;",
            )
            .expect("wipe rollups");
        };
        wipe(&legacy);
        let days = rollup::backfill(&mut legacy).expect("backfill");
        assert!((5..=6).contains(&days), "{days}");
        assert_eq!(dump(&legacy), expected);
        // The stored definition makes a later start a no-op; a forced repeat changes nothing.
        assert_eq!(rollup::backfill(&mut legacy).expect("repeat"), 0);
        legacy.execute("DELETE FROM meta", []).expect("forget");
        assert_eq!(rollup::backfill(&mut legacy).expect("forced"), days);
        assert_eq!(dump(&legacy), expected);
        // Provenance comes from the raw rows.
        wipe(&legacy);
        legacy
            .execute("UPDATE samples SET duration_source = 'estimated'", [])
            .expect("estimated");
        rollup::backfill(&mut legacy).expect("backfill estimated");
        let data = stats(&legacy, Window::Week, Group::Model, now);
        assert_eq!(data["groups"][0]["metrics"]["speed_estimated"], true);
        // An empty database records the definition without work.
        let (_empty_dir, mut empty) = database();
        assert_eq!(rollup::backfill(&mut empty).expect("empty"), 0);
    }

    /// Windows longer than raw retention use daily rollups from the first whole UTC day, keep
    /// counts exact after raw samples and hourly rollups expire, and refuse hourly series.
    #[test]
    fn daily_rollups_serve_long_windows() {
        let (_dir, mut conn) = database();
        let now = 500 * DAY_NS + 5 * HOUR_NS + 7;
        let ages = [
            40 * DAY_NS,
            10 * DAY_NS,
            60_000_000_000,
            88 * DAY_NS,
            89 * DAY_NS + 22 * HOUR_NS,
            RETENTION_NS,
        ];
        let batch = ages
            .iter()
            .enumerate()
            .map(|(id, age)| sample(id as u64, now - age, "m", None))
            .collect();
        insert(&mut conn, batch);
        while !store::expire(&mut conn, now, None)
            .expect("expire")
            .is_empty()
        {}
        let raw: i64 = conn
            .query_row("SELECT count(*) FROM samples", [], |row| row.get(0))
            .expect("raw");
        assert_eq!(raw, 3);
        let oldest_hour: i64 = conn
            .query_row("SELECT min(start_ns) FROM rollup_hour", [], |row| {
                row.get(0)
            })
            .expect("hours");
        assert_eq!(oldest_hour, rollup::floor(now - RETENTION_NS, HOUR_NS));
        let count = |window| {
            stats(&conn, window, Group::Model, now)["groups"][0]["metrics"]["count"].clone()
        };
        assert_eq!(count(Window::Month), 3);
        assert_eq!(count(Window::Quarter), 5);
        assert_eq!(count(Window::Year), 6);
        let quarter = stats(&conn, Window::Quarter, Group::Model, now);
        let start = rollup::ceil(now - 90 * DAY_NS, DAY_NS);
        assert_eq!(quarter["window_start_unix_ns"], start.to_string());
        let series = |bucket| {
            run(
                &conn,
                Operation::ModelSeries {
                    model: "m".into(),
                    bucket,
                    window: Window::Quarter,
                },
                now,
            )
        };
        let days = series(Bucket::Day).expect("daily series");
        let buckets = days["buckets"].as_array().expect("buckets");
        assert_eq!(buckets[0]["start_unix_ns"], start.to_string());
        let total: u64 = buckets
            .iter()
            .map(|bucket| bucket["metrics"]["count"].as_u64().expect("count"))
            .sum();
        assert_eq!(total, 5);
        assert!(matches!(series(Bucket::Hour), Err(Error("invalid_bucket"))));
        // Daily rows expire once their whole day is more than 400 days old.
        let later = now + 401 * DAY_NS;
        while !store::expire(&mut conn, later, None)
            .expect("expire")
            .is_empty()
        {}
        let left: i64 = conn
            .query_row("SELECT count(*) FROM rollup_day", [], |row| row.get(0))
            .expect("days");
        assert_eq!(left, 0);
    }

    /// Windows split into non-overlapping daily, hourly and raw parts.
    #[test]
    fn window_sources() {
        let now = 100 * DAY_NS + 90 * 60_000_000_000;
        let day = Sources::new(Window::Day, now);
        assert_eq!(day.start, now - DAY_NS);
        assert_eq!(day.days.0, day.days.1);
        assert_eq!(
            day.hours,
            (99 * DAY_NS + 2 * HOUR_NS, 100 * DAY_NS + HOUR_NS)
        );
        assert_eq!(
            day.raw,
            [
                (now - DAY_NS, 99 * DAY_NS + 2 * HOUR_NS - 1),
                (100 * DAY_NS + HOUR_NS, now)
            ]
        );
        let aligned = Sources::new(Window::Week, 100 * DAY_NS);
        assert_eq!(aligned.raw, [(100 * DAY_NS, 100 * DAY_NS)]);
        assert_eq!(aligned.hours, (93 * DAY_NS, 100 * DAY_NS));
        let year = Sources::new(Window::Year, now);
        assert_eq!(
            year.start,
            now - 365 * DAY_NS + DAY_NS - 90 * 60_000_000_000
        );
        assert_eq!(year.days, (year.start, 71 * DAY_NS));
        assert_eq!(year.hours, (71 * DAY_NS, 100 * DAY_NS + HOUR_NS));
    }
}

/// Rating accumulator for one group; verdict counts and fix rounds are exact.
#[derive(Default)]
struct Ratings {
    rated: u64,
    accepted: u64,
    first_time: u64,
    rounds: u64,
    reasons: BTreeMap<&'static str, u64>,
}

/// Number of most frequent reasons reported per group.
const TOP_REASONS: usize = 3;

impl Ratings {
    /// Count one stored rating; reasons are tallied for every result that was not accepted first time.
    fn push(&mut self, verdict: &str, rounds: i64, reason: Option<String>) {
        self.rated += 1;
        self.rounds += u64::try_from(rounds).unwrap_or(0);
        match verdict {
            "accepted" => {
                self.accepted += 1;
                self.first_time += 1;
            }
            "accepted_after_fixes" => self.accepted += 1,
            _ => {}
        }
        if verdict != "accepted"
            && let Some(reason) = reason.as_deref().and_then(reason_label)
        {
            *self.reasons.entry(reason).or_default() += 1;
        }
    }

    /// Count one folded `rating_day` row: verdict counts, rounds and reason counts.
    fn push_day(&mut self, verdicts: [i64; 3], rounds: i64, reasons: &str) -> Result<(), Error> {
        let count = |value: i64| u64::try_from(value).unwrap_or(0);
        self.rated += count(verdicts[0] + verdicts[1] + verdicts[2]);
        self.accepted += count(verdicts[0] + verdicts[1]);
        self.first_time += count(verdicts[0]);
        self.rounds += count(rounds);
        let reasons: BTreeMap<String, i64> =
            serde_json::from_str(reasons).map_err(|_| Error("database_failure"))?;
        for (reason, times) in reasons {
            if let Some(reason) = reason_label(&reason) {
                *self.reasons.entry(reason).or_default() += count(times);
            }
        }
        Ok(())
    }

    /// Produce wire ratings with exact counts, rates over rated results and the most frequent reasons.
    fn finish(self) -> Value {
        let rated = self.rated as f64;
        let mut reasons: Vec<_> = self.reasons.into_iter().collect();
        reasons.sort_by(|left, right| right.1.cmp(&left.1).then(left.0.cmp(right.0)));
        let top: Vec<_> = reasons
            .into_iter()
            .take(TOP_REASONS)
            .map(|(reason, count)| json!({"reason": reason, "count": count}))
            .collect();
        json!({
            "rated": self.rated,
            "accepted": self.accepted,
            "accepted_first_time": self.first_time,
            "rejected": self.rated - self.accepted,
            "accepted_rate": self.accepted as f64 / rated,
            "accepted_first_time_rate": self.first_time as f64 / rated,
            "mean_rounds": self.rounds as f64 / rated,
            "top_reasons": top,
        })
    }
}

/// Map a stored reason back to its static label.
fn reason_label(reason: &str) -> Option<&'static str> {
    [
        Reason::WrongSolution,
        Reason::Incomplete,
        Reason::MissingAccess,
        Reason::BrokeOther,
        Reason::Environment,
        Reason::Other,
    ]
    .into_iter()
    .map(Reason::as_str)
    .find(|label| *label == reason)
}

/// A group key owns only dimensions requested by the caller.
#[derive(Ord, PartialOrd, Eq, PartialEq, Serialize)]
struct Key {
    model: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    provider: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    harness: Option<String>,
}

/// Evaluate one validated request against a read-only snapshot.
pub(super) fn read(
    conn: &Connection,
    operation: Operation,
    now: i64,
    counters: &Counters,
    prices: Option<&prices::Table>,
) -> Result<Value, Error> {
    if matches!(operation, Operation::Status) {
        let last_sample_time_unix_ns: Option<i64> = conn.query_row(
            "SELECT max(time_ns) FROM samples WHERE time_ns BETWEEN ? AND ?",
            params![now - RETENTION_NS, now],
            |row| row.get(0),
        )?;
        return Ok(
            json!({"last_sample_time_unix_ns": last_sample_time_unix_ns.map(|time| time.to_string()),
            "counters": counters.snapshot(), "service_version": env!("CARGO_PKG_VERSION"),
            "task_record_versions": task::RECORD_VERSIONS, "prices_loaded": prices.is_some(),
            "prices_entries": prices.map_or(0, prices::Table::len)}),
        );
    }
    match operation {
        Operation::TaskStats {
            window,
            group_by,
            model,
            tier,
        } => return taskread::stats(conn, &window, &group_by, model, tier, now, prices),
        Operation::TaskList {
            limit,
            cursor,
            model,
            agent_id,
            tier,
        } => {
            let query = taskread::ListQuery {
                limit,
                cursor,
                model,
                agent_id,
                tier,
            };
            return taskread::list(conn, query, now, prices);
        }
        Operation::QuotaCalibration => return quota::report(conn),
        _ => {}
    }

    if let Operation::Ratings {
        model,
        limit,
        cursor,
    } = &operation
    {
        return ratings_page(conn, model.as_deref(), *limit, cursor.as_deref(), now);
    }

    let (window, model, bucket) = match &operation {
        Operation::ModelStats { window, model, .. } => (*window, model.as_deref(), None),
        Operation::ModelSeries {
            model,
            bucket,
            window,
        } => {
            let width = match bucket {
                Bucket::Hour => HOUR_NS,
                Bucket::Day => 24 * HOUR_NS,
            };
            (*window, Some(model.as_str()), Some(width))
        }
        _ => return Err(Error("invalid_request")),
    };

    if model.is_some_and(|model| !super::normalize::label(model)) {
        return Err(Error("invalid_model"));
    }
    let sources = Sources::new(window, now);
    let start = sources.start;
    // Hourly series detail exists only inside raw retention; the response would also be too large.
    if bucket == Some(HOUR_NS) && sources.days.0 < sources.days.1 {
        return Err(Error("invalid_bucket"));
    }
    let mut accumulator = match operation {
        Operation::ModelStats { group_by, .. } => Accumulator::Groups(group_by, BTreeMap::new()),
        _ => Accumulator::Points(bucket.ok_or(Error("invalid_request"))?, BTreeMap::new()),
    };

    // Partial hours come from raw samples, folded into the same histograms as the rollups.
    let mut statement = conn.prepare(
        "SELECT time_ns, harness, provider, model, effort, output_tokens, duration_ms, ttft_ms,
                duration_source IS 'estimated'
         FROM samples WHERE time_ns BETWEEN ?1 AND ?2 AND (?4 IS NULL OR model = ?4) LIMIT ?3",
    )?;
    let mut raw = Pending::default();
    let mut count = 0;
    for (from, to) in &sources.raw {
        let mut rows = statement.query(params![from, to, (MAX_ROWS + 1) as i64, model])?;
        while let Some(row) = rows.next()? {
            count += 1;
            if count > MAX_ROWS {
                return Err(Error("query_too_large"));
            }
            let key = rollup::Key {
                harness: row.get(1)?,
                provider: row.get(2)?,
                model: row.get(3)?,
                effort: row.get(4)?,
            };
            let tokens = [None, row.get(5)?, None, None, None];
            raw.add(
                row.get(0)?,
                key,
                tokens,
                row.get(6)?,
                row.get(7)?,
                row.get(8)?,
            );
        }
    }
    for ((hour, key), agg) in raw.into_rows() {
        accumulator.add(hour, &key, &agg)?;
    }
    let mut visit = |start: i64, key: rollup::Key, agg: Agg| accumulator.add(start, &key, &agg);
    let days = rollup::scan(
        conn,
        Table::Day,
        sources.days,
        model,
        MAX_ROLLUP_ROWS,
        &mut visit,
    )?;
    rollup::scan(
        conn,
        Table::Hour,
        sources.hours,
        model,
        MAX_ROLLUP_ROWS - days,
        &mut visit,
    )?;

    let common = |mut data: Value| {
        data["window_start_unix_ns"] = json!(start.to_string());
        data["percentile_method"] = json!(histogram::METHOD);
        data
    };
    Ok(match (&operation, accumulator) {
        (Operation::ModelStats { group_by, .. }, Accumulator::Groups(_, groups)) => {
            let long = window.nanos() > RETENTION_NS;
            let mut ratings = rate_groups(conn, *group_by, model, start, now, long)?;
            let mut keyed: Vec<_> = groups
                .into_iter()
                .map(|(key, metrics)| {
                    let rated = ratings.remove(&key);
                    (key, metrics, rated)
                })
                .collect();
            // Rated work whose calls were not observed (no telemetry, or outside the window) still counts.
            keyed.extend(
                ratings
                    .into_iter()
                    .map(|(key, rated)| (key, Agg::default(), Some(rated))),
            );
            if keyed.len() > MAX_GROUPS {
                return Err(Error("query_too_large"));
            }
            keyed.sort_by(|left, right| left.0.cmp(&right.0));
            let groups: Vec<_> = keyed
                .into_iter()
                .map(|(key, metrics, rated)| {
                    let mut group = json!({"key": key, "metrics": metrics.finish()});
                    if let Some(rated) = rated {
                        group["ratings"] = rated.finish();
                    }
                    group
                })
                .collect();
            common(json!({"window": window, "group_by": group_by, "groups": groups}))
        }
        (
            Operation::ModelSeries {
                model,
                bucket: width,
                ..
            },
            Accumulator::Points(width_ns, mut points),
        ) => {
            let mut buckets = Vec::new();
            let mut time = rollup::floor(start, width_ns);
            while time <= now {
                let metrics = points.remove(&time).unwrap_or_default().finish();
                buckets.push(json!({"start_unix_ns": time.to_string(), "metrics": metrics}));
                time += width_ns;
            }
            common(json!({"window": window, "model": model, "bucket": width, "buckets": buckets}))
        }
        _ => return Err(Error("invalid_request")),
    })
}

/// Aggregates keyed by the requested group or by series bucket start.
enum Accumulator {
    Groups(Group, BTreeMap<Key, Agg>),
    Points(i64, BTreeMap<i64, Agg>),
}

impl Accumulator {
    /// Merge the calls of one rollup row, or of one hour's raw samples, into their group or bucket.
    fn add(&mut self, start: i64, key: &rollup::Key, agg: &Agg) -> Result<(), Error> {
        match self {
            Self::Groups(group_by, groups) => {
                let group_by = *group_by;
                let key = Key {
                    model: key.model.clone(),
                    provider: matches!(group_by, Group::ProviderModel)
                        .then(|| key.provider.clone()),
                    effort: matches!(group_by, Group::ModelEffort).then(|| key.effort.clone()),
                    harness: matches!(group_by, Group::HarnessModel).then(|| key.harness.clone()),
                };
                groups.entry(key).or_default().merge(agg);
                if groups.len() > MAX_GROUPS {
                    return Err(Error("query_too_large"));
                }
            }
            Self::Points(width, points) => {
                points
                    .entry(rollup::floor(start, *width))
                    .or_default()
                    .merge(agg);
            }
        }
        Ok(())
    }
}

/// Aggregate ratings changed inside the window into the same group keys as the samples, adding
/// the folded `rating_day` days inside windows longer than rating retention.
/// Ratings carry no harness, so `harness+model` groups report none.
fn rate_groups(
    conn: &Connection,
    group_by: Group,
    model: Option<&str>,
    start: i64,
    now: i64,
    long: bool,
) -> Result<BTreeMap<Key, Ratings>, Error> {
    let mut out: BTreeMap<Key, Ratings> = BTreeMap::new();
    if matches!(group_by, Group::HarnessModel) {
        return Ok(out);
    }
    let mut statement = conn.prepare(
        "SELECT model, provider, effort, verdict, rounds, reason FROM ratings
         WHERE updated_ns BETWEEN ?1 AND ?2 AND (?4 IS NULL OR model = ?4) LIMIT ?3",
    )?;
    let mut rows = statement.query(params![start, now, (MAX_ROWS + 1) as i64, model])?;
    let mut count = 0;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > MAX_ROWS {
            return Err(Error("query_too_large"));
        }
        let key = Key {
            model: row.get(0)?,
            provider: match group_by {
                Group::ProviderModel => Some(
                    row.get::<_, Option<String>>(1)?
                        .unwrap_or_else(|| "unknown".into()),
                ),
                _ => None,
            },
            effort: match group_by {
                Group::ModelEffort => Some(row.get(2)?),
                _ => None,
            },
            harness: None,
        };
        out.entry(key)
            .or_default()
            .push(&row.get::<_, String>(3)?, row.get(4)?, row.get(5)?);
        if out.len() > MAX_GROUPS {
            return Err(Error("query_too_large"));
        }
    }
    if long {
        let mut statement = conn.prepare(
            "SELECT model, provider, effort, accepted, accepted_after_fixes, rejected, rounds_sum,
                    reasons FROM rating_day
             WHERE day_ns >= ?1 AND (?3 IS NULL OR model = ?3) LIMIT ?2",
        )?;
        let mut rows = statement.query(params![start, (MAX_ROWS + 1) as i64, model])?;
        while let Some(row) = rows.next()? {
            count += 1;
            if count > MAX_ROWS {
                return Err(Error("query_too_large"));
            }
            let text = |at: usize| -> rusqlite::Result<Option<String>> {
                row.get::<_, String>(at)
                    .map(|value| (!value.is_empty()).then_some(value))
            };
            let key = Key {
                model: row.get(0)?,
                provider: match group_by {
                    Group::ProviderModel => Some(text(1)?.unwrap_or_else(|| "unknown".into())),
                    _ => None,
                },
                effort: match group_by {
                    Group::ModelEffort => Some(text(2)?),
                    _ => None,
                },
                harness: None,
            };
            out.entry(key).or_default().push_day(
                [row.get(3)?, row.get(4)?, row.get(5)?],
                row.get(6)?,
                &row.get::<_, String>(7)?,
            )?;
            if out.len() > MAX_GROUPS {
                return Err(Error("query_too_large"));
            }
        }
    }
    Ok(out)
}

/// Default and maximum ratings returned by one page.
const DEFAULT_PAGE: u32 = 20;
const MAX_PAGE: u32 = 100;

/// Read one newest-first page of ratings; `cursor` is `<updated_unix_ns>:<agent_id>` from the prior page.
fn ratings_page(
    conn: &Connection,
    model: Option<&str>,
    limit: Option<u32>,
    cursor: Option<&str>,
    now: i64,
) -> Result<Value, Error> {
    let limit = limit.unwrap_or(DEFAULT_PAGE);
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(Error("invalid_limit"));
    }
    if model.is_some_and(|model| !super::normalize::label(model)) {
        return Err(Error("invalid_model"));
    }
    let after = match cursor {
        None => None,
        Some(cursor) => {
            let (time, id) = cursor.split_once(':').ok_or(Error("invalid_cursor"))?;
            let time: i64 = time.parse().map_err(|_| Error("invalid_cursor"))?;
            if !super::normalize::label(id) {
                return Err(Error("invalid_cursor"));
            }
            Some((time, id.to_owned()))
        }
    };
    let mut statement = conn.prepare(
        "SELECT agent_id, model, provider, effort, tier, verdict, rounds, reason,
                checks_passed, checks_failed, checks_not_run, note, updated_ns, source
         FROM ratings
         WHERE updated_ns >= ?1 AND (?2 IS NULL OR model = ?2)
           AND (?3 IS NULL OR (updated_ns, agent_id) < (?3, ?4))
         ORDER BY updated_ns DESC, agent_id DESC LIMIT ?5",
    )?;
    let mut rows = statement.query(params![
        now - RATING_RETENTION_NS,
        model,
        after.as_ref().map(|(time, _)| time),
        after.as_ref().map(|(_, id)| id),
        i64::from(limit) + 1,
    ])?;
    let mut ratings = Vec::new();
    let mut next = None;
    let mut more = false;
    while let Some(row) = rows.next()? {
        if ratings.len() == limit as usize {
            more = true;
            break;
        }
        let (id, updated): (String, i64) = (row.get(0)?, row.get(12)?);
        let checks = match (
            row.get::<_, Option<i64>>(8)?,
            row.get::<_, Option<i64>>(9)?,
            row.get::<_, Option<i64>>(10)?,
        ) {
            (Some(passed), Some(failed), Some(not_run)) => {
                json!({"passed": passed, "failed": failed, "not_run": not_run})
            }
            _ => Value::Null,
        };
        next = Some(format!("{updated}:{id}"));
        ratings.push(json!({
            "agent_id": id, "model": row.get::<_, String>(1)?,
            "provider": row.get::<_, Option<String>>(2)?, "effort": row.get::<_, Option<String>>(3)?,
            "tier": row.get::<_, Option<String>>(4)?, "verdict": row.get::<_, String>(5)?,
            "rounds": row.get::<_, i64>(6)?, "reason": row.get::<_, Option<String>>(7)?,
            "checks": checks, "note": row.get::<_, Option<String>>(11)?,
            "updated_unix_ns": updated.to_string(), "source": row.get::<_, String>(13)?,
        }));
    }
    Ok(json!({"ratings": ratings, "next_cursor": if more { next } else { None }}))
}
