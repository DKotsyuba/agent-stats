//! Task record v1 (docs/task-records.md): strict validation, task units, outcomes and the
//! per-record values that task statistics aggregate.
use super::{Error, HOUR_NS, Reason, Tier, normalize::label};
use serde::Deserialize;
use serde_json::Value;
use std::collections::BTreeSet;

/// Record versions this build accepts; reported by `status.task_record_versions`.
pub(super) const RECORD_VERSIONS: [u64; 1] = [1];
/// Version of the outcome rules (the model-attributable failure list and §9).
pub(super) const OUTCOME_RULES: u64 = 1;
/// Largest integer a record may carry: 2^53 − 1.
const MAX_INT: u64 = (1 << 53) - 1;
/// Times may lead the service clock by at most 300 s.
const MAX_FUTURE_NS: i64 = 300 * 1_000_000_000;
/// A succeeded, unreworked unit without a verdict becomes `implicit_ok` after 72 h.
const IMPLICIT_OK_NS: i64 = 72 * HOUR_NS;
/// Failure kinds that count against the model (outcome rules v1).
const MODEL_FAILURES: [&str; 6] = [
    "worker_failed",
    "max_turns",
    "cut_off",
    "no_answer",
    "ended_without_finish",
    "finish_secret_refused",
];

/// Every key of a v1 record; a missing or additional key is a schema error.
const KEYS: [&str; 44] = [
    "record_version",
    "agent_id",
    "sequence",
    "revision",
    "metrics_version",
    "producer",
    "harness",
    "provider",
    "model",
    "effort",
    "profile",
    "tier",
    "account",
    "quota_keys",
    "status",
    "failure_kind",
    "finish_status",
    "attempts",
    "resume_reason",
    "next_resume_reason",
    "next_resume_unix_ns",
    "replaces_agent_id",
    "replaced_by_agent_id",
    "verdict",
    "verdict_reason",
    "verdict_unix_ns",
    "started_unix_ns",
    "finished_unix_ns",
    "wall_ms",
    "model_ms",
    "tool_ms",
    "idle_ms",
    "api_ms",
    "first_edit_ms",
    "usage_source",
    "input_tokens",
    "output_tokens",
    "reasoning_tokens",
    "cache_read_tokens",
    "cache_write_tokens",
    "model_calls",
    "harness_turns",
    "harness_cost_usd",
    "work",
];

/// Work metrics v1 in wire order; `median_range_lines` is the only fractional one.
pub(super) const WORK: [&str; 22] = [
    "tool_calls",
    "failed_tool_calls",
    "turns_with_tools",
    "batched_turns",
    "seq_single_reads",
    "reads",
    "ranged_reads",
    "short_ranged_reads",
    "median_range_lines",
    "rereads",
    "max_same_file_reads",
    "edits",
    "shell_calls",
    "shell_reads",
    "shell_log_reads",
    "shell_searches",
    "shell_edits",
    "shell_unparsed",
    "test_runs",
    "test_reruns_without_edit",
    "polls",
    "huge_outputs",
];

/// Per-record distributions of `task_stats`, in wire order.
pub(super) const DISTS: [&str; 12] = [
    "wall_s",
    "model_s",
    "tool_s",
    "idle_s",
    "api_s",
    "input_tokens",
    "output_tokens",
    "reasoning_tokens",
    "cache_read_tokens",
    "model_calls",
    "tool_calls",
    "cost_usd",
];

/// Runtime family that produced the execution.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub(super) enum Harness {
    ClaudeCode,
    Codex,
    Opencode,
}

impl Harness {
    /// Wire label, as used by samples.
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
            Self::Opencode => "opencode",
        }
    }
}

/// Run's terminal execution status.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
    Lost,
}

/// Status labels in wire order; the index is `Status as usize`.
pub(super) const STATUSES: [&str; 5] = ["succeeded", "failed", "timed_out", "cancelled", "lost"];
/// Finish statuses in wire order; `none` counts records without a finish call.
pub(super) const FINISHES: [&str; 5] = ["done", "partial", "blocked", "failed", "none"];

/// Status of the worker's finish payload.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Finish {
    Done,
    Partial,
    Blocked,
    Failed,
}

/// Why an execution was started by `resume`.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Resume {
    Rework,
    FollowUp,
    NextStep,
    Unknown,
}

/// The orchestrator's decision through Run's `rate`.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum RunVerdict {
    Accept,
    Reject,
}

/// Where the token counts came from.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum UsageSource {
    RuntimeResult,
    TokenUsageUpdated,
    #[serde(rename = "none")]
    Unreported,
}

/// Work metrics v1; `None` is "not measurable", 0 is "measured, none".
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Work {
    tool_calls: Option<u64>,
    failed_tool_calls: Option<u64>,
    turns_with_tools: Option<u64>,
    batched_turns: Option<u64>,
    seq_single_reads: Option<u64>,
    reads: Option<u64>,
    ranged_reads: Option<u64>,
    short_ranged_reads: Option<u64>,
    median_range_lines: Option<f64>,
    rereads: Option<u64>,
    max_same_file_reads: Option<u64>,
    edits: Option<u64>,
    shell_calls: Option<u64>,
    shell_reads: Option<u64>,
    shell_log_reads: Option<u64>,
    shell_searches: Option<u64>,
    shell_edits: Option<u64>,
    shell_unparsed: Option<u64>,
    test_runs: Option<u64>,
    test_reruns_without_edit: Option<u64>,
    polls: Option<u64>,
    huge_outputs: Option<u64>,
}

impl Work {
    /// Values in [`WORK`] order.
    pub(super) fn values(&self) -> [Option<f64>; 22] {
        let int = |value: Option<u64>| value.map(|value| value as f64);
        [
            int(self.tool_calls),
            int(self.failed_tool_calls),
            int(self.turns_with_tools),
            int(self.batched_turns),
            int(self.seq_single_reads),
            int(self.reads),
            int(self.ranged_reads),
            int(self.short_ranged_reads),
            self.median_range_lines,
            int(self.rereads),
            int(self.max_same_file_reads),
            int(self.edits),
            int(self.shell_calls),
            int(self.shell_reads),
            int(self.shell_log_reads),
            int(self.shell_searches),
            int(self.shell_edits),
            int(self.shell_unparsed),
            int(self.test_runs),
            int(self.test_reruns_without_edit),
            int(self.polls),
            int(self.huge_outputs),
        ]
    }

    /// Batched and tool-using turns, when both are measured and at least one turn used tools.
    pub(super) fn batched_share(&self) -> Option<(u64, u64)> {
        match (self.batched_turns, self.turns_with_tools) {
            (Some(batched), Some(turns)) if turns > 0 => Some((batched, turns)),
            _ => None,
        }
    }

    /// Integer metrics, for the 2^53 − 1 bound.
    fn integers(&self) -> impl Iterator<Item = u64> {
        self.values()
            .into_iter()
            .enumerate()
            .filter(|(at, _)| *at != 8)
            .filter_map(|(_, value)| value.map(|value| value as u64))
    }
}

/// One validated task record. Field meanings are normative in docs/task-records.md §4.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    #[allow(
        dead_code,
        reason = "Validated wire field; storage keeps the canonical JSON"
    )]
    pub record_version: u64,
    pub agent_id: String,
    pub sequence: u64,
    pub revision: u64,
    pub metrics_version: u64,
    pub producer: String,
    pub harness: Harness,
    pub provider: Option<String>,
    pub model: String,
    pub effort: Option<String>,
    pub profile: String,
    pub tier: Option<Tier>,
    pub account: Option<String>,
    pub quota_keys: Vec<String>,
    pub status: Status,
    pub failure_kind: Option<String>,
    pub finish_status: Option<Finish>,
    pub attempts: u64,
    pub resume_reason: Option<Resume>,
    pub next_resume_reason: Option<Resume>,
    pub next_resume_unix_ns: Option<String>,
    pub replaces_agent_id: Option<String>,
    pub replaced_by_agent_id: Option<String>,
    pub verdict: Option<RunVerdict>,
    pub verdict_reason: Option<Reason>,
    pub verdict_unix_ns: Option<String>,
    pub started_unix_ns: Option<String>,
    pub finished_unix_ns: String,
    pub wall_ms: Option<f64>,
    pub model_ms: Option<f64>,
    pub tool_ms: Option<f64>,
    pub idle_ms: Option<f64>,
    pub api_ms: Option<f64>,
    pub first_edit_ms: Option<f64>,
    #[allow(
        dead_code,
        reason = "Validated wire field; storage keeps the canonical JSON"
    )]
    pub usage_source: UsageSource,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cache_read_tokens: Option<u64>,
    pub cache_write_tokens: Option<u64>,
    pub model_calls: Option<u64>,
    pub harness_turns: Option<u64>,
    pub harness_cost_usd: Option<f64>,
    pub work: Option<Work>,
}

/// A validated record with its canonical JSON (sorted keys) and parsed times.
pub(super) struct Checked {
    pub record: Record,
    pub canonical: String,
    pub finished_ns: i64,
}

/// Parse a validated decimal nanosecond string; stored records always parse.
pub(super) fn ns(text: &str) -> i64 {
    text.parse().unwrap_or(0)
}

/// Whether `text` matches the schema's `ns` pattern `^(0|[1-9][0-9]{0,18})$`.
fn ns_pattern(text: &str) -> bool {
    let bytes = text.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 19
        && bytes.iter().all(u8::is_ascii_digit)
        && (bytes[0] != b'0' || bytes.len() == 1)
}

/// Require exactly the listed keys: none missing and none unknown.
fn exact_keys(object: &serde_json::Map<String, Value>, keys: &[&str]) -> bool {
    object.len() == keys.len() && keys.iter().all(|key| object.contains_key(*key))
}

/// Validate one pushed record in the order of §11: version, schema, times, cross-field rules.
pub(super) fn check(value: Value, now: i64) -> Result<Checked, Error> {
    let schema = || Error("invalid_record");
    let object = value.as_object().ok_or_else(schema)?;
    let version = object
        .get("record_version")
        .and_then(Value::as_u64)
        .ok_or_else(schema)?;
    if !RECORD_VERSIONS.contains(&version) {
        return Err(Error("unsupported_record_version"));
    }
    if !exact_keys(object, &KEYS) {
        return Err(schema());
    }
    match &object["work"] {
        Value::Null => {}
        Value::Object(work) if exact_keys(work, &WORK) => {}
        _ => return Err(schema()),
    }
    let canonical = serde_json::to_string(&value).map_err(|_| schema())?;
    let record: Record = serde_json::from_value(value).map_err(|_| schema())?;
    record.schema()?;
    let finished_ns = record.times(now)?;
    record.consistency()?;
    Ok(Checked {
        record,
        canonical,
        finished_ns,
    })
}

impl Record {
    /// Labels, patterns and bounds that serde types alone do not enforce.
    fn schema(&self) -> Result<(), Error> {
        let optional = |value: &Option<String>| value.as_deref().is_none_or(label);
        let unique: BTreeSet<&String> = self.quota_keys.iter().collect();
        let fractional = [
            self.wall_ms,
            self.model_ms,
            self.tool_ms,
            self.idle_ms,
            self.api_ms,
            self.first_edit_ms,
            self.harness_cost_usd,
            self.work.as_ref().and_then(|work| work.median_range_lines),
        ];
        let integers = [
            Some(self.sequence),
            Some(self.revision),
            Some(self.attempts),
            self.input_tokens,
            self.output_tokens,
            self.reasoning_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
            self.model_calls,
            self.harness_turns,
        ];
        let times = [
            &self.next_resume_unix_ns,
            &self.verdict_unix_ns,
            &self.started_unix_ns,
        ];
        let valid = [&self.agent_id, &self.producer, &self.model, &self.profile]
            .into_iter()
            .all(|value| label(value))
            && [
                &self.provider,
                &self.effort,
                &self.account,
                &self.replaces_agent_id,
                &self.replaced_by_agent_id,
            ]
            .into_iter()
            .all(optional)
            && self.quota_keys.len() <= 16
            && unique.len() == self.quota_keys.len()
            && self.quota_keys.iter().all(|key| label(key))
            && self.failure_kind.as_deref().is_none_or(|kind| {
                (1..=128).contains(&kind.len())
                    && kind
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte))
            })
            && self.sequence >= 1
            && self.revision >= 1
            && (1..=65_535).contains(&self.metrics_version)
            && integers
                .into_iter()
                .flatten()
                .chain(self.work.iter().flat_map(Work::integers))
                .all(|value| value <= MAX_INT)
            && fractional
                .into_iter()
                .flatten()
                .all(|value| value.is_finite() && value >= 0.0)
            && ns_pattern(&self.finished_unix_ns)
            && times.into_iter().flatten().all(|time| ns_pattern(time));
        if valid {
            Ok(())
        } else {
            Err(Error("invalid_record"))
        }
    }

    /// Parse every time, refuse one more than 300 s ahead and an inverted start (rule 7).
    fn times(&self, now: i64) -> Result<i64, Error> {
        let invalid = || Error("invalid_time");
        let parse = |text: &str| -> Result<i64, Error> {
            let time: i64 = text.parse().map_err(|_| invalid())?;
            if time > now.saturating_add(MAX_FUTURE_NS) {
                return Err(invalid());
            }
            Ok(time)
        };
        let finished = parse(&self.finished_unix_ns)?;
        for time in [&self.next_resume_unix_ns, &self.verdict_unix_ns]
            .into_iter()
            .flatten()
        {
            parse(time)?;
        }
        if let Some(started) = &self.started_unix_ns
            && parse(started)? > finished
        {
            return Err(invalid());
        }
        Ok(finished)
    }

    /// Cross-field rules 1–6 and 8 of §4.
    fn consistency(&self) -> Result<(), Error> {
        let never_started = self.started_unix_ns.is_none();
        let wall = self.wall_ms;
        let valid = (self.sequence == 1) == self.resume_reason.is_none()
            && self
                .replaces_agent_id
                .as_ref()
                .is_none_or(|replaced| self.sequence == 1 && *replaced != self.agent_id)
            && self.next_resume_reason.is_none() == self.next_resume_unix_ns.is_none()
            && self.verdict.is_none() == self.verdict_unix_ns.is_none()
            && (self.verdict.is_some() || self.verdict_reason.is_none())
            && (self.status != Status::Succeeded || self.failure_kind.is_none())
            && (!never_started
                || [
                    self.wall_ms,
                    self.model_ms,
                    self.tool_ms,
                    self.idle_ms,
                    self.first_edit_ms,
                ]
                .iter()
                .all(Option::is_none))
            && [
                self.model_ms,
                self.tool_ms,
                self.idle_ms,
                self.first_edit_ms,
            ]
            .into_iter()
            .flatten()
            .all(|part| wall.is_some_and(|wall| part <= wall + 1.0));
        if valid {
            Ok(())
        } else {
            Err(Error("invalid_consistency"))
        }
    }

    /// Finish time in Unix nanoseconds.
    pub(super) fn finished_ns(&self) -> i64 {
        ns(&self.finished_unix_ns)
    }

    /// Start time in Unix nanoseconds, if the execution started.
    pub(super) fn started_ns(&self) -> Option<i64> {
        self.started_unix_ns.as_deref().map(ns)
    }

    /// Whether this record starts a task unit: anything but a rework.
    pub(super) fn starts_unit(&self) -> bool {
        self.resume_reason != Some(Resume::Rework)
    }

    /// Tier letter, if any.
    pub(super) fn tier_str(&self) -> Option<&'static str> {
        self.tier.map(Tier::as_str)
    }

    /// Values in [`DISTS`] order; times are seconds and `cost` comes from the price table.
    pub(super) fn dists(&self, cost: Option<f64>) -> [Option<f64>; 12] {
        let seconds = |ms: Option<f64>| ms.map(|ms| ms / 1000.0);
        let int = |value: Option<u64>| value.map(|value| value as f64);
        [
            seconds(self.wall_ms),
            seconds(self.model_ms),
            seconds(self.tool_ms),
            seconds(self.idle_ms),
            seconds(self.api_ms),
            int(self.input_tokens),
            int(self.output_tokens),
            int(self.reasoning_tokens),
            int(self.cache_read_tokens),
            int(self.model_calls),
            self.work
                .as_ref()
                .and_then(|work| work.tool_calls)
                .map(|calls| calls as f64),
            cost,
        ]
    }

    /// Whether a failure counts against the model under outcome rules v1.
    fn model_failure(&self) -> bool {
        matches!(self.status, Status::Failed | Status::TimedOut)
            && self
                .failure_kind
                .as_deref()
                .is_some_and(|kind| MODEL_FAILURES.contains(&kind))
    }
}

/// Unit outcome (§9), in wire order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    AcceptedFirstPass,
    AcceptedAfterRework,
    Reworked,
    Rejected,
    Replaced,
    Failed,
    ImplicitOk,
    Pending,
    NoSignal,
}

/// Outcome labels; the index is `Outcome as usize`.
pub(super) const OUTCOMES: [&str; 9] = [
    "accepted_first_pass",
    "accepted_after_rework",
    "reworked",
    "rejected",
    "replaced",
    "failed",
    "implicit_ok",
    "pending",
    "no_signal",
];

impl Outcome {
    /// Wire label.
    pub(super) fn as_str(self) -> &'static str {
        OUTCOMES[self as usize]
    }

    /// Score of a rated outcome; unrated outcomes have none.
    pub(super) fn score(self) -> Option<f64> {
        match self {
            Self::AcceptedFirstPass => Some(1.0),
            Self::AcceptedAfterRework | Self::Reworked => Some(0.5),
            Self::Rejected | Self::Replaced | Self::Failed => Some(0.0),
            Self::ImplicitOk | Self::Pending | Self::NoSignal => None,
        }
    }
}

/// One task unit over records of one agent sorted by sequence: indexes of its start and last
/// records and its rework count `R`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Unit {
    pub start: usize,
    pub last: usize,
    pub rounds: u64,
}

/// Split one agent's stored records, sorted by sequence, into units. Returns the units and,
/// per record, the index of its unit. A rework whose predecessor is absent or itself outside a
/// unit belongs to no unit.
pub(super) fn units(records: &[&Record]) -> (Vec<Unit>, Vec<Option<usize>>) {
    let mut units: Vec<Unit> = Vec::new();
    let mut member = Vec::with_capacity(records.len());
    for (at, record) in records.iter().enumerate() {
        let unit = if record.starts_unit() {
            units.push(Unit {
                start: at,
                last: at,
                rounds: 0,
            });
            Some(units.len() - 1)
        } else {
            let previous = at
                .checked_sub(1)
                .filter(|previous| records[*previous].sequence + 1 == record.sequence)
                .and_then(|previous| member.get(previous).copied().flatten());
            if let Some(unit) = previous {
                let current: &mut Unit = &mut units[unit];
                current.last = at;
                current.rounds += 1;
            }
            previous
        };
        member.push(unit);
    }
    (units, member)
}

/// Apply the outcome rules to a unit at `now`; the first matching rule wins.
pub(super) fn outcome(records: &[&Record], unit: Unit, now: i64) -> Outcome {
    let last = records[unit.last];
    if last.next_resume_reason == Some(Resume::Rework) {
        return Outcome::Pending;
    }
    match last.verdict {
        Some(RunVerdict::Accept) if unit.rounds == 0 => return Outcome::AcceptedFirstPass,
        Some(RunVerdict::Accept) => return Outcome::AcceptedAfterRework,
        Some(RunVerdict::Reject) => return Outcome::Rejected,
        None => {}
    }
    if last.replaced_by_agent_id.is_some() {
        return Outcome::Replaced;
    }
    if unit.rounds >= 1 && last.status == Status::Succeeded {
        return Outcome::Reworked;
    }
    if last.model_failure() {
        return Outcome::Failed;
    }
    if last.status == Status::Succeeded && unit.rounds == 0 {
        return if now.saturating_sub(last.finished_ns()) >= IMPLICIT_OK_NS {
            Outcome::ImplicitOk
        } else {
            Outcome::Pending
        };
    }
    Outcome::NoSignal
}

/// Exact quantile at rank `(n−1)p` with linear interpolation over sorted values.
pub(super) fn exact(sorted: &[f64], p: f64) -> Option<f64> {
    let last = sorted.len().checked_sub(1)?;
    let rank = last as f64 * p;
    let (low, high) = (rank.floor() as usize, rank.ceil() as usize);
    Some(sorted[low] + (sorted[high] - sorted[low]) * rank.fract())
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
pub(super) mod tests {
    use super::*;
    use serde_json::json;

    /// The example record of §4, which must validate.
    pub(crate) fn example() -> Value {
        serde_json::from_str(include_str!("../../tests/fixtures/task-record.json"))
            .expect("fixture record")
    }

    /// A time well after the example's verdict.
    pub(crate) const NOW: i64 = 1_796_400_000_000_000_000;

    /// Validate a modified example and return the error code, if any.
    fn code(edit: impl FnOnce(&mut Value)) -> Option<&'static str> {
        let mut record = example();
        edit(&mut record);
        check(record, NOW).err().map(|error| error.code())
    }

    /// The example validates and canonicalizes to sorted keys that parse back to the same value.
    #[test]
    fn example_validates_canonically() {
        let checked = check(example(), NOW).expect("example");
        assert_eq!(checked.finished_ns, 1_796_312_800_000_000_000);
        assert!(
            checked
                .canonical
                .starts_with("{\"account\":\"zai-main\",\"agent_id\"")
        );
        let reparsed: Value = serde_json::from_str(&checked.canonical).expect("json");
        assert_eq!(reparsed, example());
        assert_eq!(checked.record.dists(Some(1.5))[0], Some(1800.0));
        assert_eq!(
            checked.record.work.as_ref().and_then(Work::batched_share),
            Some((21, 70))
        );
    }

    /// Each validation stage returns its own code, in the documented order.
    #[test]
    fn validation_codes() {
        assert_eq!(
            code(|r| r["record_version"] = json!(2)),
            Some("unsupported_record_version")
        );
        assert_eq!(
            code(|r| r["record_version"] = json!("1")),
            Some("invalid_record")
        );
        assert_eq!(
            code(|r| {
                r.as_object_mut().expect("object").remove("api_ms");
            }),
            Some("invalid_record")
        );
        assert_eq!(code(|r| r["extra"] = json!(1)), Some("invalid_record"));
        assert_eq!(
            code(|r| r["work"]["extra"] = json!(1)),
            Some("invalid_record")
        );
        assert_eq!(
            code(|r| {
                r["work"].as_object_mut().expect("work").remove("polls");
            }),
            Some("invalid_record")
        );
        assert_eq!(code(|r| r["work"] = Value::Null), None);
        assert_eq!(
            code(|r| r["harness"] = json!("claude")),
            Some("invalid_record")
        );
        assert_eq!(code(|r| r["model"] = json!("a b")), Some("invalid_record"));
        assert_eq!(code(|r| r["sequence"] = json!(0)), Some("invalid_record"));
        assert_eq!(code(|r| r["sequence"] = json!(2.0)), Some("invalid_record"));
        assert_eq!(
            code(|r| r["input_tokens"] = json!(1u64 << 53)),
            Some("invalid_record")
        );
        assert_eq!(
            code(|r| r["input_tokens"] = json!(-1)),
            Some("invalid_record")
        );
        assert_eq!(code(|r| r["wall_ms"] = json!(-1.0)), Some("invalid_record"));
        assert_eq!(
            code(|r| r["failure_kind"] = json!("a b")),
            Some("invalid_record")
        );
        assert_eq!(
            code(|r| r["quota_keys"] = json!(["a", "a"])),
            Some("invalid_record")
        );
        assert_eq!(
            code(|r| r["finished_unix_ns"] = json!("01")),
            Some("invalid_record")
        );
        assert_eq!(
            code(|r| r["metrics_version"] = json!(65_536)),
            Some("invalid_record")
        );
        // Times: unparseable, future and inverted.
        assert_eq!(
            code(|r| r["finished_unix_ns"] = json!("9999999999999999999")),
            Some("invalid_time")
        );
        assert_eq!(
            code(|r| r["verdict_unix_ns"] = json!((NOW + 301_000_000_000).to_string())),
            Some("invalid_time")
        );
        assert_eq!(
            code(|r| r["verdict_unix_ns"] = json!((NOW + 300_000_000_000).to_string())),
            None
        );
        assert_eq!(
            code(|r| r["started_unix_ns"] = json!("1796312800000000001")),
            Some("invalid_time")
        );
        // Cross-field rules.
        let rules: [fn(&mut Value); 9] = [
            |r| r["resume_reason"] = Value::Null,
            |r| r["sequence"] = json!(1),
            |r| r["replaces_agent_id"] = json!("ag-other"),
            |r| r["next_resume_reason"] = json!("rework"),
            |r| r["verdict_unix_ns"] = Value::Null,
            |r| {
                r["verdict"] = Value::Null;
                r["verdict_unix_ns"] = Value::Null;
            },
            |r| r["failure_kind"] = json!("max_turns"),
            |r| r["started_unix_ns"] = Value::Null,
            |r| r["tool_ms"] = json!(1_800_001.5),
        ];
        for rule in rules {
            assert_eq!(code(rule), Some("invalid_consistency"));
        }
        assert_eq!(code(|r| r["tool_ms"] = json!(1_800_001.0)), None);
        // A replacement must be the first execution and name another agent.
        assert_eq!(
            code(|r| {
                r["sequence"] = json!(1);
                r["resume_reason"] = Value::Null;
                r["replaces_agent_id"] = r["agent_id"].clone();
            }),
            Some("invalid_consistency")
        );
        assert_eq!(
            code(|r| {
                r["sequence"] = json!(1);
                r["resume_reason"] = Value::Null;
                r["replaces_agent_id"] = json!("ag-other");
            }),
            None
        );
    }

    /// Build a record for unit tests from the example with the given fields replaced.
    pub(crate) fn record(sequence: u64, edit: impl FnOnce(&mut Value)) -> Record {
        let mut value = example();
        value["sequence"] = json!(sequence);
        value["resume_reason"] = if sequence == 1 {
            Value::Null
        } else {
            json!("rework")
        };
        value["verdict"] = Value::Null;
        value["verdict_reason"] = Value::Null;
        value["verdict_unix_ns"] = Value::Null;
        edit(&mut value);
        check(value, NOW).expect("valid record").record
    }

    /// Units chain reworks; a missing predecessor orphans the rest of the chain.
    #[test]
    fn unit_chains() {
        let one = record(1, |_| {});
        let two = record(2, |_| {});
        let three = record(3, |r| r["resume_reason"] = json!("follow_up"));
        let five = record(5, |_| {});
        let six = record(6, |_| {});
        let records = [&one, &two, &three, &five, &six];
        let (units, member) = units(&records);
        assert_eq!(
            units,
            [
                Unit {
                    start: 0,
                    last: 1,
                    rounds: 1
                },
                Unit {
                    start: 2,
                    last: 2,
                    rounds: 0
                }
            ]
        );
        assert_eq!(member, [Some(0), Some(0), Some(1), None, None]);
    }

    /// Every outcome rule, in order, with `unknown` never negative.
    #[test]
    fn outcome_rules() {
        let finished = 1_796_312_800_000_000_000;
        let run = |records: &[Record], now: i64| {
            let refs: Vec<&Record> = records.iter().collect();
            let (units, _) = units(&refs);
            outcome(&refs, units[0], now)
        };
        let accept = |r: &mut Value| {
            r["verdict"] = json!("accept");
            r["verdict_unix_ns"] = json!("1796315000000000000");
        };
        assert_eq!(run(&[record(1, accept)], NOW), Outcome::AcceptedFirstPass);
        assert_eq!(
            run(&[record(1, |_| {}), record(2, accept)], NOW),
            Outcome::AcceptedAfterRework
        );
        // A verdict on a superseded record is ignored.
        assert_eq!(
            run(&[record(1, accept), record(2, |_| {})], NOW),
            Outcome::Reworked
        );
        let pending_fix = |r: &mut Value| {
            accept(r);
            r["next_resume_reason"] = json!("rework");
            r["next_resume_unix_ns"] = json!("1796316000000000000");
        };
        assert_eq!(run(&[record(1, pending_fix)], NOW), Outcome::Pending);
        let reject = |r: &mut Value| {
            r["verdict"] = json!("reject");
            r["verdict_unix_ns"] = json!("1796315000000000000");
            r["verdict_reason"] = json!("wrong_solution");
        };
        assert_eq!(run(&[record(1, reject)], NOW), Outcome::Rejected);
        let replaced = |r: &mut Value| r["replaced_by_agent_id"] = json!("ag-next");
        assert_eq!(run(&[record(1, replaced)], NOW), Outcome::Replaced);
        let fail = |kind: &'static str| {
            move |r: &mut Value| {
                r["status"] = json!("failed");
                r["failure_kind"] = json!(kind);
            }
        };
        assert_eq!(run(&[record(1, fail("max_turns"))], NOW), Outcome::Failed);
        assert_eq!(
            run(&[record(1, fail("quota_exhausted"))], NOW),
            Outcome::NoSignal
        );
        let timed_out = |r: &mut Value| {
            r["status"] = json!("timed_out");
            r["failure_kind"] = json!("cut_off");
        };
        assert_eq!(run(&[record(1, timed_out)], NOW), Outcome::Failed);
        let lost = |r: &mut Value| {
            r["status"] = json!("lost");
            r["failure_kind"] = json!("worker_failed");
        };
        assert_eq!(run(&[record(1, lost)], NOW), Outcome::NoSignal);
        let implicit = finished + IMPLICIT_OK_NS;
        assert_eq!(run(&[record(1, |_| {})], implicit), Outcome::ImplicitOk);
        assert_eq!(run(&[record(1, |_| {})], implicit - 1), Outcome::Pending);
        // A unit started by `unknown` is an ordinary unit.
        let unknown = record(2, |r| r["resume_reason"] = json!("unknown"));
        let refs = [&unknown];
        let (units, _) = units(&refs);
        assert_eq!(outcome(&refs, units[0], implicit), Outcome::ImplicitOk);
        // A failed rework after a rework round stays a model failure only by its kind.
        assert_eq!(
            run(&[record(1, |_| {}), record(2, fail("provider_error"))], NOW),
            Outcome::NoSignal
        );
    }

    /// Exact quantiles interpolate at rank (n−1)p.
    #[test]
    fn exact_quantiles() {
        assert_eq!(exact(&[], 0.5), None);
        assert_eq!(exact(&[1.0, 2.0, 3.0, 4.0], 0.5), Some(2.5));
        assert_eq!(exact(&[1.0, 2.0, 3.0, 4.0], 0.9), Some(3.7));
    }
}
