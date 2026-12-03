//! Mergeable task aggregates: the stored form of `task_day` rows and the read-time accumulator
//! for windows longer than raw task retention.
use super::{
    Error,
    histogram::Dist,
    task::{DISTS, Outcome, Record, WORK},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Counts, sums and histograms over task records and the units they start.
#[derive(Clone, Debug)]
pub(super) struct Fold {
    pub count: u64,
    pub status: [u64; 5],
    pub finish: [u64; 5],
    pub priced: u64,
    pub cost_total: f64,
    pub dists: [Dist; DISTS.len()],
    pub outcomes: [u64; 9],
    pub units: u64,
    pub score_sum: f64,
    pub rework_sum: u64,
    /// Per work metric: records with a value, and the sum of values.
    pub work: [(u64, f64); WORK.len()],
    /// Records with tool-using turns, their batched turns and their tool-using turns.
    pub share: (u64, u64, u64),
    pub versions: BTreeSet<u64>,
}

impl Default for Fold {
    fn default() -> Self {
        Self {
            count: 0,
            status: [0; 5],
            finish: [0; 5],
            priced: 0,
            cost_total: 0.0,
            dists: std::array::from_fn(|_| Dist::default()),
            outcomes: [0; 9],
            units: 0,
            score_sum: 0.0,
            rework_sum: 0,
            work: [(0, 0.0); WORK.len()],
            share: (0, 0, 0),
            versions: BTreeSet::new(),
        }
    }
}

/// One stored distribution: count, sum, min, max and hex-encoded histogram.
type StoredDist = (i64, Option<f64>, Option<f64>, Option<f64>, Option<String>);

/// Serialized `task_day.agg`: JSON with hex-encoded histograms.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    count: u64,
    status: [u64; 5],
    finish: [u64; 5],
    priced: u64,
    cost_total: f64,
    dists: Vec<StoredDist>,
    outcomes: [u64; 9],
    units: u64,
    score_sum: f64,
    rework_sum: u64,
    work: Vec<(u64, f64)>,
    share: (u64, u64, u64),
    versions: BTreeSet<u64>,
}

impl Fold {
    /// Count one record with its read- or fold-time cost.
    pub(super) fn add_record(&mut self, record: &Record, cost: Option<f64>) {
        self.count += 1;
        self.status[record.status as usize] += 1;
        self.finish[record.finish_status.map_or(4, |finish| finish as usize)] += 1;
        if let Some(cost) = cost {
            self.priced += 1;
            self.cost_total += cost;
        }
        for (dist, value) in self.dists.iter_mut().zip(record.dists(cost)) {
            if let Some(value) = value {
                dist.push(value);
            }
        }
        if let Some(work) = &record.work {
            for (sum, value) in self.work.iter_mut().zip(work.values()) {
                if let Some(value) = value {
                    sum.0 += 1;
                    sum.1 += value;
                }
            }
            if let Some((batched, turns)) = work.batched_share() {
                self.share.0 += 1;
                self.share.1 += batched;
                self.share.2 += turns;
            }
        }
        self.versions.insert(record.metrics_version);
    }

    /// Count one unit with its outcome and rework rounds.
    pub(super) fn add_unit(&mut self, outcome: Outcome, rounds: u64) {
        self.outcomes[outcome as usize] += 1;
        self.units += 1;
        self.score_sum += outcome.score().unwrap_or(0.0);
        self.rework_sum += rounds;
    }

    /// Add another aggregate; exact for every count, sum and histogram.
    pub(super) fn merge(&mut self, other: &Self) {
        self.count += other.count;
        for (left, right) in self.status.iter_mut().zip(other.status) {
            *left += right;
        }
        for (left, right) in self.finish.iter_mut().zip(other.finish) {
            *left += right;
        }
        self.priced += other.priced;
        self.cost_total += other.cost_total;
        for (left, right) in self.dists.iter_mut().zip(&other.dists) {
            left.merge(right);
        }
        for (left, right) in self.outcomes.iter_mut().zip(other.outcomes) {
            *left += right;
        }
        self.units += other.units;
        self.score_sum += other.score_sum;
        self.rework_sum += other.rework_sum;
        for (left, right) in self.work.iter_mut().zip(other.work) {
            left.0 += right.0;
            left.1 += right.1;
        }
        self.share.0 += other.share.0;
        self.share.1 += other.share.1;
        self.share.2 += other.share.2;
        self.versions.extend(&other.versions);
    }

    /// Encode for `task_day.agg`.
    pub(super) fn encode(&self) -> Result<String, Error> {
        let stored = Stored {
            count: self.count,
            status: self.status,
            finish: self.finish,
            priced: self.priced,
            cost_total: self.cost_total,
            dists: self
                .dists
                .iter()
                .map(|dist| {
                    let (count, sum, min, max, histogram) = dist.parts();
                    (count, sum, min, max, histogram.map(|bytes| hex(&bytes)))
                })
                .collect(),
            outcomes: self.outcomes,
            units: self.units,
            score_sum: self.score_sum,
            rework_sum: self.rework_sum,
            work: self.work.to_vec(),
            share: self.share,
            versions: self.versions.clone(),
        };
        serde_json::to_string(&stored).map_err(|_| Error("database_failure"))
    }

    /// Decode a stored aggregate, rejecting any malformed value.
    pub(super) fn decode(text: &str) -> Result<Self, Error> {
        let corrupt = || Error("database_failure");
        let stored: Stored = serde_json::from_str(text).map_err(|_| corrupt())?;
        if stored.dists.len() != DISTS.len() || stored.work.len() != WORK.len() {
            return Err(corrupt());
        }
        let mut dists = Vec::with_capacity(DISTS.len());
        for (count, sum, min, max, histogram) in stored.dists {
            let histogram = histogram
                .map(|text| unhex(&text).ok_or_else(corrupt))
                .transpose()?;
            dists.push(Dist::from_parts((count, sum, min, max, histogram))?);
        }
        Ok(Self {
            count: stored.count,
            status: stored.status,
            finish: stored.finish,
            priced: stored.priced,
            cost_total: stored.cost_total,
            dists: dists.try_into().map_err(|_| corrupt())?,
            outcomes: stored.outcomes,
            units: stored.units,
            score_sum: stored.score_sum,
            rework_sum: stored.rework_sum,
            work: stored.work.try_into().map_err(|_| corrupt())?,
            share: stored.share,
            versions: stored.versions,
        })
    }
}

/// Lowercase hex.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Decode lowercase hex.
fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|at| {
            text.get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
        })
        .collect()
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
mod tests {
    use super::*;
    use crate::stats::task::tests::record;

    /// Encoding round-trips and merging equals adding every record to one aggregate.
    #[test]
    fn encode_merge_round_trip() {
        let (one, two) = (record(1, |_| {}), record(2, |_| {}));
        let mut left = Fold::default();
        left.add_record(&one, Some(0.25));
        left.add_unit(Outcome::Reworked, 1);
        let mut right = Fold::default();
        right.add_record(&two, None);
        let mut both = Fold::default();
        both.add_record(&one, Some(0.25));
        both.add_unit(Outcome::Reworked, 1);
        both.add_record(&two, None);
        let mut merged = Fold::decode(&left.encode().expect("encode")).expect("decode");
        merged.merge(&Fold::decode(&right.encode().expect("encode")).expect("decode"));
        assert_eq!(
            merged.encode().expect("encode"),
            both.encode().expect("encode")
        );
        assert_eq!((merged.count, merged.priced, merged.units), (2, 1, 1));
        assert_eq!(merged.share, (2, 42, 140));
        assert!(Fold::decode("{}").is_err());
        assert_eq!(unhex("0aff"), Some(vec![10, 255]));
        assert_eq!(unhex("0"), None);
    }
}
