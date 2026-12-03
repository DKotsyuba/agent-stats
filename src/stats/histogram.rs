//! Exactly mergeable log-bucket histograms whose quantiles are within 1% relative error.
//!
//! A positive value `v` falls in bucket `i = ceil(log_γ v)` with `γ = (1+α)/(1−α)`, i.e. in
//! `(γ^(i−1), γ^i]`. The bucket's representative `2γ^i/(γ+1)` is within `α` relative of every
//! value in it. Zero (and any non-positive value, which ingestion never produces) has its own
//! exact bucket. Merging adds counts per bucket, so it is exact and order independent.
use super::Error;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Relative accuracy of every reported quantile.
pub(super) const ALPHA: f64 = 0.01;
/// Wire name of the percentile method.
pub(super) const METHOD: &str = "log_buckets_1pct";
/// Leading byte of the stored encoding.
const FORMAT: u8 = 1;
/// Upper bound on stored buckets; 1% buckets span f64's whole positive range in about 70k.
const MAX_BUCKETS: u64 = 1 << 17;

/// Bucket ratio γ and its natural logarithm.
fn gamma() -> (f64, f64) {
    let gamma = (1.0 + ALPHA) / (1.0 - ALPHA);
    (gamma, gamma.ln())
}

/// Sparse bucket counts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Histogram {
    zero: u64,
    buckets: BTreeMap<i32, u64>,
}

impl Histogram {
    /// Bucket index of a positive finite value; the cast saturates for extreme values.
    fn index(value: f64) -> i32 {
        (value.ln() / gamma().1).ceil() as i32
    }

    /// Value within `ALPHA` relative of every member of the bucket.
    fn representative(index: i32) -> f64 {
        let (gamma, ln) = gamma();
        2.0 * (f64::from(index) * ln).exp() / (gamma + 1.0)
    }

    /// Count one observation.
    pub(super) fn add(&mut self, value: f64) {
        if value > 0.0 {
            *self.buckets.entry(Self::index(value)).or_default() += 1;
        } else {
            self.zero += 1;
        }
    }

    /// Add every count of another histogram.
    pub(super) fn merge(&mut self, other: &Self) {
        self.zero += other.zero;
        for (index, count) in &other.buckets {
            *self.buckets.entry(*index).or_default() += count;
        }
    }

    /// Number of observations.
    pub(super) fn count(&self) -> u64 {
        self.zero + self.buckets.values().sum::<u64>()
    }

    /// Representatives of the observations at the given ascending 0-based ranks.
    fn ranks(&self, ranks: &[u64]) -> Vec<f64> {
        let mut out = Vec::with_capacity(ranks.len());
        let mut wanted = ranks.iter().copied().peekable();
        let mut seen = self.zero;
        while wanted.next_if(|rank| *rank < seen).is_some() {
            out.push(0.0);
        }
        for (index, count) in &self.buckets {
            seen += count;
            while wanted.next_if(|rank| *rank < seen).is_some() {
                out.push(Self::representative(*index));
            }
        }
        out
    }

    /// Encode as format byte, zero count, bucket count, then (zigzag index delta, count) varints.
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = vec![FORMAT];
        varint(&mut out, self.zero);
        varint(&mut out, self.buckets.len() as u64);
        let mut previous = 0i64;
        for (index, count) in &self.buckets {
            let delta = i64::from(*index) - previous;
            varint(&mut out, ((delta << 1) ^ (delta >> 63)) as u64);
            varint(&mut out, *count);
            previous = i64::from(*index);
        }
        out
    }

    /// Decode a stored histogram, rejecting any malformed or non-canonical encoding.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let corrupt = || Error("database_failure");
        let (format, mut rest) = bytes.split_first().ok_or_else(corrupt)?;
        if *format != FORMAT {
            return Err(corrupt());
        }
        let zero = read_varint(&mut rest).ok_or_else(corrupt)?;
        let len = read_varint(&mut rest).ok_or_else(corrupt)?;
        if len > MAX_BUCKETS {
            return Err(corrupt());
        }
        let mut buckets = BTreeMap::new();
        let mut previous = 0i64;
        for position in 0..len {
            let zigzag = read_varint(&mut rest).ok_or_else(corrupt)?;
            let delta = (zigzag >> 1) as i64 ^ -((zigzag & 1) as i64);
            if position > 0 && delta <= 0 {
                return Err(corrupt());
            }
            let index = previous.checked_add(delta).ok_or_else(corrupt)?;
            let count = read_varint(&mut rest).ok_or_else(corrupt)?;
            if count == 0 {
                return Err(corrupt());
            }
            buckets.insert(i32::try_from(index).map_err(|_| corrupt())?, count);
            previous = index;
        }
        if !rest.is_empty() {
            return Err(corrupt());
        }
        Ok(Self { zero, buckets })
    }
}

/// Append an unsigned LEB128 varint.
fn varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Read one unsigned LEB128 varint of at most ten bytes.
fn read_varint(input: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (byte, rest) = input.split_first()?;
        *input = rest;
        value |= u64::from(byte & 0x7f).checked_shl(shift)?;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

/// One distribution: exact count, sum, minimum and maximum plus a histogram for quantiles.
#[derive(Clone, Debug, Default)]
pub(super) struct Dist {
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
    histogram: Histogram,
}

/// Stored columns of one distribution: count, sum, min, max and histogram (null when empty).
pub(super) type Parts = (i64, Option<f64>, Option<f64>, Option<f64>, Option<Vec<u8>>);

impl Dist {
    /// Count one finite observation.
    pub(super) fn push(&mut self, value: f64) {
        if self.count == 0 {
            (self.min, self.max) = (value, value);
        } else {
            self.min = self.min.min(value);
            self.max = self.max.max(value);
        }
        self.count += 1;
        self.sum += value;
        self.histogram.add(value);
    }

    /// Combine with another distribution; exact for every field.
    pub(super) fn merge(&mut self, other: &Self) {
        if other.count == 0 {
            return;
        }
        if self.count == 0 {
            (self.min, self.max) = (other.min, other.max);
        } else {
            self.min = self.min.min(other.min);
            self.max = self.max.max(other.max);
        }
        self.count += other.count;
        self.sum += other.sum;
        self.histogram.merge(&other.histogram);
    }

    /// Columns for storage; an empty distribution stores nulls.
    pub(super) fn parts(&self) -> Parts {
        if self.count == 0 {
            return (0, None, None, None, None);
        }
        (
            i64::try_from(self.count).unwrap_or(i64::MAX),
            Some(self.sum),
            Some(self.min),
            Some(self.max),
            Some(self.histogram.encode()),
        )
    }

    /// Rebuild from stored columns, checking that the histogram agrees with the count.
    pub(super) fn from_parts(parts: Parts) -> Result<Self, Error> {
        let corrupt = Error("database_failure");
        match parts {
            (0, _, _, _, _) => Ok(Self::default()),
            (count, Some(sum), Some(min), Some(max), Some(blob)) => {
                let histogram = Histogram::decode(&blob)?;
                let count = u64::try_from(count).map_err(|_| Error("database_failure"))?;
                if histogram.count() != count || min > max {
                    return Err(corrupt);
                }
                Ok(Self {
                    count,
                    sum,
                    min,
                    max,
                    histogram,
                })
            }
            _ => Err(corrupt),
        }
    }

    /// Number of observations.
    pub(super) fn count(&self) -> u64 {
        self.count
    }

    /// Exact sum of the observations.
    pub(super) fn sum(&self) -> f64 {
        self.sum
    }

    /// Quantiles at rank `(n−1)p` with linear interpolation between neighbouring ranks, like the
    /// exact method over sorted values. Ranks 0 and n−1 use the exact extremes; other ranks use
    /// bucket representatives clamped to them, so each result is within `ALPHA` relative.
    pub(super) fn quantiles(&self, probabilities: &[f64]) -> Vec<f64> {
        let last = self.count - 1;
        let mut ranks: Vec<u64> = probabilities
            .iter()
            .flat_map(|p| {
                let rank = last as f64 * p;
                [rank.floor() as u64, rank.ceil() as u64]
            })
            .collect();
        ranks.sort_unstable();
        ranks.dedup();
        let values = self.histogram.ranks(&ranks);
        let at = |rank: u64| -> f64 {
            if rank == 0 {
                return self.min;
            }
            if rank >= last {
                return self.max;
            }
            ranks
                .binary_search(&rank)
                .ok()
                .and_then(|position| values.get(position))
                .map_or(self.max, |value| value.clamp(self.min, self.max))
        };
        probabilities
            .iter()
            .map(|p| {
                let rank = last as f64 * p;
                let (low, high) = (at(rank.floor() as u64), at(rank.ceil() as u64));
                low + (high - low) * rank.fract()
            })
            .collect()
    }

    /// Wire summary: exact count, mean, min and max; p10, median, p90 and p95 within 1%.
    pub(super) fn summary(&self) -> Value {
        if self.count == 0 {
            return json!({"count": 0, "mean": null, "median": null, "min": null,
                "max": null, "p10": null, "p90": null, "p95": null});
        }
        let quantiles = self.quantiles(&[0.1, 0.5, 0.9, 0.95]);
        json!({"count": self.count, "mean": self.sum / self.count as f64,
            "median": quantiles[1], "min": self.min, "max": self.max,
            "p10": quantiles[0], "p90": quantiles[2], "p95": quantiles[3]})
    }
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
pub(super) mod tests {
    use super::*;

    /// Deterministic SplitMix64 generator for reproducible randomized tests.
    pub(crate) struct Rng(pub u64);

    impl Rng {
        /// Next 64 random bits.
        pub(crate) fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        /// Uniform in [0, 1).
        pub(crate) fn unit(&mut self) -> f64 {
            (self.next() >> 11) as f64 / (1u64 << 53) as f64
        }

        /// Uniform in [0, n).
        pub(crate) fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// The previous exact method: sorted values with linear interpolation at rank (n−1)p.
    pub(crate) fn exact(values: &[f64], p: f64) -> f64 {
        let mut values = values.to_vec();
        values.sort_unstable_by(f64::total_cmp);
        let last = values.len() - 1;
        let index = last as f64 * p;
        let (low, high) = (index.floor() as usize, index.ceil() as usize);
        values[low] + (values[high] - values[low]) * index.fract()
    }

    /// Relative error with an exact match for zero.
    pub(crate) fn relative(actual: f64, expected: f64) -> f64 {
        if expected == 0.0 {
            actual.abs()
        } else {
            ((actual - expected) / expected).abs()
        }
    }

    /// Draw one value from a randomly chosen shape typical of tok/s and ms, with ties and zeros.
    fn draw(rng: &mut Rng, shape: u64) -> f64 {
        match shape {
            0 => 1.0 + rng.unit() * 400.0,
            1 => (rng.unit() * 12.0 - 2.0).exp(),
            2 => (rng.below(20) * 50) as f64,
            3 => 1.0 / (1e-3 + rng.unit()).powi(2),
            _ => 1e-6 + rng.unit() * 1e-3,
        }
    }

    /// Randomized property: across shapes, sizes, splits and storage round-trips, merged
    /// distributions keep exact count/min/max/mean and every quantile within 1% relative.
    #[test]
    fn quantiles_within_one_percent() {
        let mut worst: f64 = 0.0;
        for seed in 0..400 {
            let mut rng = Rng(seed);
            let n = 1 + rng.below(if seed % 4 == 0 { 3000 } else { 40 }) as usize;
            let shape = rng.below(5);
            let values: Vec<f64> = (0..n).map(|_| draw(&mut rng, shape)).collect();
            let parts = 1 + rng.below(8) as usize;
            let mut pieces = vec![Dist::default(); parts];
            for value in &values {
                pieces[rng.below(parts as u64) as usize].push(*value);
            }
            let mut merged = Dist::default();
            for piece in pieces {
                // Every piece passes through the stored form, as rollup rows do.
                merged.merge(&Dist::from_parts(piece.parts()).expect("round trip"));
            }
            let summary = merged.summary();
            assert_eq!(summary["count"], n);
            let min = values.iter().copied().fold(f64::INFINITY, f64::min);
            let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
            assert_eq!(summary["min"], min);
            assert_eq!(summary["max"], max);
            let mean = values.iter().sum::<f64>() / n as f64;
            assert!(relative(summary["mean"].as_f64().expect("mean"), mean) < 1e-12);
            for (field, p) in [("p10", 0.1), ("median", 0.5), ("p90", 0.9), ("p95", 0.95)] {
                let error = relative(
                    summary[field].as_f64().expect("quantile"),
                    exact(&values, p),
                );
                worst = worst.max(error);
                assert!(error <= ALPHA + 1e-9, "seed {seed} {field}: {error}");
            }
        }
        assert!(worst > 0.0, "the property test must exercise approximation");
    }

    /// Merging is order independent and equals adding every value to one histogram.
    #[test]
    fn merge_is_exact() {
        let mut rng = Rng(7);
        let values: Vec<f64> = (0..500).map(|_| draw(&mut rng, 1)).collect();
        let mut whole = Histogram::default();
        values.iter().for_each(|value| whole.add(*value));
        let (mut left, mut right) = (Histogram::default(), Histogram::default());
        for (position, value) in values.iter().enumerate() {
            if position % 3 == 0 {
                left.add(*value);
            } else {
                right.add(*value);
            }
        }
        let mut forward = left.clone();
        forward.merge(&right);
        right.merge(&left);
        assert_eq!(forward, whole);
        assert_eq!(right, whole);
    }

    /// The encoding is canonical, compact and rejects malformed input.
    #[test]
    fn encoding_round_trip_and_rejection() {
        let mut histogram = Histogram::default();
        for value in [0.0, 0.5, 1.0, 120.0, 121.0, 5000.0, 1e-9, 1e12] {
            histogram.add(value);
        }
        let bytes = histogram.encode();
        assert_eq!(Histogram::decode(&bytes).expect("decode"), histogram);
        assert_eq!(
            Histogram::decode(&Histogram::default().encode()).expect("empty"),
            Histogram::default()
        );
        for bad in [
            &[][..],
            &[2, 0, 0],
            &[1, 0, 1, 2],
            &[1, 0, 1, 2, 0],
            &[1, 0, 0, 0],
            &[1, 0, 2, 2, 1, 0, 1],
            &[
                1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0,
            ],
        ] {
            assert!(Histogram::decode(bad).is_err(), "{bad:?}");
        }
        // Count mismatch between the column and the histogram is corruption.
        let mut dist = Dist::default();
        dist.push(3.0);
        let (_, sum, min, max, blob) = dist.parts();
        assert!(Dist::from_parts((2, sum, min, max, blob)).is_err());
    }
}
