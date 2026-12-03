//! Owner-maintained API list prices (`prices.toml`, docs/task-records.md §10) and read-time cost.
use super::{Counters, normalize::label, task::Record};
use serde::Deserialize;
use std::{
    collections::HashMap,
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime},
};

/// Largest accepted prices file.
const MAX_BYTES: u64 = 64 * 1024;
/// A changed file is noticed at most this often.
const RECHECK: Duration = Duration::from_secs(10);

/// USD per 1,000,000 tokens of each kind; an absent cache price means unpriced.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Price {
    input: f64,
    output: f64,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
}

/// One validated price table, keyed by exact model and optional provider.
#[derive(Debug, Default)]
pub(super) struct Table {
    entries: HashMap<(String, Option<String>), Price>,
}

/// File format version 1.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File1 {
    version: u32,
    #[serde(default)]
    model: Vec<Entry>,
}

/// One `[[model]]` entry.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    model: String,
    provider: Option<String>,
    input: f64,
    output: f64,
    cache_read: Option<f64>,
    cache_write: Option<f64>,
}

impl Table {
    /// Parse and validate a whole file; any violation rejects it.
    pub(super) fn parse(text: &str) -> Option<Self> {
        let file: File1 = toml::from_str(text).ok()?;
        if file.version != 1 {
            return None;
        }
        let price = |value: f64| value.is_finite() && value >= 0.0;
        let mut entries = HashMap::new();
        for entry in file.model {
            if !label(&entry.model)
                || entry.provider.as_deref().is_some_and(|value| !label(value))
                || !price(entry.input)
                || !price(entry.output)
                || !entry.cache_read.is_none_or(price)
                || !entry.cache_write.is_none_or(price)
            {
                return None;
            }
            let value = Price {
                input: entry.input,
                output: entry.output,
                cache_read: entry.cache_read,
                cache_write: entry.cache_write,
            };
            if entries
                .insert((entry.model, entry.provider), value)
                .is_some()
            {
                return None;
            }
        }
        Some(Self { entries })
    }

    /// Number of price entries.
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    /// Cost of one record in USD, or `None` when it is unpriced or a priced input is unknown.
    pub(super) fn cost(&self, record: &Record) -> Option<f64> {
        let price = record
            .provider
            .as_ref()
            .and_then(|provider| {
                self.entries
                    .get(&(record.model.clone(), Some(provider.clone())))
            })
            .or_else(|| self.entries.get(&(record.model.clone(), None)))?;
        let kinds = [
            (record.input_tokens?, Some(price.input)),
            (record.output_tokens?, Some(price.output)),
            (record.cache_read_tokens.unwrap_or(0), price.cache_read),
            (record.cache_write_tokens.unwrap_or(0), price.cache_write),
        ];
        let mut total = 0.0;
        for (tokens, price) in kinds {
            if tokens > 0 {
                total += tokens as f64 * price?;
            }
        }
        Some(total / 1_000_000.0)
    }
}

/// Last observed file identity and the table it produced.
#[derive(Default)]
struct State {
    table: Option<Arc<Table>>,
    stamp: Option<(u64, SystemTime)>,
    checked: Option<Instant>,
}

/// The configured prices file with change detection; shared by readers and the writer.
pub(super) struct Prices {
    path: PathBuf,
    state: Mutex<State>,
}

impl Prices {
    /// Read the file at start; an absent file means no prices.
    pub(super) fn load(path: &Path, counters: &Counters) -> Self {
        let prices = Self {
            path: path.into(),
            state: Mutex::default(),
        };
        prices.refresh(counters, true);
        prices
    }

    /// The current table, re-reading the file when its size or mtime changed, at most every 10 s.
    pub(super) fn current(&self, counters: &Counters) -> Option<Arc<Table>> {
        self.refresh(counters, false)
    }

    /// Re-check the file if due. An invalid file keeps the previous table and counts once per change.
    fn refresh(&self, counters: &Counters, force: bool) -> Option<Arc<Table>> {
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        if !force && state.checked.is_some_and(|at| at.elapsed() < RECHECK) {
            return state.table.clone();
        }
        state.checked = Some(Instant::now());
        let stamp = std::fs::metadata(&self.path)
            .ok()
            .filter(std::fs::Metadata::is_file)
            .map(|meta| {
                (
                    meta.len(),
                    meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                )
            });
        if stamp == state.stamp && !force {
            return state.table.clone();
        }
        state.stamp = stamp;
        if stamp.is_none() {
            state.table = None;
            return None;
        }
        match read(&self.path).as_deref().and_then(Table::parse) {
            Some(table) => state.table = Some(Arc::new(table)),
            None => counters.prices_invalid.add(1),
        }
        state.table.clone()
    }
}

/// Read a bounded UTF-8 file.
fn read(path: &Path) -> Option<String> {
    let mut text = String::new();
    File::open(path)
        .ok()?
        .take(MAX_BYTES + 1)
        .read_to_string(&mut text)
        .ok()?;
    (text.len() as u64 <= MAX_BYTES).then_some(text)
}

#[cfg(test)]
#[allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
mod tests {
    use super::*;
    use crate::stats::task::tests::record;
    use serde_json::{Value, json};

    const FILE: &str = r#"
version = 1
[[model]]
model = "glm-5.4"
input = 1.0
output = 3
cache_read = 0.2

[[model]]
model = "glm-5.4"
provider = "zai"
input = 2.0
output = 4.0
cache_read = 0.5
cache_write = 1.0
"#;

    /// Validation rejects every documented violation.
    #[test]
    fn validation() {
        assert_eq!(Table::parse(FILE).expect("valid").len(), 2);
        assert_eq!(Table::parse("version = 1").expect("empty").len(), 0);
        let example = include_str!("../../examples/prices.toml");
        assert_eq!(Table::parse(example).expect("shipped example").len(), 2);
        for bad in [
            "version = 2",
            "version = 1\nother = 1",
            "version = 1\n[[model]]\nmodel = \"m\"\ninput = 1.0",
            "version = 1\n[[model]]\nmodel = \"m\"\ninput = -1.0\noutput = 1.0",
            "version = 1\n[[model]]\nmodel = \"m\"\ninput = nan\noutput = 1.0",
            "version = 1\n[[model]]\nmodel = \"a b\"\ninput = 1.0\noutput = 1.0",
            "version = 1\n[[model]]\nmodel = \"m\"\ninput = 1.0\noutput = 1.0\nextra = 1",
            "version = 1\n[[model]]\nmodel = \"m\"\ninput = 1.0\noutput = 1.0\n[[model]]\nmodel = \"m\"\ninput = 2.0\noutput = 1.0",
        ] {
            assert!(Table::parse(bad).is_none(), "{bad}");
        }
    }

    /// A provider entry wins; null caches contribute zero; an unpriced positive kind is null.
    #[test]
    fn lookup_and_cost() {
        let table = Table::parse(FILE).expect("valid");
        let tokens = |r: &mut Value| {
            r["input_tokens"] = json!(1_000_000);
            r["output_tokens"] = json!(2_000_000);
            r["cache_read_tokens"] = json!(1_000_000);
            r["cache_write_tokens"] = json!(1_000_000);
        };
        // Provider `zai` matches the provider entry: 2 + 8 + 0.5 + 1.
        assert_eq!(table.cost(&record(1, tokens)), Some(11.5));
        // Another provider falls back to the provider-less entry, which has no cache_write price.
        let other = record(1, |r| {
            tokens(r);
            r["provider"] = json!("other");
        });
        assert_eq!(table.cost(&other), None);
        let no_write = record(1, |r| {
            tokens(r);
            r["provider"] = Value::Null;
            r["cache_write_tokens"] = json!(0);
        });
        assert_eq!(table.cost(&no_write), Some(1.0 + 6.0 + 0.2));
        let null_caches = record(1, |r| {
            tokens(r);
            r["provider"] = Value::Null;
            r["cache_read_tokens"] = Value::Null;
            r["cache_write_tokens"] = Value::Null;
        });
        assert_eq!(table.cost(&null_caches), Some(7.0));
        assert_eq!(
            table.cost(&record(1, |r| r["input_tokens"] = Value::Null)),
            None
        );
        assert_eq!(
            table.cost(&record(1, |r| r["model"] = json!("unpriced"))),
            None
        );
    }

    /// An invalid file keeps the previous table and counts once; removal clears it.
    #[test]
    fn reload_keeps_last_valid() {
        let dir = tempfile::tempdir().expect("temp directory");
        let path = dir.path().join("prices.toml");
        let counters = Counters::default();
        let prices = Prices::load(&path, &counters);
        assert!(prices.current(&counters).is_none());
        std::fs::write(&path, FILE).expect("write");
        assert_eq!(prices.refresh(&counters, true).expect("loaded").len(), 2);
        std::fs::write(&path, "version = 3\n# longer file").expect("write");
        assert_eq!(prices.refresh(&counters, true).expect("kept").len(), 2);
        assert_eq!(counters.prices_invalid.get(), 1);
        // Within 10 s an unforced read does not even look at the file.
        std::fs::remove_file(&path).expect("remove");
        assert!(prices.current(&counters).is_some());
        assert!(prices.refresh(&counters, true).is_none());
        std::fs::write(&path, "x".repeat(MAX_BYTES as usize + 1)).expect("write");
        assert!(prices.refresh(&counters, true).is_none());
        assert_eq!(counters.prices_invalid.get(), 2);
    }
}
