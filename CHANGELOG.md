# Changelog

## Unreleased

## 0.4.0

### Added

- Hourly and daily rollups per harness, provider, model and effort are written in the same
  transaction as each newly stored sample (duplicates never count; a failed batch leaves no
  partial rollup). Hourly rollups are kept 30 days like raw samples; daily rollups are kept
  400 days. On first start the service rebuilds rollups from the stored raw samples, one UTC
  day per transaction, before its listeners bind.
- `model_stats` and `model_series` add `window_start_unix_ns`, `percentile_method`
  (`log_buckets_1pct`) and a `p95` in every distribution. The socket and CLI accept `90d` and
  `365d` windows, served from daily rollups starting at the first whole UTC day; hourly series
  for them return `invalid_bucket`. The MCP tool keeps `24h`, `7d` and `30d`.
- Status counters add `rollup_upserts`, `rollup_backfill_days` and `pruned_rollups`.

### Changed

- Reads use hourly rollups for whole hours and raw samples only for the partial hours at the
  window ends, so 7d and 30d reads no longer fail with `query_too_large` at 100,000 samples.
  `count`, `min`, `max` and `mean` stay exact; p10, median, p90 and p95 are now within 1%
  relative of the exact value (mergeable log-bucket histograms) instead of exact.

## 0.3.0

### Added

- `rate_result` (MCP tool, socket method and `agent-stats rate`) records an orchestrator's
  rating of a delegated result: verdict, fix rounds, reason, tier, checks and a short note,
  keyed by Run id. A later rating of the same id replaces the earlier one. Writes are limited
  to the reader allowlist or the new explicit `rating_uids` setting; the ingest token is not
  involved. Ratings live in a new additive SQLite table and expire 90 days after their last change.
- `ratings` (MCP tool, socket method and `agent-stats ratings`) lists recent ratings, newest
  change first, in bounded cursor pages.
- `model_stats` reports acceptance per group: `rated`, `accepted`, `accepted_first_time`, rates,
  `mean_rounds` and top reasons, and its text appends `· accepted 18/22 (first try 14)`.
  The MCP tool also accepts `group_by` `model+effort`. Status counters add `ratings_recorded`
  and `denied_ratings`.

## 0.2.1

### Fixed

- Speed uses only answers of at least 100 output tokens whose generation takes at least a fifth
  of the request; one-burst bodies (unstreamed thinking, buffering gateways) and short answers
  dominated by the end-of-stream tail produced impossible minima and maxima.

## 0.2.0

Target version: 0.1.0.

### Changed

- Require at least 20 output tokens and 50 ms after the first token for speed
  aggregates. TTFT eligibility is unchanged.

- `cargo xtask check` follows the Rust gate standard: tests run under cargo-nextest (required; CI installs 0.9.149 from a checksum-verified archive) with every failure reported, doctests via `cargo test --doc`, and test temporaries in a fresh tmpfs directory (`XTASK_TEST_TMPFS=0` opts out). Integration tests build into one `it` binary: every `tests/*.rs` must be a module of `tests/it/main.rs`. Release acceptance runs `--test it <suite>::` filters and refuses a filter that selects no tests. The dev profile keeps line-table debug info only (`--profile debugging` for full).
- Run release checks and payload construction in parallel while keeping publication gated on both.
- Seed separate check/package dependency caches from main; document focused checks for local iteration.
- Reuse Cargo dependency builds and versioned cargo-deny tooling in CI and release jobs.
- Run Clippy/tests once for featureless workspaces; retain both default and all-features configurations when workspace features exist.

### Fixed

- Modern MCP 2026-07-28 tools/list includes a 60000 ms private cache lifetime; legacy catalog responses stay unchanged.
- Raw stdio regression tests cover modern/legacy tools/list and modern server/discover; supported protocol revisions are explicit.

### Added

- Add the read-only MCP `model_stats` tool with rolling model comparisons, exact
  model filtering and full structured aggregates. The MCP frontend checks the
  service version and requests a reconnect on mismatch.

- Ingest Codex OTLP logs with exact reported metrics and estimated durations for
  unambiguous WebSocket pairs. Add `speed_estimated` to stats and series metrics
  and `harness+model` to stats groupings.

- Add a loopback OTLP/HTTP JSON receiver for Claude Code model calls and a private
  30-day SQLite store with keyed request deduplication.
- Expose exact model aggregates, UTC series and service status through a
  peer-UID-authorized Unix socket and CLI.
- Provide a systemd unit, example configuration and Claude Code setup instructions.
- Initial agent-stats working set: the read-only `get_status` identity tool and
  the local development gate.

No published release is implied by the Cargo package version.
