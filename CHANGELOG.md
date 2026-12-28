# Changelog

## Unreleased

- `cargo xtask standard check` now runs `xtask/check-bridge-only.sh`, which
  refuses tracked code that writes text into an agent session without Agent
  Bridge.
- Rust 1.101.0 builds and checks the project. New dependency releases are resolved only
  after they are a week old. Unused dependencies fail the lint check. Release
  binaries no longer contain build machine paths.
- `openrouter-prices.py` prices Claude Opus 5.6, Claude Sonnet 5.6 and GPT-6.3
  Astra by default. Superseded models stay, because cost is computed at read
  time also for earlier records.

## 0.5.3

### Fixed

- Install the Linux x86-64 binary with the public bootstrap script and verify its checksums with either sha256sum or shasum.

## 0.5.2

### Added

- `scripts/prices/openrouter-prices.py` with a daily `agent-stats-prices` timer: refreshes `prices.toml` from the public OpenRouter price list (record model ids mapped by vendor prefix; a failed fetch keeps the previous file).
- Subscription cost (`task_stats`): when Agent Quota 0.5.0 carries an owner-entered `plan`
  (`price_usd`, `period`) on an account of `pace_snapshot`, the poll stores the latest plan per
  account in `quota_plans`. Each group adds `subscription_cost_usd` (`count`, `mean`, `p10`, `p50`,
  `p90`), `subscription_basis` (`window`, `period_seconds`, `cycles`) and `plan_priced`: the task's
  estimated quota share of its longest calibrated window of at least a week, priced as that share
  of the plan (`7/30.44` of a monthly plan for a 7-day window). They are null without a plan, a
  calibration or prices, and beyond the 30-day stored records.
- `quota_calibration` adds per key `plan_price_usd`, `plan_period`, `api_value_per_subscription_usd`
  and `api_value_cycles` (API dollars of the well-covered finished cycles per consumed quota
  fraction, divided by the window's plan price) and a `plans` list.

### Fixed

- Refresh subscription prices from Agent Quota's authoritative plan list. Clearing a plan removes
  its cached price, and price changes no longer depend on usable quota windows.

### Changed

- Skip recalibration when repeated quota observations add no data and no other inputs changed.
- MCP text presentation now comes from the shared library `agent-mcp-presentation`
  (github.com/DKotsyuba/agent-mcp-libs, pinned by commit) instead of the private `crates/mcp-presentation` copy; rendered output is unchanged.
- Local delivery now comes from the shared library `agent-mcp-delivery` (same source, pinned by commit) instead of the private `crates/family-delivery` copy; `self-install` and `releases use` require a bundle for this product and the running binary's target, and a missing `install.lock` is no longer recreated (see README "Local delivery").
- `cargo xtask` takes workspace discovery, helper commands, managed-tree checks, test scratch
  and release text helpers from the shared library `agent-mcp-xtask` (same source, pinned by
  commit). Commands and their output are unchanged. Helper environment and test scratch follow
  the shared policy: non-`gh` helpers also drop the Actions token and command-file variables,
  and test scratch directories are named `xtask-<pid>-<pidns>-<hex>`; older
  `xtask-<pid>-<nanos>` directories are no longer swept.
- The service takes bounded file reads, the effective-UID lookup and the socket-parent
  directory check from the shared library `agent-mcp-fs` (same source, pinned by commit). The
  state-directory policy stays local because it keeps accepting special mode bits.

- The socket directory check now uses agent-mcp-fs and refuses a socket parent reached through a symlinked ancestor (for example macOS `/var` → `/private/var`); use the canonical path.

## 0.5.0

### Added

- Task records v1 ([contract](docs/task-records.md), [schema](schemas/task-record.v1.json)):
  the socket write `record_task` stores one Agent Run record per terminal execution. Exactly the
  UIDs in the new `task_writer_uids` setting may call it (empty by default, which disables it)
  and only they get a 64 KiB request frame. Records are validated strictly before queueing
  (`unsupported_record_version`, `invalid_record`, `invalid_time`, `invalid_consistency`) and
  upserted by `(agent_id, sequence)`: `inserted`, `updated`, `unchanged`, `stale`, `expired` or
  `revision_conflict`. `status` reports `task_record_versions: [1]`.
- `task_stats` and `task_list` (socket ops, CLI `task-stats` and `task-list`, MCP tools): task
  units and outcomes (outcome rules 1; `implicit_ok` apart from accepted, an `unknown` resume
  never a failure), success rate, time, token, call and cost distributions, work metrics and
  estimated quota % per task. Windows up to 30 days report exact percentiles; `90d` and `365d`
  add daily aggregates and report `log_buckets_1pct`.
- Task records are kept 30 days, then folded into `task_day` aggregates kept 400 days.
- Ratings derived from explicit Run verdicts (`source = run`) for the agent's latest unit with a
  current verdict; they never replace a `rate_result` rating (`source = explicit`).
- Optional owner-maintained `prices_file` (default `/etc/agent-stats/prices.toml`) for read-time
  cost with `priced` counts; `status` reports `prices_loaded` and `prices_entries`.
- Optional quota calibration: with `quota_socket` (and `quota_server_uid`) the service polls Agent
  Quota `pace_snapshot` every 5 minutes, finalizes reset cycles, calibrates k per quota key and
  period with the lower-dispersion driver (USD or model calls) and validates it leave-one-out.
  `quota_calibration` (socket op, CLI `quota-calibration`) reports it.
- Status counters add `tasks_inserted`, `tasks_updated`, `tasks_unchanged`, `tasks_stale`,
  `tasks_expired`, `tasks_invalid`, `denied_task_writes`, `tasks_folded`, `ratings_folded`,
  `prices_invalid`, `quota_polls`, `quota_poll_failures` and `quota_cycles_finalized`.

### Changed

- Ratings are kept in full for 30 days (was 90) and then folded into `rating_day` daily
  aggregates kept 400 days; `model_stats` adds them for `90d` and `365d`. On upgrade, existing
  ratings older than 30 days are folded by the expiry pass. `ratings` rows carry `source`, added
  to existing rows as `explicit` by an in-place migration.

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
