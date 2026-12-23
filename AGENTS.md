# agent-stats — agent instructions

`rust-minijinja-v1` response profile. Read `docs/MCP_RESPONSE_STANDARD.md`; `docs/architecture.md` is the behavior truth source and `docs/task-records.md` is the normative task-record v1 contract.

## Repository map

- **Workspace crates** (`Cargo.toml`, Rust 2024, resolver 3, pinned toolchain in `rust-toolchain.toml`):
  - `.` (`agent-stats`): resident telemetry service, Unix-socket server/client, CLI, and stdio MCP server.
  - `xtask`: repository automation (`check`, `test`, `add-tool`, `contract`, `package`, `release`, `template`).
- **Entry points and key modules**:
  - `src/main.rs`: CLI (`serve`, `stats`, `series`, `status`, `rate`, `ratings`, `task-stats`, `task-list`, `quota-calibration`, `mcp`, `doctor`, `contract`, `self-install`, `releases`) and MCP `ServerHandler`.
  - `src/tools/mod.rs`: authoritative MCP tool registry (`model_stats`, `rate_result`, `ratings`, `task_stats`, `task_list`, `get_status`).
  - `src/response.rs` and `assets/mcp/tools/*.txt.j2`: strict embedded MiniJinja templates for MCP text responses.
  - `src/stats/`: service implementation (`http.rs` OTLP ingest, `normalize.rs` / `codex.rs` normalizers, `store.rs` / `rollup.rs` / `histogram.rs` SQLite storage, `socket.rs` / `api.rs` Unix socket protocol v1, `task.rs` / `taskstore.rs` / `taskread.rs` / `fold.rs` task records, `prices.rs` API prices, `quota.rs` Agent Quota calibration, `config.rs` TOML config).
- **Schemas and examples**:
  - `schemas/tools.json`: exported MCP tool discovery snapshot.
  - `schemas/task-record.v1.json`: JSON Schema for Run task records v1.
  - `examples/agent-stats.toml`, `examples/prices.toml`: reference service and price configs.
- **Scripts and deployment**:
  - `install.sh`: Linux release installer.
  - `scripts/systemd/`: `agent-stats.service`, `agent-stats-prices.service`, `agent-stats-prices.timer`.
  - `scripts/prices/openrouter-prices.py`: optional OpenRouter price-list refresher.
  - `scripts/wait-release.sh`: release helper.
- **Tests**:
  - `tests/it/main.rs`: single integration-test binary; add each new `tests/*.rs` as a module here (`tests/stats.rs`, `tests/protocol.rs`, `tests/delivery.rs`).
- **Family metadata**:
  - `family.toml`: product identity, profiles (`process = "resident"`, `state = "local"`, `transports = ["stdio"]`), protocol revisions, candidate/qualified targets, and release settings.
  - `.family/`: template origin and baseline files managed by `cargo xtask template`. Leave `.family/` untouched unless running a reviewed template upgrade.

## Single workflow and checks

- `cargo xtask check` is the full non-mutating gate (requires `cargo-nextest`; set `XTASK_TEST_TMPFS=0` to keep test temporaries off tmpfs). Its `standard check` step also runs `xtask/check-bridge-only.sh`, which refuses tracked code that writes text into an agent session without Agent Bridge; reviewed exceptions live in `bridge-only.allow`.
- Inner loop: `cargo fmt --all --check`, `cargo check --frozen -p agent-stats --all-targets --all-features`, `cargo nextest run --frozen -p agent-stats --all-features -E 'test(<filter>)'`.
- Targeted suites: `cargo xtask test protocol`, `cargo xtask test presentation`, `cargo xtask test delivery`.
- Add a typed tool skeleton: `cargo xtask add-tool NAME --effect read --response entity|page|ack`.
- Definitions live in `src/tools/mod.rs`; `schemas/tools.json` is an exported snapshot. `cargo xtask contract update` is explicit.
- Generated stubs remain unimplemented and release-blocking until their behavior and tests are reviewed.

## Invariants

- Rust 2024, resolver 3, pinned toolchain, committed `Cargo.lock`, `publish = false`, shared workspace lints (`unwrap_used`, `expect_used`, `print_stdout`, `todo`, `unimplemented`, `dbg_macro` denied).
- No Python/Node development dependencies in the build/test workflow (`scripts/prices/openrouter-prices.py` is an optional runtime helper). No daemon/database without a product requirement.
- Normal MCP text uses strict embedded MiniJinja over small typed views. No raw JSON dumping.
- Preserve execution outcome, exact identifiers, pagination, and recovery even when rendering fails.
- `stdout` of `mcp` is protocol-only. Secrets never enter responses or diagnostics.

## Delivery, updates, and runbooks

- Runbooks: `docs/install.md` (Linux systemd + OTLP exporter setup) and `docs/delivery.md` (packaging, rollback recovery, CI/release, template updates).
- Delivery profile is `single-binary-v1` (service profile is `resident` + `local` state in `family.toml`). Other profiles need explicit design.
- Package locally only after committing source. `cargo xtask release prepare` defaults to preview and never pushes.
- The publisher checks qualification, tag/source/run identity, `cargo-deny`, no stubs, and the actual payload.
- Never flip qualification to make a pipeline green. No pruning, service restart, or host registration is implicit.
- Template updates are dry-run three-way plans. Resolve conflicts through normal Git review.
- Do not claim native/host tests passed without evidence from those runs.
