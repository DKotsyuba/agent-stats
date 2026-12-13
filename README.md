# Agent Stats

Which coding agent actually gets the work right, and how long do you wait for its first response? Agent Stats answers both questions from your own local runs. It tracks model speed, response latency, orchestrator ratings, and delegated task outcomes in a private local database so you can compare models on real work instead of benchmarks.

## What you can do

- **Compare model speed and wait time**: See how fast each model generates output and how long you wait for the first token across Claude Code and Codex, without storing prompts or responses.
- **Track which models deliver**: Record whether delegated tasks were accepted on the first try, needed fix rounds, or were rejected, and spot recurring failure reasons.
- **Measure task cost and quota use**: Compare completion rates, time spent, estimated API or subscription cost, and quota consumption across models and difficulty tiers.
- **Keep a full year of trends**: Store 30 days of detailed local history and 400 days of daily summaries in one bounded database.

## Quick start

**Prerequisites:** Linux `x86_64` (qualified release target; macOS `aarch64` is an untested candidate target), `curl`, and `bash`.

Install release `0.5.3` on Linux:

```bash
curl -fsSL https://github.com/DKotsyuba/agent-stats/releases/download/v0.5.3/install.sh | bash -s -- --version 0.5.3
```

Verify the installed binary without starting a service or changing any state:

```bash
$HOME/.local/bin/agent-stats doctor --json
```

Expected result: exits with status `0` and reports `local_ready: true`, `release_qualification: "verified"`, and `version: "0.5.3"`.

Next, set up the local service and connect Claude Code or Codex in [Installation and exporter setup](docs/install.md), then run `agent-stats status` and `agent-stats stats --window 24h`.

## How it fits

Agent Stats sits alongside your coding-agent tools on the same machine:

- **Claude Code and Codex** send timing and token telemetry to the local Agent Stats service.
- **Agent Run** reports completed delegated tasks so Stats can track outcomes, rework, and cost.
- **Agent Quota** optionally provides quota snapshots and plan prices to estimate per-task quota share and subscription cost.
- **Agent Hub, the CLI, and MCP clients** query the same local service to compare models before delegating work.

Example — compare 7-day model speed and 30-day delegated task outcomes:

```bash
agent-stats stats --window 7d --group-by provider+model
agent-stats task-stats --window 30d --group-by model+tier
```

## Documentation

- [Documentation index](docs/index.md) — full map of guides, contracts, and tool references
- [Installation and exporter setup](docs/install.md) — Linux service setup, Claude Code and Codex configuration, and macOS limits
- [Architecture and socket protocol](docs/architecture.md) — ingest, rollups, Unix socket protocol v1, ratings, and task records
- [Task records v1 contract](docs/task-records.md) — schema, unit outcomes, cost, and quota calibration
- [Delivery, release, and development](docs/delivery.md) — CLI reference, local builds, packaging, rollback, and CI
- [MCP response standard](docs/MCP_RESPONSE_STANDARD.md) — text rendering and error rules
- [Agent instructions](AGENTS.md) — repository map, checks, and constraints for coding agents
