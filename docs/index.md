# Documentation index

## Setup and operations

- [Installation and exporter setup](install.md) — Linux `install.sh` and systemd deployment, `prices.toml`, Agent Quota integration, Claude Code and Codex OTLP configuration, and macOS support limits.
- [Delivery, release, and development](delivery.md) — CLI reference, local development loop, single-binary packaging, rollback recovery, CI/release workflow, and template updates.

## Architecture and contracts

- [Architecture and Hub socket protocol v1](architecture.md) — OTLP/HTTP ingest, Claude Code and Codex normalization, SQLite rollups, Unix socket protocol, result ratings, and task records implementation.
- [Task records v1](task-records.md) — normative contract between Agent Run, Agent Stats, and Agent Hub (`schemas/task-record.v1.json`).
- [MCP response standard](MCP_RESPONSE_STANDARD.md) — `rust-minijinja-v1` text rendering, structured outputs, and error handling.
- [Family contract](FAMILY_CONTRACT.md) — shared family invariants for Rust MCP products.
- [Read-only observation](READ_ONLY_OBSERVATION.md) — companion guidance for machine/desktop consumers.

## MCP tools

All tools are served over stdio by `agent-stats mcp` and read `/run/agent-stats/read.sock` (override with `--socket`).

| Tool | Effect | Description |
| --- | --- | --- |
| [`model_stats`](tools/model_stats.md) | Read | Compare rolling model speed, TTFT, call counts, and acceptance ratings. |
| [`rate_result`](tools/rate_result.md) | Write | Record or replace an orchestrator rating for a delegated Run id. |
| [`ratings`](tools/ratings.md) | Read | List recent ratings, newest first, one bounded page at a time. |
| [`task_stats`](tools/task_stats.md) | Read | Compare delegated task outcomes, success rate, time, cost, and estimated quota % per model. |
| [`task_list`](tools/task_list.md) | Read | List recent Run task records with their unit outcome, newest first. |
| `get_status` | Read | Report MCP frontend identity and release qualification (no separate tool doc). |
