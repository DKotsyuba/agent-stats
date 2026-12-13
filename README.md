# agent-stats

Agent Stats records per-model Claude Code and Codex performance via authenticated
loopback OTLP/HTTP. It keeps 30 days of raw samples and hourly rollups and 400 days
of daily rollups in private SQLite, and serves speed and time-to-first-token
aggregates over a peer-UID-authorized Unix socket.
Orchestrators can also rate delegated results; ratings are kept 30 days in full
and as daily aggregates for 400 days, and `model_stats` reports acceptance rates
beside speed. Agent Run pushes one task record per delegated execution; Stats
derives task units, outcomes, cost and an estimated quota % per task from them
([task records v1](docs/task-records.md)).
Speed aggregates that include estimated Codex durations carry the
`speed_estimated` flag.

## Run and read

```bash
agent-stats serve --config /etc/agent-stats/agent-stats.toml
agent-stats status
agent-stats stats --window 7d --group-by provider+model
agent-stats series --model claude-haiku-5-5 --bucket hour --window 24h
agent-stats rate --agent-id RUN_ID --model claude-sonnet-5-5 --tier C --verdict accepted
agent-stats ratings --model claude-sonnet-5-5 --limit 20
agent-stats task-stats --window 30d --group-by model+tier
agent-stats task-list --model glm-5.4 --limit 20
agent-stats quota-calibration
```

The read commands default to `/run/agent-stats/read.sock` and accept `--socket`.
See [installation and exporter setup](docs/install.md) and the [Hub socket
contract](docs/architecture.md#hub-socket-protocol-v1). The bundled stdio
MCP endpoint runs as `agent-stats mcp` and reads the same private socket.

| Tool | Effect | Purpose |
|---|---|---|
| [`model_stats`](docs/tools/model_stats.md) | Read | Compare rolling model speed, TTFT, call counts and acceptance ratings. |
| [`rate_result`](docs/tools/rate_result.md) | Write | Rate a delegated result; a later rating of the same Run id replaces the earlier one. |
| [`ratings`](docs/tools/ratings.md) | Read | List recent ratings, newest first, one bounded page at a time. |
| [`task_stats`](docs/tools/task_stats.md) | Read | Compare delegated task outcomes, success, time, cost and estimated quota % per model. |
| [`task_list`](docs/tools/task_list.md) | Read | List recent Run task records with their unit outcome, newest first. |
| `get_status` | Read | Report frontend identity and release qualification. |

## Enable Codex

Add the OTLP log exporter to your Codex configuration and replace `<token>`
with the Agent Stats ingest token.

```toml
[otel]
exporter = { otlp-http = { endpoint = "http://127.0.0.1:4318/v1/logs", protocol = "json", headers = { "x-stats-token" = "<token>" } } }
log_user_prompt = false
```

Use `agent-stats stats --group-by harness+model` to see Codex and Claude Code
in separate groups. See [Codex configuration and verification](docs/install.md#enable-codex).

## Development

```bash
cargo fetch --locked
cargo xtask check
cargo xtask add-tool NAME --effect read --response page
cargo xtask test protocol
cargo xtask test presentation
cargo xtask test delivery
cargo run --locked -- doctor --json
cargo run --locked -- mcp
```

Product source is in src/, the authoritative tool registry in src/tools/mod.rs,
tool text templates in assets/mcp/tools/, and the exported discovery snapshot
in schemas/tools.json. `cargo xtask contract update` is an explicit reviewed
snapshot change. Generated tool stubs do not perform effects or return fake
success; finish their contract and tests.

Cargo.lock must be reviewed and committed.

For a short edit loop, fetch the locked dependencies once, run formatting
directly, then check the changed crate or run its relevant test target:

```bash
cargo fmt --all --check
cargo check --frozen -p agent-stats --all-targets --all-features
cargo nextest run --frozen -p agent-stats --all-features -E 'test(/^protocol::/)'
```

Select the changed workspace crate and test filter as appropriate. These focused
commands give early feedback; finish a coherent change with `cargo xtask check` (requires cargo-nextest)
and its applicable protocol/presentation/delivery checks before a PR. Changes to
embedded templates or other compile-time assets require the same checks as code.
Optimized packaging belongs to delivery, not every edit iteration.

## Local delivery

Commit your source first. No remote repository is required to build a local package.

```bash
cargo xtask package
cargo xtask package verify dist/agent-stats-0.1.0-aarch64-apple-darwin
```

The bundle executable accepts `self-install --bundle PATH --home ABS_PATH --bin-dir ABS_PATH`.
Create the bin directory explicitly. Installation preserves immutable versions, never restarts
services and does not edit MCP host configuration. `releases use VERSION` verifies and selects
a retained compatible version. The bundle must name this product and the target the running
binary was built for. `cargo xtask test delivery` runs the consumer-owned delivery tests.
Existing installations laid out by the earlier installer keep upgrading and rolling back. Their
stricter preconditions and the recovery steps:
- `home`, `home/standalone` and `home/standalone/releases` must be owned by the installer and have
  exactly mode 0700. After stopping other installers, run `chmod 700` on a directory that differs.
- `standalone/install.lock` must be a regular file readable and writable by the installer (0644
  from the old installer is accepted). A missing lock blocks install and rollback; once no
  installer can hold the old lock, create it exclusively: `set -C; umask 077; : > home/standalone/install.lock`.
- A missing `standalone/current` blocks rollback and every upgrade of a non-empty release list.
  Restore it from deployment records (`ln -sfn releases/VERSION home/standalone/current`) after
  confirming that release's product, target and schema.
- A retained executable must keep owner read and execute bits; `self-install` writes new ones as exactly 0755.
Binary rollback preserves the service database and credentials. The installer preserves user data. The service expires raw samples and hourly rollups after 30 days, daily rollups after 400 days. Task records and ratings are folded into daily aggregates after 30 days, which are kept 400 days; quota polls are kept 30 days and quota cycles 400 days. Rollups are built from the raw samples when 0.4.0 first starts; a later downgrade and re-upgrade needs the `meta` row `rollup_definition` deleted so they are rebuilt.

CI runs the native check and package jobs on Ubuntu 24.04 x86-64.
CI restores Cargo dependency builds and a versioned cargo-deny tool cache. Successful
main check jobs warm the check cache; an independent main-only package job warms
optimized package dependencies without uploading or publishing a release. This
adds an optimized build to main CI, which runs alongside checks and costs extra
compute on cold inputs. PRs use the check cache without the package producer.
Release jobs restore both workloads without writing competing cache snapshots.
Cache misses run the normal commands. The gate still
runs on cache hits: workspaces without features need one all-features Clippy/test
pass; workspaces with features retain default and all-features passes. Platform,
compiler, dependency and build-setting changes invalidate the relevant cache.
Release packages and their integrity/acceptance evidence remain separate artifacts.

The release source check and exact payload build run in parallel. Publication
waits for both to succeed, then preserves environment approval and tests the
downloaded payload's exact bytes. Packaging does not enable release publication
or establish native host qualification.

The release workflow targets `x86_64-unknown-linux-gnu` on Ubuntu 24.04 and checks
`release.enabled` and the qualification settings in `family.toml`. The host
qualification is based on the Linux gates and installed 0.5.2 candidate built from
`c04749eeb4b00445b42f025f43911c11a7b79785` (binary SHA-256
`9694a64c632e9bf08b3b972467b293c945172cf933ac7cb85c843da636621fa1`).
Version preparation is `cargo xtask release prepare VERSION --apply`; inspect/commit the changes,
then create and push an annotated tag yourself. Publishing tests the exact shipped executable.

## Template updates

`cargo xtask template diff --from /trusted/template/checkout` compares original managed bytes,
local changes and the next template. `template upgrade --dry-run` writes nothing.
Apply the reviewed plan through Git; conflicting local changes and Cargo dependencies need review.
The build has no live dependency on the private template repository.
