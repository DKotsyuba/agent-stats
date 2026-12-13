# Delivery, release, and development

## Platform support and limits

- **Linux (`x86_64-unknown-linux-gnu`)**: Qualified release target (`family.toml`: `qualification = "verified"`, tested on Ubuntu 24.04 x86_64). Supported for `install.sh`, `agent-stats serve`, systemd units, Unix socket peer-UID auth, CLI, and stdio MCP.
- **macOS (`aarch64-apple-darwin`)**: Candidate target in `family.toml`, not host-qualified and untested on native macOS. The systemd units and `/run/agent-stats/read.sock` paths in `scripts/systemd/` are Linux-specific.
- **Non-Unix**: `serve`, `stats`, `series`, `status`, `rate`, `ratings`, `task-stats`, `task-list`, and `quota-calibration` are gated behind `#[cfg(unix)]`.

## CLI commands

Read and write commands default to `/run/agent-stats/read.sock` and accept `--socket`:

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
agent-stats mcp
agent-stats doctor --json
```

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

Product source is in `src/`, the authoritative tool registry in `src/tools/mod.rs`, tool text templates in `assets/mcp/tools/`, and the exported discovery snapshot in `schemas/tools.json`. `cargo xtask contract update` is an explicit reviewed snapshot change. Generated tool stubs do not perform effects or return fake success; finish their contract and tests.

`Cargo.lock` must be reviewed and committed.

For a short edit loop, fetch locked dependencies once, run formatting directly, then check the changed crate or run its relevant test target:

```bash
cargo fmt --all --check
cargo check --frozen -p agent-stats --all-targets --all-features
cargo nextest run --frozen -p agent-stats --all-features -E 'test(/^protocol::/)'
```

Finish a coherent change with `cargo xtask check` (requires `cargo-nextest`) and its applicable protocol/presentation/delivery checks before a PR. Changes to embedded templates or other compile-time assets require the same checks as code. Optimized packaging belongs to delivery, not every edit iteration.

## Local delivery and rollback

Commit your source first. No remote repository is required to build a local package:

```bash
cargo xtask package
cargo xtask package verify dist/agent-stats-<version>-<target>
```

The bundle executable accepts `self-install --bundle PATH --home ABS_PATH --bin-dir ABS_PATH`. Create the bin directory explicitly. Installation preserves immutable versions, never restarts services, and does not edit MCP host configuration. `releases use VERSION` verifies and selects a retained compatible version. The bundle must name this product and the target the running binary was built for. `cargo xtask test delivery` runs the consumer-owned delivery tests.

Existing installations laid out by the earlier installer keep upgrading and rolling back. Their stricter preconditions and recovery steps:

- `home`, `home/standalone`, and `home/standalone/releases` must be owned by the installer and have exactly mode `0700`. After stopping other installers, run `chmod 700` on a directory that differs.
- `standalone/install.lock` must be a regular file readable and writable by the installer (`0644` from the old installer is accepted). A missing lock blocks install and rollback; once no installer can hold the old lock, create it exclusively: `set -C; umask 077; : > home/standalone/install.lock`.
- A missing `standalone/current` blocks rollback and every upgrade of a non-empty release list. Restore it from deployment records (`ln -sfn releases/VERSION home/standalone/current`) after confirming that release's product, target, and schema.
- A retained executable must keep owner read and execute bits; `self-install` writes new ones as exactly `0755`.

Binary rollback preserves the service database and credentials. The installer preserves user data. The service expires raw samples and hourly rollups after 30 days and daily rollups after 400 days. Task records and ratings are folded into daily aggregates after 30 days, which are kept 400 days; quota polls are kept 30 days and quota cycles 400 days. Rollups are built from raw samples when `0.4.0` first starts; a later downgrade and re-upgrade needs the `meta` row `rollup_definition` deleted so they are rebuilt.

## CI and release workflow

CI runs the native check and package jobs on Ubuntu 24.04 x86-64. CI restores Cargo dependency builds and a versioned `cargo-deny` tool cache. Successful `main` check jobs warm the check cache; an independent `main`-only package job warms optimized package dependencies without uploading or publishing a release. PRs use the check cache without the package producer. Release jobs restore both workloads without writing competing cache snapshots. Cache misses run the normal commands, and the gate still runs on cache hits. Release packages and their integrity/acceptance evidence remain separate artifacts.

The release source check and exact payload build run in parallel. Publication waits for both to succeed, preserves environment approval, and tests the downloaded payload's exact bytes. Packaging does not enable release publication or establish native host qualification.

The release workflow targets `x86_64-unknown-linux-gnu` on Ubuntu 24.04 and checks `release.enabled` and the qualification settings in `family.toml`. Version preparation is `cargo xtask release prepare VERSION --apply`; inspect and commit the changes, then create and push an annotated tag yourself. Publishing tests the exact shipped executable.

## Template updates

`cargo xtask template diff --from /trusted/template/checkout` compares original managed bytes, local changes, and the next template. `template upgrade --dry-run` writes nothing. Apply the reviewed plan through Git; conflicting local changes and Cargo dependencies need review. The build has no live dependency on the private template repository.
