# Architecture

Agent Stats runs as a resident service with private SQLite state. A single
authenticated loopback HTTP/1 listener accepts OTLP/HTTP JSON at `POST /v1/logs`.
It verifies `x-stats-token` before reading the body. HTTP admission caps headers,
body bytes, records, concurrent requests, and queued write batches. A bounded
connection pool also limits idle or incomplete connections. At its hard
connection limit, excess connections are closed before parsing. Request
overload returns 429, size or record overflow 413, and unsupported content
type or encoding 415. Corrupt JSON returns 400 and bad authentication 401.

For Claude Code, the normalizer selects the `claude_code.api_request` event body name and
projects its allowlisted fields before passing rows to the writer. Model,
request ID and event timestamp are required. Invalid optional fields are
absent, so a call can count even when a metric is unavailable. Provider is
`anthropic` for an explicit standard endpoint, `custom` for a custom endpoint
with no matching configured label, or `unknown` with no valid endpoint flag.
The phase 0 sample includes only the boolean endpoint flag. A configured label
applies when a custom record also supplies `anthropic.base_url`. URLs and raw
request IDs never enter SQLite. Request IDs are HMAC-SHA-256 digests keyed
with a separate service secret. The harness and digest together deduplicate
retries, including across service restarts with the same key. Timestamps are
Unix nanoseconds. Future timestamps are invalid and timestamps older than
30 days are expired.

For Codex, the normalizer selects `codex.sse_event` records with
`event.kind=response.completed` and reads the model, effort, token counts,
TTFT and RFC 3339 event timestamp from allowlisted attributes. It uses
`codex` as the harness and `openai` as the provider. A keyed digest of
conversation ID, event timestamp and model deduplicates completions. The
raw conversation ID is discarded before the writer receives the event.
The writer tracks `codex.websocket_request` events in bounded memory for
up to 15 minutes. A completion has an estimated duration when one strictly
earlier request matches its model and conversation since the previous
completion. Ambiguous or missing pairs yield a null duration. The store
records `estimated` for Codex pairs and `exact` for Claude Code rows,
including rows migrated from the original schema.

The writer commits one batch atomically and responds with HTTP 200 only after
successful persistence or when the batch has no eligible records. Database
write errors, including disk full, return 503 and leave the writer available
for retries. A 256 MiB SQLite main-file page limit bounds retained data volume.
Expiry deletes up to 512 rows per table per pass, once per second when the writer has
capacity, and preserves the inclusive 30-day boundary. Reads enforce the
current rolling window regardless of the expiry pass. SQLite can reuse freed
pages while the file stays allocated.

## Rollups

The same transaction that stores a batch adds every newly inserted sample (a
duplicate never counts) to two rollup tables keyed by harness, provider, model and
effort (an empty string encodes a missing effort): `rollup_hour` per UTC hour and
`rollup_day` per UTC day. A failed batch, including disk full, leaves neither raw
rows nor rollups. A row holds the call count, sums of reported input, output,
cache read, cache creation and reasoning tokens, and for speed and TTFT the
eligible count, sum, minimum, maximum and a histogram; speed rows also count
eligible samples with estimated durations. Speed eligibility is evaluated once,
at insert.

Histograms use fixed log-scale buckets with 1% relative accuracy:
γ = 1.01/0.99, a positive value `v` falls in bucket `⌈log_γ v⌉` and the bucket's
representative `2γ^i/(γ+1)` is within 1% of every value in it; zero has its own
exact bucket. They are stored as a sparse BLOB (format byte, zero count, bucket
count, then zigzag index delta and count varints) and merge exactly by adding
counts, so hours, days and keys combine in any order.

Raw samples and hourly rollups are kept 30 days; the hour holding the boundary
is kept. Daily rollups are kept 400 days; the day holding that boundary is kept.
Before the listeners bind, the service rebuilds rollups from raw samples one UTC
day per transaction (deleting and rewriting that day, so an interrupted rebuild
repeats safely) unless the `meta` row `rollup_definition` matches the current
rules. Status counts the rebuilt days in `rollup_backfill_days`, rollup rows
written in `rollup_upserts` and expired rollup rows in `pruned_rollups`.

## Hub socket protocol v1

Connect to `/run/agent-stats/read.sock`. The service authorizes the kernel's peer
UID before reading the request. The service UID and additional configured UIDs
can read. Filesystem permissions also apply. Each connection accepts one
UTF-8 JSON request terminated by a newline (up to 4096 bytes including LF).
It returns one JSON line up to 1 MiB including LF and closes the connection.
Unauthorized peers are closed without a reply.

```json
{"version":1,"op":"model_stats","window":"24h","group_by":"model"}
{"version":1,"op":"model_series","model":"claude-haiku-5-5","bucket":"hour","window":"7d"}
{"version":1,"op":"status"}
```

Result ratings add `rate_result` and `ratings` (see [Result ratings](#result-ratings)).
Task records add `record_task`, `task_stats`, `task_list` and `quota_calibration`
(see [Task records](#task-records)).

- Success envelope `{"version":1,"ok":true,"data":{...}}`.
- Error envelope `{"version":1,"ok":false,"error":"query_too_large"}`.
  Bad frames or arguments, unsupported versions, reader saturation, timeout
  and storage failures use the same envelope with their own code.
- `model_stats` returns `window`, `group_by` and `groups`. Each group has a
  `key` with `model` and the requested additional dimension, and a `metrics`
  object. Windows are `24h`, `7d`, `30d`, `90d` and `365d`. Groupings are `model`,
  `provider+model`, `model+effort` and `harness+model`. Missing effort is JSON null.
  An optional `model` request field filters by exact identifier before aggregation.
- `model_series` returns `window`, `model`, `bucket` and ascending `buckets`,
  each with `start_unix_ns` as a decimal string and `metrics`. Buckets are
  UTC-aligned `hour` or `day`, with empty buckets included. The window may
  cover part of the first or last bucket. Hour buckets are refused with
  `invalid_bucket` for windows longer than 30 days.
- Both also return `window_start_unix_ns`, the inclusive start actually read, as
  a decimal string, and `percentile_method` `log_buckets_1pct`. A window up to
  30 days reads whole hours from `rollup_hour` and the partial hours at both ends
  from raw samples, so it starts exactly at `now − window`. A longer window
  reads `rollup_day` for days that ended before raw retention and starts at the
  first whole UTC day inside the window; its leading partial day has no stored
  detail.
- `status` returns `service_version`, `counters`, `last_sample_time_unix_ns` as a decimal
  string or null, `task_record_versions` (`[1]`), `prices_loaded` and `prices_entries`. Counters are process-local and distinguish rejection,
  dropped connections, invalid and ignored records, deduplication, commits,
  expiry, rollup writes and rebuilds, and write failures.

The shared `metrics` object contains the total call `count` and two
distributions, `speed_tokens_per_second` and `ttft_ms`. Each distribution
has its own eligible `count`, plus `mean`, `median`, `min`, `max`, `p10`,
`p90` and `p95` (all null when that distribution is empty). `count`, `min`,
`max` and `mean` are exact. Percentiles interpolate linearly between the
values at the ranks around `(n−1)p`, like the previous exact method; ranks 0
and n−1 use the exact extremes and other ranks the histogram bucket
representative clamped to them, so each percentile is within 1% relative of
the exact value. Raw samples read for partial hours go through the same
histograms. Speed is a
client-observed estimate of `output_tokens × 1000 / (duration_ms − ttft_ms)`
when output is at least 100 tokens, duration minus TTFT is at least 50 ms and at least a fifth of the
duration (shorter answers are dominated by the end-of-stream tail; a smaller share means the body arrived
as one burst, e.g. after unstreamed thinking or a buffering gateway).
The metrics object includes `speed_estimated`, true when any contributing
speed sample uses an estimated duration. TTFT is independent of speed.
Reads exceeding 1024 groups, 100,000 raw rows (partial hours only) or
500,000 rollup rows fail with `query_too_large`.

## Result ratings

Orchestrators record how a delegated result turned out. A rating is keyed by
the delegated Run id and holds `model`, optional `provider`, `effort` and
`tier` (`S` to `F`), a `verdict` (`accepted`, `accepted_after_fixes` or
`rejected`), `rounds` (fix rounds), an optional `reason`, optional `checks`
counts and a note of at most 200 characters. The `ratings` table is created
additively next to `samples` and is written only through the single writer.
A later rating of the same Run id replaces the earlier row, keeps its
first-rated time and sets the last change time. Ratings are kept in full for 30
days after their last change (inclusive boundary). The expiry pass then folds up
to 512 ratings per pass into `rating_day` in the same transaction that deletes
them: one row per UTC day of the last change, provider, model, tier, effort and
source, with the `accepted`, `accepted_after_fixes` and `rejected` counts,
`rounds_sum` and a JSON map of reason counts. `rating_day` is kept 400 days, and
`model_stats` adds its days inside `90d` and `365d` windows. A `source` column
(added by an in-place migration; existing rows are `explicit`) tells
`rate_result` ratings from ratings derived from Run task records (`run`).

`rate_result` is the only write on the socket. It is refused with `not_permitted`
unless the peer UID may rate: the service user and `allowed_uids`, or exactly the
UIDs in `rating_uids` when that list is configured (the service user is then not
implicit). A UID listed only in `rating_uids` can rate but not read. The ingest
token is not involved. The request is validated before it is queued; the reply
reports `replaced` after the commit. A full writer queue returns `busy` with no
effect.

```json
{"version":1,"op":"rate_result","agent_id":"run-1","model":"claude-sonnet-5-5","verdict":"accepted_after_fixes","rounds":2,"reason":"incomplete","tier":"C"}
{"version":1,"op":"ratings","model":"claude-sonnet-5-5","limit":20,"cursor":"1794990000000000000:run-1"}
```

`ratings` returns up to 100 rows (default 20), newest change first, and a
`next_cursor` of `<updated_unix_ns>:<agent_id>` or null.

`model_stats` adds a `ratings` object to groups that have ratings changed inside
the window, including groups with no observed calls (`count` 0). `model`,
`provider+model` and `model+effort` groupings are supported; ratings have no
harness, so `harness+model` groups report none. A rating without a provider
groups as `unknown` under `provider+model`. The object has `rated`, `accepted`
(including after fixes), `accepted_first_time` (verdict `accepted`), `rejected`,
`accepted_rate`, `accepted_first_time_rate`, `mean_rounds` over all rated results
and `top_reasons`, up to three `{reason, count}` entries over results that were
not accepted first time, ordered by count then name. Groups without ratings omit
the object. Status counters add `ratings_recorded`, `denied_ratings` and
`ratings_folded`. `ratings` rows include `source`.

## Task records

Agent Run pushes one record per terminal execution with `record_task`. The
contract, including every field, rule and response, is
[task records v1](task-records.md) with the schema
[`schemas/task-record.v1.json`](../schemas/task-record.v1.json); this section
describes how Stats implements it.

**Admission.** `task_writer_uids` lists exactly the UIDs that may call
`record_task`; it is empty by default and the service user is not implicit. A
UID listed there is admitted to the socket and its request frame limit is
65,536 bytes including LF, chosen from the kernel peer UID before any byte is
read; every other peer keeps 4096 bytes. Any other op from a UID that is only a
task writer returns `not_permitted`. A `record_task` from an unlisted peer
returns `not_permitted` and counts `denied_task_writes`.

**Validation** runs before queueing, in order: envelope version
(`unsupported_version`), `record_version` (`unsupported_record_version` unless
it is a known version), the schema (`invalid_record`: required keys, no unknown
keys in the record or `work`, types, enums, label and failure-kind patterns,
integer bounds up to 2^53−1, non-negative finite numbers), times
(`invalid_time`: parseable nanoseconds, none more than 300 s ahead, start not
after finish), then cross-field rules 1–6 and 8 (`invalid_consistency`). A
record finished more than 30 days ago is acknowledged as `expired` and not
stored.

**Storage.** The single writer upserts by `(agent_id, sequence)` in one
transaction: `inserted`, `updated` (stored revision lower), `unchanged` (same
revision and byte-equal canonical JSON), `stale` (stored revision higher, no
write) or the error `revision_conflict` (same revision, different content).
`tasks` keeps the canonical JSON (sorted keys) with `finished_ns`,
`received_ns`, `model` and `tier` columns; reads return the record unchanged.
The reply follows the commit; no commit confirmation in 2 s returns
`write_timeout` and a storage error `write_failed`. Inserted and updated records
recompute the agent's derived rating in the same transaction: the latest task
unit whose last record has a current Run verdict becomes `accepted`,
`accepted_after_fixes` or `rejected` with its rework rounds and reason, source
`run`. It never replaces an `explicit` rating, and a derived rating with no
current verdict left is removed.

**Folding.** Records are kept in full for 30 days by finish time. The expiry
pass folds up to 512 older records per pass into `task_day` and deletes them in
one transaction, so a record is counted exactly once. `task_day` is keyed by UTC
day, harness, provider, model, tier and effort (`''` for null) and holds counts,
status and finish counts, priced count and cost total, per distribution count,
sum, minimum, maximum and a 1% log-bucket histogram (the rollup encoding),
work-metric counts and sums, batched-turn sums, metrics versions, and the outcome
counts, score sum and rework rounds of units whose start record is folded. A unit
still waiting for its fix round folds as `no_signal`. Days are kept 400 days.

**Reads.** `task_stats` and `task_list` are authorized like `model_stats`.
Units and outcomes are derived at read time with outcome rules 1. Windows up to
30 days use stored records and exact percentiles; `90d` and `365d` start at the
first UTC day boundary inside the window and merge the stored records into the
`task_day` histograms. Cost is computed at read time from `prices_file`
(optional, re-read within 10 s after its size or mtime changes; an invalid file
keeps the previous table and counts `prices_invalid`). A request touching more
than 100,000 stored records or 1024 groups, or a response of 1 MiB or more,
returns `query_too_large`.

**Quota calibration.** With `quota_socket` set, the service polls Agent Quota
`pace_snapshot` every 5 minutes after checking that the server's peer UID is
`quota_server_uid` (default: the service UID). Each window with a period,
balance, reset and observation time becomes a row of `quota_polls` keyed by
`<account>::<lane>`, window and observation time (repeated observations are
stored once), kept 30 days; resets are identified to the minute. An account
with any binding carrying `reserve` is marked as shared with the owner. Two
hours after a reset the writer finalizes the cycle into `quota_cycles` (kept
400 days) with consumed points, coverage, largest rise and both drivers (USD at
current prices and model calls) over the observed span, a task contributing
its overlapping share, then recomputes `quota_calibration`: k per key and
period label from the median of the newest eight well-covered cycles (at least
three), the driver with the lower MAD/median, and the leave-one-out error over
solo intervals. `task_stats` reports `quota_pct` from it and the
`quota_calibration` op returns it. The same poll reads Quota's authoritative
`plan_list` to refresh subscription prices even when the snapshot has no usable
windows. Failed or unsupported plan reads preserve the last valid list.
A repeated window snapshot with no due cycles skips recalibration until inputs
change. New or revised tasks, relevant retention, and API price changes invalidate
calibration, including the first successful window poll after startup.

Status counters add `tasks_inserted`, `tasks_updated`, `tasks_unchanged`,
`tasks_stale`, `tasks_expired`, `tasks_invalid`, `denied_task_writes`,
`tasks_folded`, `prices_invalid`, `quota_polls`, `quota_poll_failures` and
`quota_cycles_finalized`.

## Template delivery

The binary retains stdio MCP identity discovery and the template's immutable
single-binary delivery commands. Service installation is described separately
in [Install Agent Stats](install.md). CLI reads use the same socket protocol
as the Hub. The MCP frontend uses the same socket to serve
[`model_stats`](tools/model_stats.md), [`rate_result`](tools/rate_result.md),
[`ratings`](tools/ratings.md), [`task_stats`](tools/task_stats.md) and
[`task_list`](tools/task_list.md) and detect service version mismatches.
