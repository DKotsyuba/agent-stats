# task_list

List stored Run task records, newest first by finish time, sequence and agent
id, up to 30 days back. `model`, `agent_id` and `tier` (a letter `S`–`F` or
`none`) are exact filters, `limit` is 1 to 20 (default 10; the CLI allows up to
100) and `cursor` continues from a previous page.

Text has one line per record and a continuation line when more remain:

```text
ag-20261203-105322-cdd7329fb6 #2: succeeded/done · glm-5.4 (C) · 30.0 min · 41k in/38k out · $0.07 · unit #1 accepted_after_rework (score 0.5) · 2026-12-03 15:46Z
ag-2 #1: failed (max_turns) · gpt-6 · unit #1 pending · 2026-12-03 12:13Z
More: call task_list again with cursor "1796300000000000000:1:ag-2".
```

A record shows its status with failure kind and finish status, model and tier,
wall time, token counts and read-time cost when known, and the outcome of the
task unit it belongs to (`no unit` when the unit's start record is not stored).
`structuredContent` has the socket envelope: `tasks` (each stored record
unchanged plus `received_unix_ns`, `cost_usd` and `unit` with
`start_sequence`, `outcome` and `score`) and `next_cursor`
(`<finished_unix_ns>:<sequence>:<agent_id>`, null on the last page). An empty
result prints `No task records.`. `agent-stats task-list` returns the same
envelope as JSON.
