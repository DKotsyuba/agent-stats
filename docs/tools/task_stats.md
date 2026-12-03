# task_stats

Compare delegated Run tasks per model over `24h`, `7d`, `30d` (default), `90d`
or `365d`. Set `group_by` to `model` (default), `model+tier`, `model+effort`,
`provider+model` or `harness+model`. `model` filters by exact identifier and
`tier` by a tier letter `S`–`F`, or `none` for untiered tasks.

Records come from Agent Run through `record_task`
([task records v1](../task-records.md)). Windows up to 30 days read the stored
records and report exact percentiles; longer windows add the daily aggregates
of folded records and read percentiles from 1% log-bucket histograms
(`percentile_method`).

Text has a header and one line per group:

```text
Tasks over 30d (exact percentiles):
glm-5.4 (C): 41 tasks · success 88% · wall 6.8 min median (p10–p90 2.0 min–19.8 min) · cost $0.30 median (39 priced) · score 0.69 over 21 rated (first pass 12, after rework 2, reworked 3, rejected 2, replaced 1, failed 1); implicit ok 7, pending 3, no signal 2 of 33 units · quota 5h ~1.2% median (estimate over 30 tasks, median error 31%) · quota subscription $2.30 median (7d basis)
```

- **Score** is the mean over rated units (accepted first pass 1, after rework or
  reworked 0.5, rejected, replaced or failed 0). `implicit ok` (succeeded, not
  reworked, no verdict after 72 h) is shown apart and never counts as accepted;
  `pending` and `no signal` are unrated.
- **Cost** uses the owner's `prices.toml` at read time; `priced` counts records
  with a cost. It is omitted when no record is priced.
- **Quota** is an estimate of the quota percentage one task uses per period,
  calibrated from Agent Quota polls. It shows its median relative error from
  leave-one-out validation and `upper bound` when the account is shared with
  the owner.
- **Subscription** is the estimated share of the account's plan price that one task
  uses (`quota % × plan price × window / billing period`), shown when tasks have a
  calibrated weekly-or-longer estimate and the owner entered a plan in Agent Quota.

`structuredContent` holds the whole versioned socket response: per group
`count`, `status` and `finish_status` counts, `success_rate`, `dist`
(`wall_s`, `model_s`, `tool_s`, `idle_s`, `api_s`, token counts, `model_calls`,
`tool_calls` and `cost_usd`, each `{count, mean, p10, p50, p90}`), `priced`,
`cost_usd_total`, `quota_pct`, `subscription_cost_usd`, `subscription_basis` and
`plan_priced` (null or 0 without a plan or a weekly-or-longer calibration), `outcome`
and `work` (every work metric as
`{n, sum, mean, p50}` and `batched_turn_share`). An empty result prints
`No matching task records.`. `agent-stats task-stats` returns the same envelope
as JSON.
