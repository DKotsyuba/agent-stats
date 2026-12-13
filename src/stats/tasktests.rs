//! Task record storage, folding, reads and quota calibration against a real SQLite database.
#![allow(
    clippy::expect_used,
    reason = "Test setup failures should include their cause"
)]
use super::{
    HOUR_NS, RETENTION_NS, Rating, Reason, Tier, Verdict,
    prices::Table,
    quota::{self, Poll},
    rollup::DAY_NS,
    store,
    task::{self, tests::example},
    taskread::{self, ListQuery},
    taskstore::{self, Upsert},
};
use rusqlite::Connection;
use serde_json::{Value, json};

/// Service time of most cases: a whole UTC day plus a few hours.
const NOW: i64 = 20_500 * DAY_NS + 5 * HOUR_NS;
/// One second.
const SECOND: i64 = 1_000_000_000;

/// A temporary database; SQLite NOFOLLOW rejects symlinked path components in some temp roots.
fn database() -> (tempfile::TempDir, Connection) {
    let dir = tempfile::tempdir_in(std::env::temp_dir().canonicalize().expect("temp root"))
        .expect("temp directory");
    let conn = store::open(&dir.path().join("db")).expect("database");
    (dir, conn)
}

/// A valid record of one execution that ran 100 s and finished at `finished`.
fn record(agent: &str, sequence: u64, finished: i64) -> Value {
    let mut value = example();
    value["agent_id"] = json!(agent);
    value["sequence"] = json!(sequence);
    value["revision"] = json!(1);
    value["resume_reason"] = if sequence == 1 {
        Value::Null
    } else {
        json!("rework")
    };
    value["verdict"] = Value::Null;
    value["verdict_reason"] = Value::Null;
    value["verdict_unix_ns"] = Value::Null;
    value["started_unix_ns"] = json!((finished - 100 * SECOND).to_string());
    value["finished_unix_ns"] = json!(finished.to_string());
    value["wall_ms"] = json!(100_000.0);
    value["model_ms"] = json!(60_000.0);
    value["tool_ms"] = json!(40_000.0);
    value["first_edit_ms"] = json!(5_000.0);
    value
}

/// Set an accept or reject verdict on a record.
fn verdict(value: &mut Value, verdict: &str, reason: Option<&str>) {
    value["verdict"] = json!(verdict);
    value["verdict_reason"] = json!(reason);
    value["verdict_unix_ns"] = value["finished_unix_ns"].clone();
}

/// Validate and store one record at `now`; errors are reduced to their codes.
fn put(conn: &mut Connection, value: Value, now: i64) -> Result<(Upsert, u64), &'static str> {
    let checked = task::check(value, now).map_err(|error| error.code())?;
    taskstore::record(conn, &checked, now).map_err(|error| error.code())
}

/// Store a record that must be inserted.
fn insert(conn: &mut Connection, value: Value) {
    assert_eq!(put(conn, value, NOW).expect("store").0, Upsert::Inserted);
}

/// The stored rating of one agent: verdict, rounds, reason and source.
fn rating(conn: &Connection, agent: &str) -> Option<(String, i64, Option<String>, String)> {
    use rusqlite::OptionalExtension;
    conn.query_row(
        "SELECT verdict, rounds, reason, source FROM ratings WHERE agent_id = ?",
        [agent],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )
    .optional()
    .expect("rating")
}

/// Every write result: insert, unchanged replay, conflict, newer revision, stale revision; the
/// final state does not depend on arrival order.
#[test]
fn record_task_results_and_reordering() {
    let (_dir, mut conn) = database();
    let first = record("ag-a", 1, NOW - HOUR_NS);
    assert_eq!(
        put(&mut conn, first.clone(), NOW),
        Ok((Upsert::Inserted, 1))
    );
    assert_eq!(
        put(&mut conn, first.clone(), NOW),
        Ok((Upsert::Unchanged, 1))
    );
    let mut changed = first.clone();
    changed["attempts"] = json!(2);
    assert_eq!(
        put(&mut conn, changed.clone(), NOW),
        Err("revision_conflict")
    );
    let mut third = changed.clone();
    third["revision"] = json!(3);
    assert_eq!(put(&mut conn, third.clone(), NOW), Ok((Upsert::Updated, 3)));
    let mut second = changed;
    second["revision"] = json!(2);
    assert_eq!(put(&mut conn, second.clone(), NOW), Ok((Upsert::Stale, 3)));
    // The same revisions in the reverse order end in the same stored record.
    let (_other_dir, mut other) = database();
    for value in [third.clone(), second, first] {
        put(&mut other, value, NOW).expect("reordered");
    }
    let stored = |conn: &Connection| -> String {
        conn.query_row("SELECT record FROM tasks", [], |row| row.get(0))
            .expect("record")
    };
    assert_eq!(stored(&conn), stored(&other));
    assert_eq!(
        stored(&conn),
        task::check(third, NOW).expect("valid").canonical
    );
}

/// Derived ratings follow the latest unit with a current verdict and never replace explicit ones.
#[test]
fn derived_ratings() {
    let (_dir, mut conn) = database();
    let mut one = record("ag-a", 1, NOW - 3 * HOUR_NS);
    verdict(&mut one, "accept", None);
    insert(&mut conn, one.clone());
    assert_eq!(
        rating(&conn, "ag-a"),
        Some(("accepted".into(), 0, None, "run".into()))
    );
    // A fix round was admitted: the verdict is superseded and the derived rating goes away.
    one["revision"] = json!(2);
    one["next_resume_reason"] = json!("rework");
    one["next_resume_unix_ns"] = json!((NOW - 2 * HOUR_NS).to_string());
    assert_eq!(put(&mut conn, one, NOW).expect("revise").0, Upsert::Updated);
    assert_eq!(rating(&conn, "ag-a"), None);
    let mut two = record("ag-a", 2, NOW - HOUR_NS);
    verdict(&mut two, "reject", Some("wrong_solution"));
    insert(&mut conn, two);
    assert_eq!(
        rating(&conn, "ag-a"),
        Some((
            "rejected".into(),
            1,
            Some("wrong_solution".into()),
            "run".into()
        ))
    );
    // An explicit rating always wins and is never overwritten by a derived one.
    let explicit = Rating {
        agent_id: "ag-a".into(),
        model: "glm-5.4".into(),
        provider: None,
        effort: None,
        tier: Some(Tier::C),
        verdict: Verdict::AcceptedAfterFixes,
        rounds: Some(1),
        reason: Some(Reason::Incomplete),
        checks: None,
        note: None,
    };
    store::rate(&mut conn, &explicit, NOW).expect("explicit");
    let mut accepted = record("ag-a", 2, NOW - HOUR_NS);
    verdict(&mut accepted, "accept", Some("incomplete"));
    accepted["revision"] = json!(2);
    put(&mut conn, accepted, NOW).expect("revise");
    assert_eq!(
        rating(&conn, "ag-a"),
        Some((
            "accepted_after_fixes".into(),
            1,
            Some("incomplete".into()),
            "explicit".into()
        ))
    );
    // Outcomes without a Run verdict write nothing.
    let mut replaced = record("ag-b", 1, NOW - HOUR_NS);
    replaced["replaced_by_agent_id"] = json!("ag-c");
    insert(&mut conn, replaced);
    assert_eq!(rating(&conn, "ag-b"), None);
}

/// Read `task_stats` at `now`.
fn stats(conn: &Connection, window: &str, group_by: &str, now: i64) -> Value {
    taskread::stats(conn, window, group_by, None, None, now, None).expect("task_stats")
}

/// Exact distributions, counts, outcomes, work sums and costs for windows up to 30 days.
#[test]
fn task_stats_exact() {
    let (_dir, mut conn) = database();
    let walls = [10.0, 20.0, 40.0];
    for (at, wall) in walls.iter().enumerate() {
        let mut value = record(&format!("ag-{at}"), 1, NOW - (at as i64 + 1) * HOUR_NS);
        value["wall_ms"] = json!(wall * 1000.0);
        value["model_ms"] = json!(wall * 500.0);
        value["tool_ms"] = Value::Null;
        value["first_edit_ms"] = Value::Null;
        if at == 1 {
            value["status"] = json!("failed");
            value["failure_kind"] = json!("max_turns");
            value["finish_status"] = Value::Null;
            value["tier"] = Value::Null;
            value["work"] = Value::Null;
        }
        if at == 2 {
            verdict(&mut value, "accept", None);
        }
        insert(&mut conn, value);
    }
    // Outside the 24h window, inside 7d.
    insert(&mut conn, record("ag-old", 1, NOW - 2 * DAY_NS));
    let prices = Table::parse(
        "version = 1\n[[model]]\nmodel = \"glm-5.4\"\ninput = 1.0\noutput = 1.0\ncache_read = 0.0\ncache_write = 0.0\n",
    )
    .expect("prices");
    let data = taskread::stats(&conn, "24h", "model+tier", None, None, NOW, Some(&prices))
        .expect("task_stats");
    assert_eq!(data["percentile_method"], "exact");
    assert_eq!(data["outcome_rules"], 1);
    assert_eq!(data["metrics_versions"], json!([1]));
    assert_eq!(data["window_start_unix_ns"], (NOW - DAY_NS).to_string());
    let groups = data["groups"].as_array().expect("groups");
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0]["key"], json!({"model": "glm-5.4", "tier": null}));
    assert_eq!(groups[0]["outcome"]["failed"], 1);
    assert_eq!(groups[0]["outcome"]["mean_score"], 0.0);
    assert_eq!(groups[0]["finish_status"]["none"], 1);
    assert_eq!(groups[0]["work"]["tool_calls"]["n"], 0);
    let tiered = &groups[1];
    assert_eq!(tiered["key"], json!({"model": "glm-5.4", "tier": "C"}));
    assert_eq!(tiered["count"], 2);
    assert_eq!(tiered["success_rate"], 1.0);
    assert_eq!(
        tiered["dist"]["wall_s"],
        json!({"count": 2, "mean": 25.0, "p10": 13.0, "p50": 25.0, "p90": 37.0})
    );
    assert_eq!(tiered["dist"]["api_s"]["p50"], 1150.0);
    // 41,000 input + 38,000 output tokens at $1 per million each.
    assert_eq!(tiered["dist"]["cost_usd"]["p50"], 0.079);
    assert_eq!(tiered["priced"], 2);
    assert_eq!(tiered["cost_usd_total"], 0.158);
    assert_eq!(tiered["outcome"]["accepted_first_pass"], 1);
    assert_eq!(tiered["outcome"]["pending"], 1);
    assert_eq!(tiered["outcome"]["rated"], 1);
    assert_eq!(tiered["outcome"]["mean_score"], 1.0);
    assert_eq!(
        tiered["work"]["tool_calls"],
        json!({"n": 2, "sum": 192.0, "mean": 96.0, "p50": 96.0})
    );
    assert_eq!(
        tiered["work"]["batched_turn_share"],
        json!({"n": 2, "pooled": 0.3, "p50": 0.3})
    );
    assert!(tiered["quota_pct"].as_object().expect("quota").is_empty());
    // Filters and each grouping.
    let filtered = taskread::stats(
        &conn,
        "7d",
        "harness+model",
        None,
        Some("none".into()),
        NOW,
        None,
    )
    .expect("filtered");
    assert_eq!(
        filtered["groups"][0]["key"],
        json!({"model": "glm-5.4", "harness": "claude-code"})
    );
    assert_eq!(filtered["groups"][0]["count"], 1);
    assert_eq!(stats(&conn, "7d", "model", NOW)["groups"][0]["count"], 4);
    for group_by in ["model+effort", "provider+model"] {
        assert_eq!(
            stats(&conn, "7d", group_by, NOW)["groups"]
                .as_array()
                .map(Vec::len),
            Some(1)
        );
    }
    let error = |window: &str, group_by: &str, model: Option<&str>, tier: Option<&str>| {
        taskread::stats(
            &conn,
            window,
            group_by,
            model.map(str::to_owned),
            tier.map(str::to_owned),
            NOW,
            None,
        )
        .expect_err("invalid")
        .code()
    };
    assert_eq!(error("2d", "model", None, None), "invalid_window");
    assert_eq!(error("7d", "tier", None, None), "invalid_group_by");
    assert_eq!(error("7d", "model", Some("a b"), None), "invalid_model");
    assert_eq!(error("7d", "model", None, Some("G")), "invalid_tier");
}

/// Count records in one window across groups.
fn total(data: &Value, field: &str) -> u64 {
    data["groups"]
        .as_array()
        .expect("groups")
        .iter()
        .map(|group| group[field].as_u64().unwrap_or(0))
        .sum()
}

/// Fold-and-delete moves expiring records into `task_day` in one transaction: long windows count
/// every record exactly once before and after, and the 30-day edge stays a stored row.
#[test]
fn fold_counts_each_record_once() {
    let (_dir, mut conn) = database();
    let edge = NOW - RETENTION_NS;
    let mut start = record("ag-unit", 1, NOW - 40 * DAY_NS);
    start["revision"] = json!(2);
    start["next_resume_reason"] = json!("rework");
    start["next_resume_unix_ns"] = json!((NOW - 39 * DAY_NS).to_string());
    put(&mut conn, start, NOW).expect("start");
    let mut fix = record("ag-unit", 2, NOW - 20 * DAY_NS);
    verdict(&mut fix, "accept", None);
    insert(&mut conn, fix);
    insert(&mut conn, record("ag-old", 1, NOW - 31 * DAY_NS));
    insert(&mut conn, record("ag-edge", 1, edge));
    insert(&mut conn, record("ag-new", 1, NOW - HOUR_NS));
    let before = stats(&conn, "90d", "model", NOW);
    assert_eq!(before["percentile_method"], "log_buckets_1pct");
    assert_eq!(total(&before, "count"), 5);
    assert_eq!(before["groups"][0]["outcome"]["units"], 4);
    assert_eq!(before["groups"][0]["outcome"]["accepted_after_rework"], 1);
    let month = stats(&conn, "30d", "model", NOW);
    assert_eq!(total(&month, "count"), 3);
    // The list enforces 30 days even before the expiry pass runs.
    let all = ListQuery {
        limit: Some(100),
        ..query(None)
    };
    let listed = taskread::list(&conn, all, NOW, None).expect("list");
    assert_eq!(listed["tasks"].as_array().map(Vec::len), Some(3));

    let folded = taskstore::expire(&mut conn, NOW, None).expect("fold");
    assert_eq!((folded.tasks, folded.ratings), (2, 0));
    assert_eq!(
        taskstore::expire(&mut conn, NOW, None)
            .expect("again")
            .tasks,
        0
    );
    let stored: i64 = conn
        .query_row("SELECT count(*) FROM tasks", [], |row| row.get(0))
        .expect("count");
    assert_eq!(stored, 3);
    let after = stats(&conn, "90d", "model", NOW);
    assert_eq!(total(&after, "count"), 5);
    // The folded start keeps its final outcome; its stored fix round no longer forms a unit.
    assert_eq!(after["groups"][0]["outcome"]["units"], 4);
    assert_eq!(after["groups"][0]["outcome"]["accepted_after_rework"], 1);
    assert_eq!(after["groups"][0]["status"], before["groups"][0]["status"]);
    assert_eq!(
        after["groups"][0]["dist"]["wall_s"]["count"],
        before["groups"][0]["dist"]["wall_s"]["count"]
    );
    assert!(after["groups"][0]["work"]["tool_calls"]["p50"].is_null());
    assert_eq!(after["groups"][0]["work"]["tool_calls"]["sum"], 480.0);
    assert_eq!(total(&stats(&conn, "30d", "model", NOW), "count"), 3);
    // Aggregate days expire after 400 days.
    let later = NOW + 401 * DAY_NS;
    while taskstore::expire(&mut conn, later, None).expect("expire") != Default::default() {}
    let days: i64 = conn
        .query_row("SELECT count(*) FROM task_day", [], |row| row.get(0))
        .expect("days");
    assert_eq!(days, 0);
}

/// A `task_list` query with optional cursor.
fn query(cursor: Option<String>) -> ListQuery {
    ListQuery {
        limit: Some(2),
        cursor,
        model: None,
        agent_id: None,
        tier: None,
    }
}

/// Pages are newest first by (finished, sequence, agent), resumable, and carry unit outcomes.
#[test]
fn task_list_pages() {
    let (_dir, mut conn) = database();
    let at = NOW - HOUR_NS;
    insert(&mut conn, record("ag:b", 1, at));
    insert(&mut conn, record("ag:a", 1, at));
    let mut fix = record("ag:a", 2, at + SECOND);
    verdict(&mut fix, "reject", Some("incomplete"));
    insert(&mut conn, fix);
    insert(&mut conn, record("ag-c", 3, at - SECOND));
    let first = taskread::list(&conn, query(None), NOW, None).expect("page");
    let ids = |page: &Value| -> Vec<(String, u64)> {
        page["tasks"]
            .as_array()
            .expect("tasks")
            .iter()
            .map(|task| {
                (
                    task["agent_id"].as_str().expect("id").to_owned(),
                    task["sequence"].as_u64().expect("sequence"),
                )
            })
            .collect()
    };
    assert_eq!(ids(&first), [("ag:a".into(), 2), ("ag:b".into(), 1)]);
    let task = &first["tasks"][0];
    assert_eq!(
        task["unit"],
        json!({"start_sequence": 1, "outcome": "rejected", "score": 0.0})
    );
    assert_eq!(task["received_unix_ns"], NOW.to_string());
    assert!(task["cost_usd"].is_null());
    let cursor = first["next_cursor"].as_str().expect("cursor").to_owned();
    assert_eq!(cursor, format!("{at}:1:ag:b"));
    let second = taskread::list(&conn, query(Some(cursor)), NOW, None).expect("page");
    assert_eq!(ids(&second), [("ag:a".into(), 1), ("ag-c".into(), 3)]);
    assert!(second["next_cursor"].is_null());
    // A rework whose predecessor is absent has no unit.
    assert!(second["tasks"][1]["unit"].is_null());
    let filtered = taskread::list(
        &conn,
        ListQuery {
            agent_id: Some("ag:a".into()),
            tier: Some("C".into()),
            limit: None,
            ..query(None)
        },
        NOW,
        None,
    )
    .expect("filtered");
    assert_eq!(ids(&filtered).len(), 2);
    let error = |query: ListQuery| {
        taskread::list(&conn, query, NOW, None)
            .expect_err("invalid")
            .code()
    };
    assert_eq!(
        error(ListQuery {
            limit: Some(0),
            ..query(None)
        }),
        "invalid_limit"
    );
    assert_eq!(
        error(ListQuery {
            limit: Some(101),
            ..query(None)
        }),
        "invalid_limit"
    );
    assert_eq!(error(query(Some("1:x".into()))), "invalid_cursor");
    assert_eq!(error(query(Some("a:1:ag".into()))), "invalid_cursor");
    assert_eq!(
        error(ListQuery {
            agent_id: Some("a b".into()),
            ..query(None)
        }),
        "invalid_agent_id"
    );
    assert_eq!(
        error(ListQuery {
            tier: Some("X".into()),
            ..query(None)
        }),
        "invalid_tier"
    );
    assert_eq!(
        error(ListQuery {
            model: Some(String::new()),
            ..query(None)
        }),
        "invalid_model"
    );
}

/// Cycles finalize 2 h after reset, k comes from well-covered cycles, validation uses only
/// earlier cycles, and `task_stats` reports the estimate with its basis and upper bound.
#[test]
fn quota_calibration_pipeline() {
    let (_dir, mut conn) = database();
    let key = "acct::primary";
    let period = 5 * HOUR_NS;
    let base = NOW - 40 * HOUR_NS;
    let mut polls = Vec::new();
    for cycle in 0..5 {
        let reset = base + (cycle + 1) * period;
        let first = reset - period;
        // 59 polls five minutes apart, 10 pp consumed evenly by one task.
        for at in 0..59 {
            polls.push(Poll {
                key: key.into(),
                window: "five_hour".into(),
                period_s: 18_000,
                remaining: 100.0 - 10.0 * at as f64 / 58.0,
                reset_ns: reset,
                observed_ns: first + at * 300 * SECOND,
                owner_reserve: true,
            });
        }
        let mut task = record(
            &format!("ag-q{cycle}"),
            1,
            first + 58 * 300 * SECOND - SECOND,
        );
        task["started_unix_ns"] = json!((first + SECOND).to_string());
        task["wall_ms"] = json!((58.0 * 300.0 - 2.0) * 1000.0);
        task["quota_keys"] = json!([key, "other::lane"]);
        task["model_calls"] = json!(100);
        insert(&mut conn, task);
    }
    // Nothing is due until 2 h after a reset.
    let early = quota::store(
        &mut conn,
        Some(&polls[..59]),
        None,
        base + period + HOUR_NS,
        None,
        true,
    )
    .expect("store");
    assert_eq!(
        early,
        quota::Stored {
            polls: 59,
            cycles: 0
        }
    );
    // A repeat with no inserted polls still finalizes a cycle once enough time has passed.
    let due = quota::store(
        &mut conn,
        Some(&polls[..59]),
        None,
        base + period + 2 * HOUR_NS,
        None,
        false,
    )
    .expect("finalize by elapsed time");
    assert_eq!(
        due,
        quota::Stored {
            polls: 0,
            cycles: 1
        }
    );
    let stored = quota::store(&mut conn, Some(&polls), None, NOW, None, false).expect("store");
    assert_eq!(
        stored,
        quota::Stored {
            polls: 59 * 4,
            cycles: 4
        }
    );
    // A repeated poll with unchanged inputs neither rewrites calibration nor finalizes cycles.
    conn.execute_batch(
        "CREATE TRIGGER forbid_idle_calibration BEFORE DELETE ON quota_calibration
         BEGIN SELECT RAISE(FAIL, 'unexpected calibration'); END;",
    )
    .expect("install regression guard");
    assert_eq!(
        quota::store(&mut conn, Some(&polls), None, NOW, None, false).expect("repeat"),
        quota::Stored::default()
    );
    assert!(quota::store(&mut conn, Some(&[]), None, NOW, None, true).is_err());
    conn.execute_batch("DROP TRIGGER forbid_idle_calibration")
        .expect("remove regression guard");
    let report = quota::report(&conn).expect("report");
    let entry = &report["keys"][0];
    assert_eq!(entry["quota_key"], key);
    assert_eq!(entry["period_label"], "5h");
    assert_eq!(entry["driver"], "model_calls");
    assert_eq!(entry["k"], 0.1);
    assert_eq!(entry["cycles"], 5);
    assert_eq!(entry["k_cv"], 0.0);
    // Cycles 4 and 5 have three earlier well-covered cycles each.
    assert_eq!(entry["validation_n"], 2);
    assert_eq!(entry["median_rel_error"], 0.0);
    assert_eq!(entry["upper_bound"], true);
    assert_eq!(entry["last_reset_unix_ns"], (base + 5 * period).to_string());
    let data = stats(&conn, "7d", "model", NOW);
    let estimate = &data["groups"][0]["quota_pct"]["5h"];
    assert_eq!(estimate["tasks"], 5);
    assert_eq!(estimate["p50"], 10.0);
    assert_eq!(estimate["basis"], "model_calls");
    assert_eq!(estimate["cycles_min"], 5);
    assert_eq!(estimate["validation_n"], 2);
    assert_eq!(estimate["median_rel_error"], 0.0);
    assert_eq!(estimate["upper_bound"], true);
    // A second overlapping task of the same key removes the solo intervals.
    let mut overlap = record("ag-overlap", 1, base + 5 * period - HOUR_NS);
    overlap["quota_keys"] = json!([key]);
    overlap["model_calls"] = json!(1);
    insert(&mut conn, overlap);
    conn.execute("DELETE FROM quota_cycles", [])
        .expect("refinalize");
    quota::store(&mut conn, Some(&[]), None, NOW, None, true).expect("store");
    let entry = &quota::report(&conn).expect("report")["keys"][0];
    assert_eq!(entry["validation_n"], 1);
    // Expiry removes polls after 30 days and cycles after 400 days.
    let later = NOW + 401 * DAY_NS;
    while quota::expire(&conn, later).expect("expire") > 0 {}
    let left: i64 = conn
        .query_row(
            "SELECT (SELECT count(*) FROM quota_polls) + (SELECT count(*) FROM quota_cycles)",
            [],
            |row| row.get(0),
        )
        .expect("left");
    assert_eq!(left, 0);
}
