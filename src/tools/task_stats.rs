//! Read task statistics (outcomes, time, cost and quota estimates) through the Agent Stats socket.
use crate::response::Templates;
use rmcp::model::{CallToolResult, ContentBlock};
#[cfg(unix)]
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::Path;

pub const IMPLEMENTED: bool = true;
pub const TEMPLATE: &str = include_str!("../../assets/mcp/tools/task_stats.txt.j2");

/// Discovery contract for task statistics per model and optional dimension.
pub fn definition() -> Value {
    json!({"name":"task_stats", "description":"Compare delegated Run tasks per model: outcomes and score from orchestrator verdicts and rework, success rate, wall time, cost, estimated quota % per task and its subscription cost.",
        "inputSchema":{"type":"object","properties":{
            "window":{"enum":["24h","7d","30d","90d","365d"],"type":"string","default":"30d"},
            "group_by":{"enum":["model","model+tier","model+effort","provider+model","harness+model"],"type":"string","default":"model"},
            "model":{"type":"string","description":"Exact model identifier"},
            "tier":{"type":"string","description":"Task tier letter S–F, or none for untiered tasks"}
        },"additionalProperties":false},
        "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}})
}

/// Run the read and preserve the full socket envelope in structured output.
pub async fn call(args: Value, templates: &Templates, socket: &Path) -> CallToolResult {
    #[cfg(unix)]
    {
        unix::call(args, templates, socket).await
    }
    #[cfg(not(unix))]
    {
        let _ = (args, templates, socket);
        CallToolResult::error(vec![ContentBlock::text(
            "ERROR unsupported_platform: task_stats requires a Unix socket.",
        )])
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use crate::stats::{self, Operation};
    use std::collections::BTreeMap;

    /// Validated parameters for one aggregate read.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Arguments {
        #[serde(default = "month")]
        window: String,
        #[serde(default = "model")]
        group_by: String,
        model: Option<String>,
        tier: Option<String>,
    }

    /// Default to the last 30 days.
    fn month() -> String {
        "30d".into()
    }

    /// Default to one group per model.
    fn model() -> String {
        "model".into()
    }

    /// Socket response fields used by the text renderer.
    #[derive(Deserialize)]
    struct Data {
        window: String,
        percentile_method: String,
        groups: Vec<Group>,
    }

    /// One group of the socket response.
    #[derive(Deserialize)]
    struct Group {
        key: BTreeMap<String, Option<String>>,
        count: u64,
        success_rate: Option<f64>,
        dist: Dists,
        priced: u64,
        quota_pct: BTreeMap<String, Quota>,
        #[serde(default)]
        subscription_cost_usd: Option<Subscription>,
        #[serde(default)]
        subscription_basis: Option<Basis>,
        outcome: Outcomes,
    }

    /// Estimated subscription cost per task, when tasks have a quota estimate and a plan.
    #[derive(Deserialize)]
    struct Subscription {
        p50: Option<f64>,
    }

    /// The window a group's subscription cost is based on.
    #[derive(Deserialize)]
    struct Basis {
        window: String,
    }

    /// Distributions shown in text.
    #[derive(Deserialize)]
    struct Dists {
        wall_s: Dist,
        cost_usd: Dist,
    }

    /// Nullable quantiles of one distribution.
    #[derive(Deserialize)]
    struct Dist {
        p10: Option<f64>,
        p50: Option<f64>,
        p90: Option<f64>,
    }

    /// Estimated quota % per task for one period label.
    #[derive(Deserialize)]
    struct Quota {
        tasks: u64,
        p50: Option<f64>,
        median_rel_error: Option<f64>,
        upper_bound: bool,
    }

    /// Unit outcome counts and score.
    #[derive(Deserialize)]
    struct Outcomes {
        units: u64,
        rated: u64,
        accepted_first_pass: u64,
        accepted_after_rework: u64,
        reworked: u64,
        rejected: u64,
        replaced: u64,
        failed: u64,
        implicit_ok: u64,
        pending: u64,
        no_signal: u64,
        mean_score: Option<f64>,
    }

    /// Display fields prepared for MiniJinja.
    #[derive(Serialize)]
    struct Line {
        label: String,
        count: u64,
        success: Option<String>,
        wall: Option<String>,
        cost: Option<String>,
        outcomes: String,
        quota: Vec<String>,
    }

    /// Rows and header supplied to the closed text template.
    #[derive(Serialize)]
    struct View {
        window: String,
        method: String,
        rows: Vec<Line>,
    }

    /// Seconds as a short duration.
    fn duration(seconds: f64) -> String {
        if seconds < 60.0 {
            format!("{seconds:.0} s")
        } else if seconds < 3600.0 {
            format!("{:.1} min", seconds / 60.0)
        } else {
            format!("{:.1} h", seconds / 3600.0)
        }
    }

    /// Outcome summary: score over rated units, then the unrated outcomes apart.
    fn outcomes(outcome: &Outcomes) -> String {
        let mut text = match outcome.mean_score {
            Some(score) => format!(
                "score {score:.2} over {} rated (first pass {}, after rework {}, reworked {}, rejected {}, replaced {}, failed {})",
                outcome.rated,
                outcome.accepted_first_pass,
                outcome.accepted_after_rework,
                outcome.reworked,
                outcome.rejected,
                outcome.replaced,
                outcome.failed
            ),
            None => "no rated units".into(),
        };
        text.push_str(&format!(
            "; implicit ok {}, pending {}, no signal {} of {} units",
            outcome.implicit_ok, outcome.pending, outcome.no_signal, outcome.units
        ));
        text
    }

    /// Render groups in the service's key order.
    fn render(templates: &Templates, data: Data) -> Result<String, &'static str> {
        let rows = data
            .groups
            .into_iter()
            .map(|group| {
                let mut key = group.key;
                let model = key.remove("model").flatten().unwrap_or_default();
                let label = match key.into_iter().next() {
                    Some((name, value)) => {
                        format!(
                            "{model} ({})",
                            value.unwrap_or_else(|| format!("no {name}"))
                        )
                    }
                    None => model,
                };
                let wall = &group.dist.wall_s;
                let cost = &group.dist.cost_usd;
                let mut quota: Vec<String> = group
                    .quota_pct
                    .iter()
                    .filter_map(|(label, quota)| {
                        let p50 = quota.p50?;
                        let error = quota
                            .median_rel_error
                            .map(|error| format!(", median error {:.0}%", error * 100.0))
                            .unwrap_or_default();
                        let bound = if quota.upper_bound {
                            ", upper bound"
                        } else {
                            ""
                        };
                        Some(format!(
                            "{label} ~{p50:.1}% median (estimate over {} tasks{error}{bound})",
                            quota.tasks
                        ))
                    })
                    .collect();
                if let Some(cost) = group
                    .subscription_cost_usd
                    .as_ref()
                    .and_then(|cost| cost.p50)
                {
                    let basis = group
                        .subscription_basis
                        .map(|basis| basis.window)
                        .unwrap_or_default();
                    quota.push(format!("subscription ${cost:.2} median ({basis} basis)"));
                }
                Line {
                    label,
                    count: group.count,
                    success: group
                        .success_rate
                        .map(|rate| format!("{:.0}%", rate * 100.0)),
                    wall: wall.p50.map(|p50| match (wall.p10, wall.p90) {
                        (Some(p10), Some(p90)) => format!(
                            "{} median (p10–p90 {}–{})",
                            duration(p50),
                            duration(p10),
                            duration(p90)
                        ),
                        _ => format!("{} median", duration(p50)),
                    }),
                    cost: cost
                        .p50
                        .map(|p50| format!("${p50:.2} median ({} priced)", group.priced)),
                    outcomes: outcomes(&group.outcome),
                    quota,
                }
            })
            .collect();
        templates.render(
            "task_stats",
            &View {
                window: data.window,
                method: data.percentile_method,
                rows,
            },
        )
    }

    /// Read a bounded socket reply and select safe recovery text for known errors.
    pub(super) async fn call(args: Value, templates: &Templates, socket: &Path) -> CallToolResult {
        let Ok(args) = serde_json::from_value::<Arguments>(args) else {
            return error(
                "ERROR invalid_arguments: use window 24h, 7d, 30d, 90d or 365d; group_by model, model+tier, model+effort, provider+model or harness+model; an optional exact model; and an optional tier S–F or none.",
            );
        };
        let operation = Operation::TaskStats {
            window: args.window,
            group_by: args.group_by,
            model: args.model,
            tier: args.tier,
        };
        let reply = match stats::call(socket, operation).await {
            Ok(reply) => reply,
            Err(code) => return error(super::super::socket_error(code.code(), "task statistics")),
        };
        if reply["ok"] != true {
            return error(match reply["error"].as_str() {
                Some("invalid_window") => "ERROR invalid_window: use 24h, 7d, 30d, 90d or 365d.",
                Some("invalid_group_by") => {
                    "ERROR invalid_group_by: use model, model+tier, model+effort, provider+model or harness+model."
                }
                Some("invalid_model") => {
                    "ERROR invalid_model: supply a valid exact model identifier."
                }
                Some("invalid_tier") => "ERROR invalid_tier: use a tier letter S–F or none.",
                Some("query_too_large") => {
                    "ERROR query_too_large: narrow the window or filter by model or tier."
                }
                Some("not_permitted") => {
                    "ERROR not_permitted: your UID may not read. Next: ask the operator to add it to allowed_uids."
                }
                Some("busy") => "ERROR busy: the Agent Stats service is busy. Retry the read.",
                Some("invalid_request") => {
                    "ERROR invalid_request: the Agent Stats service rejected the request. Ask the operator to verify the service version, which must support task_stats."
                }
                _ => "ERROR read_failed: the Agent Stats service could not read task statistics.",
            });
        }
        let Ok(data) = serde_json::from_value::<Data>(reply["data"].clone()) else {
            return error(
                "ERROR invalid_response: the Agent Stats service returned invalid task statistics.",
            );
        };
        let text = render(templates, data).unwrap_or_else(|_| {
            "OK task_stats. Presentation: degraded. Read structuredContent or filter by model or tier.\n"
                .to_owned()
        });
        let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
        result.structured_content = Some(reply);
        result
    }

    /// Emit a safe tool execution error as a single text block.
    fn error(message: &'static str) -> CallToolResult {
        CallToolResult::error(vec![ContentBlock::text(message)])
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used, reason = "Fixture assertions")]
    mod tests {
        use super::*;

        /// Groups render outcomes apart from implicit acceptance and label quota as an estimate.
        #[test]
        fn task_stats_rendering() {
            let dist = |p10: Value, p50: Value, p90: Value| json!({"count": 1, "mean": p50, "p10": p10, "p50": p50, "p90": p90});
            let empty = dist(Value::Null, Value::Null, Value::Null);
            let outcome = json!({"units": 33, "rated": 21, "accepted_first_pass": 12,
                "accepted_after_rework": 2, "reworked": 3, "rejected": 2, "replaced": 1, "failed": 1,
                "implicit_ok": 7, "pending": 3, "no_signal": 2, "mean_score": 0.69, "mean_rework_rounds": 0.42});
            let data: Data = serde_json::from_value(json!({
                "window": "30d", "percentile_method": "exact", "groups": [
                {"key": {"model": "glm-5.4", "tier": "C"}, "count": 41, "success_rate": 0.875,
                 "dist": {"wall_s": dist(json!(120.0), json!(410.2), json!(1190.5)),
                          "cost_usd": dist(json!(0.1), json!(0.3), json!(0.9))},
                 "priced": 39,
                 "quota_pct": {"5h": {"tasks": 30, "p50": 1.2, "median_rel_error": 0.31, "upper_bound": false}},
                 "subscription_cost_usd": {"count": 30, "p10": 0.1, "p50": 2.3, "p90": 9.1, "mean": 3.0},
                 "subscription_basis": {"window": "7d", "period_seconds": 604800, "cycles": 6}, "plan_priced": 41,
                 "outcome": outcome},
                {"key": {"model": "gpt-6", "tier": null}, "count": 1, "success_rate": null,
                 "dist": {"wall_s": empty.clone(), "cost_usd": empty}, "priced": 0, "quota_pct": {},
                 "outcome": {"units": 1, "rated": 0, "accepted_first_pass": 0, "accepted_after_rework": 0,
                    "reworked": 0, "rejected": 0, "replaced": 0, "failed": 0, "implicit_ok": 0,
                    "pending": 0, "no_signal": 1, "mean_score": null, "mean_rework_rounds": 0.0}}
            ]})).unwrap();
            let templates = Templates::new(&[("task_stats", TEMPLATE)]).unwrap();
            assert_eq!(
                render(&templates, data).unwrap(),
                include_str!("../../tests/fixtures/task_stats.txt")
            );
        }
    }
}
