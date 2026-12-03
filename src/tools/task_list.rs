//! List recent Run task records through the private Agent Stats socket.
use crate::response::Templates;
use rmcp::model::{CallToolResult, ContentBlock};
use serde_json::{Value, json};
use std::path::Path;

pub const IMPLEMENTED: bool = true;
pub const TEMPLATE: &str = include_str!("../../assets/mcp/tools/task_list.txt.j2");

/// Discovery contract for the bounded, newest-first task page.
pub fn definition() -> Value {
    json!({"name":"task_list", "description":"List recent delegated Run task records, newest first, up to 30 days, with their unit outcome and cost.",
        "inputSchema":{"type":"object","properties":{
            "model":{"type":"string","description":"Exact model identifier"},
            "agent_id":{"type":"string","description":"Exact Run agent id"},
            "tier":{"type":"string","description":"Task tier letter S–F, or none for untiered tasks"},
            "limit":{"type":"integer","minimum":1,"maximum":20,"default":10},
            "cursor":{"type":"string","description":"next_cursor from the previous page"}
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
            "ERROR unsupported_platform: task_list requires a Unix socket.",
        )])
    }
}

#[cfg(unix)]
mod unix {
    use super::*;
    use crate::stats::{self, Operation};
    use serde::{Deserialize, Serialize};

    /// Validated parameters for one page read.
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Arguments {
        model: Option<String>,
        agent_id: Option<String>,
        tier: Option<String>,
        #[serde(default = "page")]
        limit: i64,
        cursor: Option<String>,
    }

    /// Default text page size; longer pages exceed the text budget.
    fn page() -> i64 {
        10
    }

    /// Maximum text page size.
    const MAX_TEXT_PAGE: i64 = 20;

    /// Required socket response fields used by the text renderer.
    #[derive(Deserialize)]
    struct Data {
        tasks: Vec<Task>,
        next_cursor: Option<String>,
    }

    /// The fields of one stored record shown in text.
    #[derive(Deserialize)]
    struct Task {
        agent_id: String,
        sequence: u64,
        model: String,
        tier: Option<String>,
        status: String,
        finish_status: Option<String>,
        failure_kind: Option<String>,
        finished_unix_ns: String,
        wall_ms: Option<f64>,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        cost_usd: Option<f64>,
        unit: Option<Unit>,
    }

    /// The unit a record belongs to.
    #[derive(Deserialize)]
    struct Unit {
        start_sequence: u64,
        outcome: String,
        score: Option<f64>,
    }

    /// Display fields prepared for MiniJinja.
    #[derive(Serialize)]
    struct Line {
        id: String,
        status: String,
        model: String,
        details: Vec<String>,
        unit: String,
        when: String,
    }

    /// Rows and continuation supplied to the closed text template.
    #[derive(Serialize)]
    struct View {
        rows: Vec<Line>,
        next: Option<String>,
    }

    /// Token counts as `41k`.
    fn tokens(count: u64) -> String {
        if count >= 10_000 {
            format!("{}k", count / 1000)
        } else {
            count.to_string()
        }
    }

    /// Render the page, newest first as returned by the service.
    fn render(templates: &Templates, data: Data) -> Result<String, &'static str> {
        let rows = data
            .tasks
            .into_iter()
            .map(|task| {
                let mut details = Vec::new();
                if let Some(wall) = task.wall_ms {
                    details.push(format!("{:.1} min", wall / 60_000.0));
                }
                if let (Some(input), Some(output)) = (task.input_tokens, task.output_tokens) {
                    details.push(format!("{} in/{} out", tokens(input), tokens(output)));
                }
                if let Some(cost) = task.cost_usd {
                    details.push(format!("${cost:.2}"));
                }
                let mut status = task.status;
                if let Some(kind) = task.failure_kind {
                    status = format!("{status} ({kind})");
                }
                if let Some(finish) = task.finish_status {
                    status = format!("{status}/{finish}");
                }
                Line {
                    id: format!("{} #{}", task.agent_id, task.sequence),
                    status,
                    model: match task.tier {
                        Some(tier) => format!("{} ({tier})", task.model),
                        None => task.model,
                    },
                    details,
                    unit: match task.unit {
                        Some(unit) => match unit.score {
                            Some(score) => format!(
                                "unit #{} {} (score {score})",
                                unit.start_sequence, unit.outcome
                            ),
                            None => format!("unit #{} {}", unit.start_sequence, unit.outcome),
                        },
                        None => "no unit".into(),
                    },
                    when: task
                        .finished_unix_ns
                        .parse()
                        .map_or_else(|_| "unknown time".into(), super::super::utc_minute),
                }
            })
            .collect();
        templates.render(
            "task_list",
            &View {
                rows,
                next: data.next_cursor,
            },
        )
    }

    /// Read a bounded socket reply and select safe recovery text for known errors.
    pub(super) async fn call(args: Value, templates: &Templates, socket: &Path) -> CallToolResult {
        let Ok(args) = serde_json::from_value::<Arguments>(args) else {
            return error(
                "ERROR invalid_arguments: use optional exact model, agent_id and tier filters, limit 1 to 20 and the cursor from the previous page.",
            );
        };
        if !(1..=MAX_TEXT_PAGE).contains(&args.limit) {
            return error("ERROR invalid_limit: use limit 1 to 20.");
        }
        let operation = Operation::TaskList {
            limit: Some(args.limit),
            cursor: args.cursor,
            model: args.model,
            agent_id: args.agent_id,
            tier: args.tier,
        };
        let reply = match stats::call(socket, operation).await {
            Ok(reply) => reply,
            Err(code) => return error(super::super::socket_error(code.code(), "task records")),
        };
        if reply["ok"] != true {
            return error(match reply["error"].as_str() {
                Some("invalid_model") => {
                    "ERROR invalid_model: supply a valid exact model identifier."
                }
                Some("invalid_agent_id") => {
                    "ERROR invalid_agent_id: supply a valid exact Run agent id."
                }
                Some("invalid_tier") => "ERROR invalid_tier: use a tier letter S–F or none.",
                Some("invalid_cursor") => {
                    "ERROR invalid_cursor: pass the next_cursor from the previous page unchanged."
                }
                Some("invalid_limit") => "ERROR invalid_limit: use limit 1 to 20.",
                Some("not_permitted") => {
                    "ERROR not_permitted: your UID may not read. Next: ask the operator to add it to allowed_uids."
                }
                Some("busy") => "ERROR busy: the Agent Stats service is busy. Retry the read.",
                Some("invalid_request") => {
                    "ERROR invalid_request: the Agent Stats service rejected the request. Ask the operator to verify the service version, which must support task_list."
                }
                _ => "ERROR read_failed: the Agent Stats service could not read task records.",
            });
        }
        let Ok(data) = serde_json::from_value::<Data>(reply["data"].clone()) else {
            return error(
                "ERROR invalid_response: the Agent Stats service returned invalid task records.",
            );
        };
        let text = render(templates, data).unwrap_or_else(|_| {
            "OK task_list. Presentation: degraded. Read structuredContent or lower the limit.\n"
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

        /// Records show status, model, size, cost, unit and finish time, with a continuation.
        #[test]
        fn task_list_rendering() {
            let data: Data = serde_json::from_value(json!({"tasks": [
                {"agent_id": "ag-20261203-105322-cdd7329fb6", "sequence": 2, "model": "glm-5.4",
                 "tier": "C", "status": "succeeded", "finish_status": "done", "failure_kind": null,
                 "finished_unix_ns": "1796312800000000000", "wall_ms": 1800000.0,
                 "input_tokens": 41000, "output_tokens": 38000, "cost_usd": 0.0734,
                 "unit": {"start_sequence": 1, "outcome": "accepted_after_rework", "score": 0.5}},
                {"agent_id": "ag-2", "sequence": 1, "model": "gpt-6", "tier": null,
                 "status": "failed", "finish_status": null, "failure_kind": "max_turns",
                 "finished_unix_ns": "1796300000000000000", "wall_ms": null,
                 "input_tokens": null, "output_tokens": 10, "cost_usd": null,
                 "unit": {"start_sequence": 1, "outcome": "pending", "score": null}},
                {"agent_id": "ag-3", "sequence": 4, "model": "gpt-6", "tier": null,
                 "status": "lost", "finish_status": null, "failure_kind": null,
                 "finished_unix_ns": "1796290000000000000", "wall_ms": 5000.0,
                 "input_tokens": 900, "output_tokens": 10, "cost_usd": null, "unit": null}
            ], "next_cursor": "1796290000000000000:4:ag-3"}))
            .unwrap();
            let templates = Templates::new(&[("task_list", TEMPLATE)]).unwrap();
            assert_eq!(
                render(&templates, data).unwrap(),
                include_str!("../../tests/fixtures/task_list.txt")
            );
        }
    }
}
