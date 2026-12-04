//! Authoritative Rust tool registry. JSON discovery is an exported snapshot, not a second source.
use crate::response::Templates;
use agent_mcp_presentation::Renderer;
use rmcp::model::{CallToolResult, ContentBlock};
use serde_json::{Value, json};
#[path = "model_stats.rs"]
mod tool_model_stats;
#[path = "rate_result.rs"]
mod tool_rate_result;
#[path = "ratings.rs"]
mod tool_ratings;
#[path = "task_list.rs"]
mod tool_task_list;
#[path = "task_stats.rs"]
mod tool_task_stats;
// xtask:modules

pub fn definitions() -> Vec<Value> {
    vec![
        json!({"name":"get_status", "description":"Report the product identity and scaffold qualification status. Read-only; does not access files or external services.",
        "inputSchema":{"type":"object","properties":{},"additionalProperties":false},
        "annotations":{"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}}),
        tool_model_stats::definition(),
        tool_rate_result::definition(),
        tool_ratings::definition(),
        tool_task_stats::definition(),
        tool_task_list::definition(),
        // xtask:definitions
    ]
}
pub fn templates() -> Vec<(&'static str, &'static str)> {
    vec![
        (
            "invalid_arguments",
            "ERROR invalid_arguments: get_status accepts an empty argument object.\n",
        ),
        ("model_stats", tool_model_stats::TEMPLATE),
        ("rate_result", tool_rate_result::TEMPLATE),
        ("ratings", tool_ratings::TEMPLATE),
        ("task_stats", tool_task_stats::TEMPLATE),
        ("task_list", tool_task_list::TEMPLATE),
        // xtask:templates
    ]
}
pub fn incomplete() -> Vec<&'static str> {
    let statuses: &[(&str, bool)] = &[
        ("get_status", true),
        ("model_stats", tool_model_stats::IMPLEMENTED),
        ("rate_result", tool_rate_result::IMPLEMENTED),
        ("ratings", tool_ratings::IMPLEMENTED),
        ("task_stats", tool_task_stats::IMPLEMENTED),
        ("task_list", tool_task_list::IMPLEMENTED),
        // xtask:readiness
    ];
    statuses
        .iter()
        .filter(|(_, implemented)| !implemented)
        .map(|(name, _)| *name)
        .collect()
}
pub async fn call(
    name: &str,
    args: Value,
    identity: &Renderer,
    _templates: &Templates,
    socket: &std::path::Path,
) -> Option<CallToolResult> {
    match name {
        "get_status" => {
            if !args.as_object().is_some_and(|a| a.is_empty()) {
                let text = _templates
                    .render("invalid_arguments", &())
                    .unwrap_or_else(|_| {
                        "ERROR invalid_arguments: no effect performed. Presentation: degraded.\n"
                            .to_owned()
                    });
                let mut result = CallToolResult::success(vec![ContentBlock::text(text)]);
                result.is_error = Some(true);
                return Some(result);
            }
            let reply = identity.identity(
                env!("CARGO_PKG_NAME"),
                env!("CARGO_PKG_VERSION"),
                crate::qualification(),
            );
            let mut result =
                CallToolResult::success(vec![ContentBlock::text(reply.text().to_owned())]);
            result.is_error = Some(reply.is_error());
            Some(result)
        }
        "model_stats" => Some(tool_model_stats::call(args, _templates, socket).await),
        "rate_result" => Some(tool_rate_result::call(args, _templates, socket).await),
        "ratings" => Some(tool_ratings::call(args, _templates, socket).await),
        "task_stats" => Some(tool_task_stats::call(args, _templates, socket).await),
        "task_list" => Some(tool_task_list::call(args, _templates, socket).await),
        // xtask:routes
        _ => None,
    }
}

/// Format Unix nanoseconds as `YYYY-MM-DD HH:MMZ` in UTC.
#[cfg(unix)]
pub(crate) fn utc_minute(ns: i64) -> String {
    let minutes = ns.div_euclid(60_000_000_000);
    let (days, rest) = (minutes.div_euclid(1440), minutes.rem_euclid(1440));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}Z",
        rest / 60,
        rest % 60
    )
}

/// Safe recovery text for a failed socket exchange of a read tool.
#[cfg(unix)]
pub(crate) fn socket_error(code: &str, what: &str) -> &'static str {
    match (code, what) {
        (
            "socket_unavailable" | "socket_read_failed" | "socket_write_failed" | "invalid_frame",
            _,
        ) => {
            "ERROR socket_unavailable: cannot read the Agent Stats socket. Next: ask the operator to add your user to agent-stats-read and verify your UID is authorized and the service is running."
        }
        (_, "task records") => {
            "ERROR read_failed: could not read task records from the Agent Stats service."
        }
        _ => "ERROR read_failed: could not read task statistics from the Agent Stats service.",
    }
}
