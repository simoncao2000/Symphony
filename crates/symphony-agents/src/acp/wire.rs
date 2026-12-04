//! Generic Agent Client Protocol (ACP) v1 wire types, update mapping, permission denial,
//! and JSON-RPC error classification.

use chrono::{DateTime, Utc};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use symphony_core::agent::{AgentError, FinalResult, FinalResultStatus, UsageSnapshot};

pub const ACP_PROTOCOL_VERSION: u64 = 1;
const MAX_SUMMARY: usize = 4096;

/// Prompt suffix instructing ACP agents (which lack a wire `outputSchema`) to conclude
/// with a valid Symphony `FinalResult` JSON object.
pub const FINAL_RESULT_PROMPT_SUFFIX: &str = "\n\nWhen finishing this turn, end your final message with a single JSON object matching {\"status\": \"continue\" | \"ready_for_review\" | \"blocked\", \"summary\": \"<concise non-empty summary>\"}.";

pub fn decode<T: DeserializeOwned>(value: Value, method: &str) -> Result<T, AgentError> {
    serde_json::from_value(value).map_err(|_| protocol(format!("invalid {method} payload")))
}

pub fn protocol(message: impl Into<String>) -> AgentError {
    AgentError::ProtocolMismatch {
        message: message.into(),
    }
}

pub fn retry(message: impl Into<String>) -> AgentError {
    AgentError::Transient {
        message: message.into(),
    }
}

pub fn unsupported(message: impl Into<String>) -> AgentError {
    AgentError::Unsupported {
        message: message.into(),
    }
}

pub fn denied(message: impl Into<String>) -> AgentError {
    AgentError::PermissionDenied {
        message: message.into(),
    }
}

#[derive(Debug, Deserialize)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default)]
    pub data: Value,
}

fn timestamp(value: &Value) -> Option<DateTime<Utc>> {
    if let Some(seconds) = value.as_i64() {
        return DateTime::from_timestamp(seconds, 0);
    }
    DateTime::parse_from_rfc3339(value.as_str()?)
        .ok()
        .map(|time| time.to_utc())
}

/// Maps ACP JSON-RPC error codes and messages into Symphony's typed [`AgentError`].
pub fn classify_rpc_error(code: i64, message: &str, data: &Value) -> AgentError {
    let normalized = message.to_ascii_lowercase();
    let bounded: String = message.chars().take(512).collect();
    let http_status = data
        .get("httpStatusCode")
        .or_else(|| data.get("status"))
        .and_then(Value::as_i64);

    if http_status == Some(401)
        || (code == -32000
            && (normalized.contains("auth")
                || normalized.contains("sign in")
                || normalized.contains("login")))
        || normalized.contains("authentication required")
        || normalized.contains("unauthenticated")
        || normalized.contains("not logged in")
        || normalized.contains("please sign in")
        || normalized.contains("invalid api key")
    {
        return AgentError::Authentication { message: bounded };
    }

    if http_status == Some(429)
        || normalized.contains("rate limit")
        || normalized.contains("quota")
        || normalized.contains("resource_exhausted")
        || normalized.contains("too many requests")
    {
        let reset_at = data
            .get("resetAt")
            .or_else(|| data.get("resetsAt"))
            .or_else(|| data.get("reset_time"))
            .and_then(timestamp);
        return AgentError::RateLimited {
            reset_at,
            message: bounded,
        };
    }

    if http_status == Some(403)
        || normalized.contains("permission denied")
        || normalized.contains("sandbox")
        || normalized.contains("forbidden")
    {
        return AgentError::PermissionDenied { message: bounded };
    }

    if code == -32601
        || (code == -32602
            && (normalized.contains("unknown model")
                || normalized.contains("model not found")
                || normalized.contains("unknown mode")
                || normalized.contains("mode not found")
                || normalized.contains("unknown config")
                || normalized.contains("effort not found")
                || normalized.contains("thinking level")
                || normalized.contains("not offered")
                || normalized.contains("unsupported")))
    {
        return AgentError::Unsupported { message: bounded };
    }

    if matches!(code, -32700 | -32600 | -32602) {
        return protocol(bounded);
    }

    if code == -32603
        || matches!(http_status, Some(500..=599))
        || normalized.contains("overloaded")
        || normalized.contains("temporarily unavailable")
        || normalized.contains("timeout")
        || normalized.contains("connection reset")
        || normalized.contains("connection refused")
    {
        return retry(bounded);
    }

    AgentError::Permanent { message: bounded }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitializeResult {
    pub protocol_version: u64,
    #[serde(default)]
    pub agent_capabilities: Value,
    #[serde(default)]
    pub agent_info: Option<AgentInfo>,
    #[serde(default)]
    pub auth_methods: Vec<AuthMethod>,
}

#[derive(Debug, Deserialize)]
pub struct AgentInfo {
    pub name: String,
    #[serde(default)]
    pub version: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct AuthMethod {
    pub id: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionNewResult {
    pub session_id: String,
    #[serde(default)]
    pub models: Option<ModelsInfo>,
    #[serde(default)]
    pub modes: Option<ModesInfo>,
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
    #[serde(rename = "_meta", default)]
    pub meta: Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelsInfo {
    #[serde(default)]
    pub current_model_id: Option<String>,
    #[serde(default)]
    pub available_models: Vec<AvailableModel>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AvailableModel {
    pub model_id: String,
    #[serde(default)]
    pub name: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModesInfo {
    #[serde(default)]
    pub current_mode_id: Option<String>,
    #[serde(default)]
    pub available_modes: Vec<ModeInfo>,
}

#[derive(Debug, Deserialize)]
pub struct ModeInfo {
    pub id: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigOption {
    pub id: String,
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub current_value: Option<String>,
    #[serde(default)]
    pub options: Vec<ConfigSelectOption>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ConfigSelectOption {
    pub value: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetConfigOptionResult {
    #[serde(default)]
    pub config_options: Vec<ConfigOption>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptResult {
    pub stop_reason: String,
    #[serde(rename = "_meta", default)]
    pub meta: Value,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionRequestParams {
    pub session_id: String,
    #[serde(default)]
    pub tool_call: Value,
    #[serde(default)]
    pub options: Vec<PermissionOption>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PermissionOption {
    pub option_id: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
}

/// Builds a strict denial response to `session/request_permission` under `ApprovalPolicy::Never`.
///
/// Matches by `option.kind` (`reject_once`, then `reject_always`), never hardcoding `optionId`
/// and never selecting `allow_once` or `allow_always`. Falls back to `cancelled` if no reject
/// option is offered.
pub fn deny_permission_response(params: &PermissionRequestParams) -> Value {
    let reject = params
        .options
        .iter()
        .find(|opt| opt.kind.as_deref() == Some("reject_once"))
        .or_else(|| {
            params
                .options
                .iter()
                .find(|opt| opt.kind.as_deref() == Some("reject_always"))
        });
    match reject {
        Some(option) => json!({
            "outcome": {
                "outcome": "selected",
                "optionId": option.option_id,
            }
        }),
        None => json!({
            "outcome": {
                "outcome": "cancelled"
            }
        }),
    }
}

pub fn describe_permission_request(params: &PermissionRequestParams) -> String {
    let title = params
        .tool_call
        .get("title")
        .or_else(|| params.tool_call.get("name"))
        .or_else(|| params.tool_call.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or("tool");
    let bounded_title: String = title.chars().take(128).collect();
    format!("ACP permission request denied under approval_policy=never: {bounded_title}")
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateNotification {
    pub session_id: String,
    pub update: Value,
}

/// Typed interpretation of an ACP `session/update` notification payload.
#[derive(Debug, PartialEq, Eq)]
pub enum ParsedUpdate {
    AgentMessageChunk { text: String },
    ToolActivity { tool: String, detail: String },
    Usage { snapshot: UsageSnapshot },
    Ignored,
}

/// Parses an ACP `session/update` payload into a typed adapter event.
///
/// Token counts that are not explicitly reported remain `None` (unknown); context-window
/// occupancy (`used` / `size`) is never misreported as cumulative token usage.
pub fn parse_session_update(update: &Value) -> ParsedUpdate {
    let Some(kind) = update.get("sessionUpdate").and_then(Value::as_str) else {
        return ParsedUpdate::Ignored;
    };
    match kind {
        "agent_message_chunk" => {
            if let Some(text) = extract_content_text(&update["content"]) {
                ParsedUpdate::AgentMessageChunk { text }
            } else {
                ParsedUpdate::Ignored
            }
        }
        "tool_call" | "tool_call_update" => {
            let tool = update
                .get("kind")
                .or_else(|| update.get("name"))
                .or_else(|| update.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("tool");
            let status = update.get("status").and_then(Value::as_str).unwrap_or(kind);
            let title = update.get("title").and_then(Value::as_str).unwrap_or("");
            let detail = if title.is_empty() {
                status.to_owned()
            } else {
                format!("{status}: {}", title.chars().take(200).collect::<String>())
            };
            ParsedUpdate::ToolActivity {
                tool: tool.chars().take(64).collect(),
                detail,
            }
        }
        "plan" | "plan_update" => {
            let count = update
                .get("entries")
                .and_then(Value::as_array)
                .map_or(0, Vec::len);
            ParsedUpdate::ToolActivity {
                tool: "plan".to_owned(),
                detail: format!("{kind} ({count} entries)"),
            }
        }
        "usage_update" => {
            // ACP v1 usage_update carries context-window occupancy (`used`, `size`), not
            // cumulative token counts. Only populate token counts when explicitly provided.
            let meta_usage = update
                .get("_meta")
                .and_then(|meta| meta.get("usage").or_else(|| meta.get("tokenUsage")));
            let source = meta_usage.unwrap_or(update);
            let input_tokens = source
                .get("inputTokens")
                .or_else(|| source.get("input_tokens"))
                .and_then(Value::as_u64);
            let output_tokens = source
                .get("outputTokens")
                .or_else(|| source.get("output_tokens"))
                .and_then(Value::as_u64);
            let total_tokens = source
                .get("totalTokens")
                .or_else(|| source.get("total_tokens"))
                .and_then(Value::as_u64);
            if input_tokens.is_some() || output_tokens.is_some() || total_tokens.is_some() {
                ParsedUpdate::Usage {
                    snapshot: UsageSnapshot {
                        input_tokens,
                        output_tokens,
                        total_tokens,
                    },
                }
            } else {
                ParsedUpdate::Ignored
            }
        }
        _ => ParsedUpdate::Ignored,
    }
}

fn extract_content_text(content: &Value) -> Option<String> {
    if let Some(text) = content.as_str() {
        return Some(text.to_owned());
    }
    if let Some(obj) = content.as_object()
        && obj.get("type").and_then(Value::as_str) == Some("text")
        && let Some(text) = obj.get("text").and_then(Value::as_str)
    {
        return Some(text.to_owned());
    }
    None
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinalAnswer {
    status: FinalResultStatus,
    summary: String,
}

fn validate_final_answer(raw: &str) -> Option<FinalResult> {
    let answer: FinalAnswer = serde_json::from_str(raw.trim()).ok()?;
    if answer.summary.trim().is_empty() || answer.summary.len() > MAX_SUMMARY {
        return None;
    }
    Some(FinalResult {
        status: answer.status,
        summary: answer.summary,
    })
}

/// Extracts and validates a Symphony [`FinalResult`] from accumulated ACP agent text.
///
/// Accepts either a raw JSON object or a trailing JSON object / fenced `json` block.
pub fn parse_final_result(text: &str) -> Option<FinalResult> {
    let trimmed = text.trim();
    if let Some(valid) = validate_final_answer(trimmed) {
        return Some(valid);
    }
    // Check fenced code blocks from last to first.
    if let Some(block) = trimmed.rsplit("```").nth(1) {
        let candidate = block
            .trim_start_matches("json")
            .trim_start_matches("JSON")
            .trim();
        if let Some(valid) = validate_final_answer(candidate) {
            return Some(valid);
        }
    }
    // Fallback: try parsing the trailing `{ ... }` JSON object if present.
    let end = trimmed.rfind('}')?;
    let slice = &trimmed[..=end];
    for (idx, ch) in slice.rmatch_indices('{') {
        let _ = ch;
        if let Some(valid) = validate_final_answer(&slice[idx..]) {
            return Some(valid);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_raw_and_fenced_final_result() {
        let raw = r#"{"status":"ready_for_review","summary":"implemented"}"#;
        let parsed = parse_final_result(raw).unwrap();
        assert_eq!(parsed.status, FinalResultStatus::ReadyForReview);
        assert_eq!(parsed.summary, "implemented");

        let fenced = "Work done.\n```json\n{\"status\":\"continue\",\"summary\":\"next\"}\n```";
        let parsed = parse_final_result(fenced).unwrap();
        assert_eq!(parsed.status, FinalResultStatus::Continue);
        assert_eq!(parsed.summary, "next");
    }

    #[test]
    fn usage_update_never_fabricates_tokens_from_context_window() {
        let ctx_only = json!({"sessionUpdate": "usage_update", "used": 1024, "size": 1048576});
        assert_eq!(parse_session_update(&ctx_only), ParsedUpdate::Ignored);

        let with_tokens = json!({
            "sessionUpdate": "usage_update",
            "used": 1024,
            "size": 1048576,
            "_meta": {"usage": {"inputTokens": 100, "outputTokens": 50}}
        });
        assert_eq!(
            parse_session_update(&with_tokens),
            ParsedUpdate::Usage {
                snapshot: UsageSnapshot {
                    input_tokens: Some(100),
                    output_tokens: Some(50),
                    total_tokens: None,
                }
            }
        );
    }

    #[test]
    fn permission_denial_prefers_reject_once_and_never_allows() {
        let params: PermissionRequestParams = serde_json::from_value(json!({
            "sessionId": "s1",
            "toolCall": {"title": "bash"},
            "options": [
                {"optionId": "a1", "kind": "allow_once"},
                {"optionId": "r1", "kind": "reject_once"},
                {"optionId": "r2", "kind": "reject_always"}
            ]
        }))
        .unwrap();
        assert_eq!(
            deny_permission_response(&params),
            json!({"outcome": {"outcome": "selected", "optionId": "r1"}})
        );

        let allow_only: PermissionRequestParams = serde_json::from_value(json!({
            "sessionId": "s1",
            "toolCall": {"title": "bash"},
            "options": [{"optionId": "a1", "kind": "allow_once"}]
        }))
        .unwrap();
        assert_eq!(
            deny_permission_response(&allow_only),
            json!({"outcome": {"outcome": "cancelled"}})
        );
    }

    #[test]
    fn classifies_acp_errors() {
        assert!(matches!(
            classify_rpc_error(-32000, "Authentication required", &Value::Null),
            AgentError::Authentication { .. }
        ));
        assert!(matches!(
            classify_rpc_error(-32601, "Method not found", &Value::Null),
            AgentError::Unsupported { .. }
        ));
        assert!(matches!(
            classify_rpc_error(-32602, "Unknown model ID: foo", &Value::Null),
            AgentError::Unsupported { .. }
        ));
        assert!(matches!(
            classify_rpc_error(
                -32602,
                "Invalid params: model not found: opencode/no-such-model",
                &Value::Null
            ),
            AgentError::Unsupported { .. }
        ));
        assert!(matches!(
            classify_rpc_error(
                -32602,
                "Invalid params: effort not found: ultra",
                &Value::Null
            ),
            AgentError::Unsupported { .. }
        ));
        assert!(matches!(
            classify_rpc_error(-32603, "Internal error", &Value::Null),
            AgentError::Transient { .. }
        ));
        assert!(matches!(
            classify_rpc_error(-32099, "Fatal task failure", &Value::Null),
            AgentError::Permanent { .. }
        ));
    }
}
