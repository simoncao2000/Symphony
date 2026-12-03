use chrono::{DateTime, Utc};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use symphony_core::agent::{AgentError, FinalResult, FinalResultStatus, UsageSnapshot};

const MAX_SUMMARY: usize = 4096;

pub(super) fn final_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "status": {"type": "string", "enum": ["continue", "ready_for_review", "blocked"]},
            "summary": {"type": "string", "minLength": 1, "maxLength": MAX_SUMMARY}
        },
        "required": ["status", "summary"],
        "additionalProperties": false
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FinalAnswer {
    status: FinalResultStatus,
    summary: String,
}

pub(super) fn final_answer(text: &str) -> Option<FinalResult> {
    let answer: FinalAnswer = serde_json::from_str(text).ok()?;
    if answer.summary.trim().is_empty() || answer.summary.len() > MAX_SUMMARY {
        return None;
    }
    Some(FinalResult {
        status: answer.status,
        summary: answer.summary,
    })
}

pub(super) fn decode<T: DeserializeOwned>(value: Value, method: &str) -> Result<T, AgentError> {
    serde_json::from_value(value).map_err(|_| protocol(format!("invalid {method} payload")))
}

pub(super) fn protocol(message: impl Into<String>) -> AgentError {
    AgentError::ProtocolMismatch {
        message: message.into(),
    }
}

pub(super) fn retry(message: impl Into<String>) -> AgentError {
    AgentError::Transient {
        message: message.into(),
    }
}

#[derive(Deserialize)]
pub(super) struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default)]
    pub data: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnError {
    message: String,
    #[serde(default)]
    codex_error_info: Value,
}

impl TurnError {
    pub(super) fn classify(self) -> AgentError {
        classify(None, &self.message, &self.codex_error_info)
    }
}

fn timestamp(value: &Value) -> Option<DateTime<Utc>> {
    if let Some(seconds) = value.as_i64() {
        return DateTime::from_timestamp(seconds, 0);
    }
    DateTime::parse_from_rfc3339(value.as_str()?)
        .ok()
        .map(|time| time.to_utc())
}

pub(super) fn classify(code: Option<i64>, message: &str, data: &Value) -> AgentError {
    let info = data.get("codexErrorInfo").unwrap_or(data);
    let kind = info
        .as_str()
        .or_else(|| info.as_object()?.keys().next().map(String::as_str));
    let http_status = info
        .as_object()
        .and_then(|object| object.values().next())
        .and_then(|value| value["httpStatusCode"].as_i64())
        .or(code);
    let normalized = message.to_ascii_lowercase();
    let message: String = message.chars().take(512).collect();
    match (kind, http_status) {
        (Some("unauthorized"), _) | (_, Some(401)) => AgentError::Authentication { message },
        (Some("modelNotFound"), _) | (_, Some(-32601)) => AgentError::Unsupported { message },
        (
            Some(
                "usageLimitExceeded"
                | "rateLimitExceeded"
                | "apiKeySpendLimitExceeded"
                | "projectSpendLimitExceeded"
                | "organizationSpendLimitExceeded",
            ),
            _,
        )
        | (_, Some(429)) => {
            let reset_at = timestamp(&data["resetAt"]).or_else(|| timestamp(&data["resetsAt"]));
            AgentError::RateLimited { reset_at, message }
        }
        (
            Some(
                "sandboxError"
                | "tooManyDenials"
                | "inferenceHookDenied"
                | "cyberPolicy"
                | "bioPolicy",
            ),
            _,
        )
        | (_, Some(403)) => AgentError::PermissionDenied { message },
        (_, Some(-32603)) if normalized.contains("sandbox-exec") => {
            AgentError::PermissionDenied { message }
        }
        (_, Some(-32603))
            if normalized.contains("not logged in") || normalized.contains("authenticat") =>
        {
            AgentError::Authentication { message }
        }
        (_, Some(-32700 | -32600 | -32602)) => protocol(message),
        (
            Some(
                "internalServerError"
                | "serverOverloaded"
                | "responseStreamDisconnected"
                | "httpConnectionFailed"
                | "responseStreamConnectionFailed"
                | "responseTooManyFailedAttempts"
                | "policyCapacityUnavailable"
                | "flexUnavailable",
            ),
            _,
        )
        | (_, Some(-32603 | 500..=599)) => retry(message),
        _ => AgentError::Permanent { message },
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadNotice {
    pub thread: Thread,
}

#[derive(Deserialize)]
pub(super) struct Thread {
    pub id: String,
    pub cwd: std::path::PathBuf,
    pub ephemeral: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ThreadReply {
    pub thread: Thread,
    pub cwd: std::path::PathBuf,
    pub model: String,
    pub model_provider: String,
    pub reasoning_effort: String,
    pub approval_policy: String,
    pub sandbox: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct InTurn<T> {
    pub thread_id: String,
    pub turn_id: String,
    #[serde(flatten)]
    pub payload: T,
}

#[derive(Deserialize)]
pub(super) struct ItemNotice {
    pub item: Item,
}

#[derive(Deserialize)]
pub(super) struct Item {
    #[serde(rename = "type")]
    pub kind: String,
    pub phase: Option<String>,
    pub text: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct Delta {
    pub delta: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct UsageNotice {
    pub token_usage: TokenUsage,
}

#[derive(Deserialize)]
pub(super) struct TokenUsage {
    #[serde(default)]
    pub total: TokenCounts,
    #[serde(default, rename = "last")]
    _last: Option<TokenCounts>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TokenCounts {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    total_tokens: Option<u64>,
}

impl From<TokenCounts> for UsageSnapshot {
    fn from(counts: TokenCounts) -> Self {
        Self {
            input_tokens: counts.input_tokens,
            output_tokens: counts.output_tokens,
            total_tokens: counts.total_tokens,
        }
    }
}

#[derive(Deserialize)]
pub(super) struct TurnReply {
    pub turn: Turn,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TurnNotice {
    pub thread_id: String,
    pub turn: Turn,
}

#[derive(Deserialize)]
pub(super) struct Turn {
    pub id: String,
    pub status: TurnStatus,
    pub error: Option<TurnError>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum TurnStatus {
    Completed,
    Failed,
    Interrupted,
    InProgress,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RateLimits {
    rate_limits: RateSnapshot,
    rate_limits_by_limit_id: Option<std::collections::BTreeMap<String, RateSnapshot>>,
    ordinary_usage_allowed: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RateSnapshot {
    primary: Option<RateWindow>,
    secondary: Option<RateWindow>,
    rate_limit_reached_type: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RateWindow {
    used_percent: f64,
    resets_at: Option<i64>,
}

impl RateLimits {
    pub(super) fn active(&self, now: DateTime<Utc>) -> (bool, Option<DateTime<Utc>>) {
        let mut active = self.ordinary_usage_allowed == Some(false);
        let mut reset = None;
        let snapshots = std::iter::once(&self.rate_limits).chain(
            self.rate_limits_by_limit_id
                .iter()
                .flat_map(|limits| limits.values()),
        );
        for snapshot in snapshots {
            active |= snapshot.rate_limit_reached_type.is_some();
            for window in snapshot.primary.iter().chain(&snapshot.secondary) {
                let ends = window
                    .resets_at
                    .and_then(|seconds| DateTime::from_timestamp(seconds, 0));
                if window.used_percent >= 100.0 && ends.is_none_or(|ends| ends > now) {
                    active = true;
                    reset = reset.max(ends);
                }
            }
        }
        (active, reset)
    }
}
