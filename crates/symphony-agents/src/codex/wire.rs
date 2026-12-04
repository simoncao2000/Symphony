use chrono::{DateTime, Utc};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use symphony_core::{
    agent::{AgentError, FinalResult, FinalResultStatus, UsageSnapshot},
    policy::{ProviderLimitSnapshot, ProviderLimitWindow},
};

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
            AgentError::RateLimited {
                reset_at,
                message,
                limits: None,
            }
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
    #[serde(default)]
    rate_limits: Option<RateSnapshot>,
    rate_limits_by_limit_id: Option<std::collections::BTreeMap<String, RateSnapshot>>,
    ordinary_usage_allowed: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RateSnapshot {
    limit_id: Option<String>,
    plan_type: Option<String>,
    primary: Option<RateWindow>,
    secondary: Option<RateWindow>,
    rate_limit_reached_type: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RateWindow {
    used_percent: Option<f64>,
    window_duration_mins: Option<u64>,
    resets_at: Option<i64>,
}

impl RateWindow {
    fn to_limit_window(
        &self,
        name: String,
        reached_type: Option<&str>,
    ) -> Option<ProviderLimitWindow> {
        let used_percent = self.used_percent.filter(|pct| pct.is_finite());
        let resets_at = self
            .resets_at
            .and_then(|seconds| DateTime::from_timestamp(seconds, 0));
        if used_percent.is_none() && self.window_duration_mins.is_none() && resets_at.is_none() {
            return None;
        }
        let status = if used_percent.is_some_and(|pct| pct >= 100.0) {
            Some(reached_type.unwrap_or("reached").to_owned())
        } else {
            None
        };
        Some(ProviderLimitWindow {
            name,
            used_percent,
            window_duration_mins: self.window_duration_mins,
            resets_at,
            status,
        })
    }
}

impl RateLimits {
    pub(super) fn active(&self, now: DateTime<Utc>) -> (bool, Option<DateTime<Utc>>) {
        let mut active = self.ordinary_usage_allowed == Some(false);
        let mut reset = None;
        let snapshots = self.rate_limits.iter().chain(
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
                if window.used_percent.is_some_and(|pct| pct >= 100.0)
                    && ends.is_none_or(|ends| ends > now)
                {
                    active = true;
                    reset = reset.max(ends);
                }
            }
        }
        (active, reset)
    }

    pub(super) fn to_limit_snapshot(
        &self,
        source: &str,
        observed_at: DateTime<Utc>,
    ) -> Option<ProviderLimitSnapshot> {
        let mut windows = Vec::new();
        let mut plan_type: Option<String> = None;
        let mut primary_limit_id: Option<&str> = None;

        if let Some(snapshot) = &self.rate_limits {
            primary_limit_id = snapshot.limit_id.as_deref();
            if plan_type.is_none() {
                plan_type.clone_from(&snapshot.plan_type);
            }
            if let Some(window) = &snapshot.primary
                && let Some(parsed) = window.to_limit_window(
                    "primary".to_owned(),
                    snapshot.rate_limit_reached_type.as_deref(),
                )
            {
                windows.push(parsed);
            }
            if let Some(window) = &snapshot.secondary
                && let Some(parsed) = window.to_limit_window(
                    "secondary".to_owned(),
                    snapshot.rate_limit_reached_type.as_deref(),
                )
            {
                windows.push(parsed);
            }
        }

        if let Some(by_id) = &self.rate_limits_by_limit_id {
            for (limit_id, snapshot) in by_id {
                if primary_limit_id.is_some_and(|id| id == limit_id.as_str()) {
                    continue;
                }
                if plan_type.is_none() {
                    plan_type.clone_from(&snapshot.plan_type);
                }
                if let Some(window) = &snapshot.primary
                    && let Some(parsed) = window.to_limit_window(
                        format!("{limit_id}:primary"),
                        snapshot.rate_limit_reached_type.as_deref(),
                    )
                {
                    windows.push(parsed);
                }
                if let Some(window) = &snapshot.secondary
                    && let Some(parsed) = window.to_limit_window(
                        format!("{limit_id}:secondary"),
                        snapshot.rate_limit_reached_type.as_deref(),
                    )
                {
                    windows.push(parsed);
                }
            }
        }

        if windows.is_empty() {
            return None;
        }
        Some(ProviderLimitSnapshot {
            windows,
            plan_type,
            advisory: true,
            source: source.to_owned(),
            observed_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn codex_rate_limits_read_populates_sub_100_percent_snapshot() {
        let now = Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap();
        let raw = json!({
            "rateLimits": {
                "limitId": "codex",
                "planType": "plus",
                "primary": {
                    "usedPercent": 42.5,
                    "windowDurationMins": 300,
                    "resetsAt": 1_800_000_000
                },
                "secondary": {
                    "usedPercent": 12.0,
                    "windowDurationMins": 10080,
                    "resetsAt": 1_800_500_000
                }
            }
        });
        let parsed: RateLimits = decode(raw, "account/rateLimits/read").unwrap();
        let (active, reset_at) = parsed.active(now);
        assert!(!active);
        assert!(reset_at.is_none());

        let snapshot = parsed
            .to_limit_snapshot("codex/account/rateLimits/read", now)
            .expect("sub-100% windows must produce an advisory snapshot");
        assert!(snapshot.advisory);
        assert_eq!(snapshot.plan_type.as_deref(), Some("plus"));
        assert_eq!(snapshot.source, "codex/account/rateLimits/read");
        assert_eq!(snapshot.windows.len(), 2);
        assert_eq!(snapshot.windows[0].name, "primary");
        assert_eq!(snapshot.windows[0].used_percent, Some(42.5));
        assert_eq!(snapshot.windows[0].window_duration_mins, Some(300));
        assert_eq!(
            snapshot.windows[0].resets_at.map(|ts| ts.timestamp()),
            Some(1_800_000_000)
        );
        assert_eq!(snapshot.windows[1].name, "secondary");
        assert_eq!(snapshot.windows[1].used_percent, Some(12.0));
        assert_eq!(snapshot.windows[1].window_duration_mins, Some(10080));
    }

    #[test]
    fn codex_sparse_rate_limits_updated_does_not_fabricate_zero_percent() {
        let now = Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap();
        for raw in [
            json!({}),
            json!({"rateLimits": {}}),
            json!({"rateLimits": {"primary": {}, "secondary": {}}}),
        ] {
            let parsed: RateLimits = decode(raw, "account/rateLimits/updated").unwrap();
            let (active, _) = parsed.active(now);
            assert!(!active);
            assert!(
                parsed
                    .to_limit_snapshot("codex/account/rateLimits/updated", now)
                    .is_none(),
                "sparse update must not fabricate a snapshot or 0% utilization"
            );
        }
    }
}
