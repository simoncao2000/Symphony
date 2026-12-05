use std::{collections::VecDeque, time::Duration};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use symphony_core::{
    AgentError, BoxFuture, ProviderLimitSnapshot, ProviderLimitWindow, Session, SessionEvent,
    TurnInput, TurnOutcome, UsageSnapshot, agent::FinalResult,
};
use tokio::time::timeout;

use super::{authentication, process::Process, protocol, transient, unsupported};

pub(super) struct ClaudeSession {
    process: Process,
    id: String,
    generation: u64,
    deadline: Duration,
    native_approval: Option<String>,
    turns: u64,
    active: Option<String>,
    stopped: bool,
    pending: VecDeque<SessionEvent>,
    failure: Option<AgentError>,
}

impl ClaudeSession {
    pub(super) fn new(
        process: Process,
        id: String,
        generation: u64,
        deadline: Duration,
        native_approval: Option<String>,
    ) -> Self {
        Self {
            process,
            pending: VecDeque::from([SessionEvent::ThreadStarted {
                thread_id: id.clone(),
            }]),
            id,
            generation,
            deadline,
            native_approval,
            turns: 0,
            active: None,
            stopped: false,
            failure: None,
        }
    }

    fn complete(&mut self, outcome: TurnOutcome) {
        if let Some(turn_id) = self.active.take() {
            self.pending.push_back(SessionEvent::TurnCompleted {
                thread_id: self.id.clone(),
                turn_id,
                outcome,
            });
        }
        self.failure = None;
    }

    async fn handle(&mut self, frame: Value) -> Result<(), AgentError> {
        if self.active.is_none() {
            return Ok(());
        }
        if frame["session_id"].as_str().is_some_and(|id| id != self.id) {
            return Err(protocol("Claude Code emitted an event for another session"));
        }
        if let Some(observed) = parse_rate_limit_event(&frame, Utc::now()) {
            self.pending.push_back(SessionEvent::RateLimitUpdated {
                reset_at: observed.reset_at,
                detail: observed.detail,
                active: observed.active,
                limits: observed.limits.clone(),
            });
            if let Some(error) = observed.error {
                self.failure = Some(error);
            }
        }
        match frame["type"].as_str() {
            Some("assistant") => {
                if let Some(error) = frame["error"].as_str() {
                    if self.failure.is_none() {
                        self.failure = Some(classify(error));
                    }
                    return Ok(());
                }
                if let Some(content) = frame["message"]["content"].as_array() {
                    for block in content {
                        let event = match block["type"].as_str() {
                            Some("text") => {
                                block["text"]
                                    .as_str()
                                    .map(|text| SessionEvent::OutputDelta {
                                        text: text.to_owned(),
                                    })
                            }
                            Some("tool_use") => {
                                block["name"]
                                    .as_str()
                                    .map(|tool| SessionEvent::ToolActivity {
                                        tool: tool.to_owned(),
                                        detail: "Claude Code requested a tool".into(),
                                    })
                            }
                            _ => None,
                        };
                        self.pending.extend(event);
                    }
                }
            }
            Some("result") => {
                self.pending.push_back(SessionEvent::UsageUpdated {
                    thread_id: self.id.clone(),
                    snapshot: usage(&frame["modelUsage"]),
                });
                let outcome = if let Some(error) = self.failure.take() {
                    TurnOutcome::Failed { error }
                } else if frame["subtype"] != "success" || frame["is_error"] != false {
                    TurnOutcome::Failed {
                        error: result_error(&frame),
                    }
                } else {
                    match serde_json::from_value::<FinalResult>(frame["structured_output"].clone())
                    {
                        Ok(final_result)
                            if !final_result.summary.trim().is_empty()
                                && final_result.summary.chars().count() <= 4096 =>
                        {
                            TurnOutcome::Completed { final_result }
                        }
                        _ => TurnOutcome::Failed {
                            error: protocol("missing or invalid Claude Code structured result"),
                        },
                    }
                };
                self.complete(outcome);
            }
            Some("control_request") if frame["request"]["subtype"] == "can_use_tool" => {
                let request_id = frame["request_id"]
                    .as_str()
                    .ok_or_else(|| protocol("Claude Code permission request has no ID"))?;
                let tool = frame["request"]["tool_name"].as_str().unwrap_or("tool");
                let input = &frame["request"]["input"];
                let fingerprint = input.is_object().then(|| {
                    let operation = json!(["claude-code", tool, input]);
                    symphony_core::WorkflowDigest::from_bytes(operation.to_string().as_bytes())
                        .to_string()
                });
                if fingerprint.is_some() && self.native_approval == fingerprint {
                    self.native_approval = None;
                    self.process
                        .send(json!({
                            "type": "control_response",
                            "response": {
                                "subtype": "success", "request_id": request_id,
                                "response": {"behavior": "allow", "updatedInput": input}
                            }
                        }))
                        .await?;
                } else {
                    let target = input["command"]
                        .as_str()
                        .or_else(|| input["file_path"].as_str())
                        .unwrap_or("");
                    let detail = format!(
                        "Claude Code permission requested for {tool} {}",
                        target.chars().take(256).collect::<String>()
                    );
                    self.pending.push_back(SessionEvent::ApprovalRequested {
                        request_id: request_id.to_owned(),
                        detail,
                        fingerprint,
                    });
                }
            }
            Some("control_request") => {
                return Err(super::denied(
                    "Claude Code unexpectedly requested host interaction",
                ));
            }
            _ => {}
        }
        Ok(())
    }
}

impl Session for ClaudeSession {
    fn session_id(&self) -> &str {
        &self.id
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn start_turn(&mut self, input: TurnInput) -> BoxFuture<'_, Result<String, AgentError>> {
        Box::pin(async move {
            if self.active.is_some() || self.stopped {
                return Err(AgentError::Permanent {
                    message: "Claude Code session already has an active turn or is closed".into(),
                });
            }
            let prompt = match input {
                TurnInput::Initial {
                    prompt,
                    controller_feedback: Some(feedback),
                } => {
                    format!("{prompt}\n\nController feedback:\n{feedback}")
                }
                TurnInput::Initial {
                    prompt,
                    controller_feedback: None,
                } => prompt,
                TurnInput::Continuation { guidance } => guidance,
            };
            // Symphony's worker owns the task and session turn budgets.
            let frame = json!({
                "type": "user",
                "session_id": self.id,
                "message": {"role": "user", "content": prompt},
                "parent_tool_use_id": null
            });
            let result = timeout(self.deadline, self.process.send(frame))
                .await
                .unwrap_or_else(|_| Err(transient("Claude Code turn send timed out")));
            if let Err(error) = result {
                self.stopped = true;
                self.process.close(false).await?;
                return Err(error);
            }
            self.turns += 1;
            let launch = self
                .process
                .scratch
                .path()
                .file_name()
                .expect("scratch name");
            let turn_id = format!("{}-{}", launch.to_string_lossy(), self.turns);
            self.active = Some(turn_id.clone());
            self.pending.push_back(SessionEvent::TurnStarted {
                thread_id: self.id.clone(),
                turn_id: turn_id.clone(),
            });
            Ok(turn_id)
        })
    }

    fn next_event(&mut self) -> BoxFuture<'_, Option<SessionEvent>> {
        Box::pin(async move {
            loop {
                if let Some(event) = self.pending.pop_front() {
                    return Some(event);
                }
                if self.stopped {
                    return None;
                }
                let result = match self.process.read().await {
                    Ok(frame) => self.handle(frame).await,
                    Err(error) => Err(error),
                };
                if let Err(error) = result {
                    self.stopped = true;
                    return Some(SessionEvent::TransportFailed {
                        error: self.failure.take().unwrap_or(error),
                    });
                }
            }
        })
    }

    fn interrupt(&mut self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async move {
            self.stopped = true;
            self.process.close(false).await?;
            self.complete(TurnOutcome::Interrupted {
                reason: "Claude Code process group canceled".into(),
            });
            Ok(())
        })
    }

    fn decline_approval(&mut self, request_id: String) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async move {
            // Claude Code's native permission denial. The model sees the message and continues.
            self.process
                .send(json!({
                    "type": "control_response",
                    "response": {
                        "subtype": "success", "request_id": request_id,
                        "response": {
                            "behavior": "deny",
                            "message": "Declined by Symphony. Continue inside the sandbox without this escalation."
                        }
                    }
                }))
                .await
        })
    }

    fn close<'a>(mut self: Box<Self>) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async move {
            self.process
                .close(!self.stopped && self.active.is_none())
                .await
        })
    }
}

// Streaming results report cumulative modelUsage. The separate usage field is per turn.
fn usage(frame: &Value) -> UsageSnapshot {
    let Some(models) = frame.as_object().filter(|models| !models.is_empty()) else {
        return UsageSnapshot::default();
    };
    let input_tokens = models.values().try_fold(0u64, |sum, model| {
        sum.checked_add(model["inputTokens"].as_u64()?)?
            .checked_add(model["cacheCreationInputTokens"].as_u64()?)?
            .checked_add(model["cacheReadInputTokens"].as_u64()?)
    });
    let output_tokens = models.values().try_fold(0u64, |sum, model| {
        sum.checked_add(model["outputTokens"].as_u64()?)
    });
    UsageSnapshot {
        input_tokens,
        output_tokens,
        total_tokens: input_tokens
            .zip(output_tokens)
            .and_then(|(input, output)| input.checked_add(output)),
    }
}

pub(super) struct ClaudeRateLimitEvent {
    pub(super) reset_at: Option<DateTime<Utc>>,
    pub(super) detail: String,
    pub(super) active: bool,
    pub(super) limits: Option<ProviderLimitSnapshot>,
    pub(super) error: Option<AgentError>,
}

fn parse_claude_window(name: &str, obj: &Value) -> Option<ProviderLimitWindow> {
    let used_percent = obj
        .get("utilization")
        .and_then(Value::as_f64)
        .filter(|u| u.is_finite() && *u >= 0.0)
        .map(|u| u * 100.0);
    let resets_at = obj
        .get("resetsAt")
        .or_else(|| obj.get("resets_at"))
        .and_then(Value::as_i64)
        .and_then(|seconds| DateTime::from_timestamp(seconds, 0));
    let status = obj
        .get("status")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    if used_percent.is_none() && resets_at.is_none() && status.is_none() {
        return None;
    }
    let window_duration_mins =
        obj.get("windowDurationMins")
            .and_then(Value::as_u64)
            .or(match name {
                "five_hour" => Some(300),
                "seven_day" | "seven_day_overage_included" => Some(10_080),
                _ => None,
            });
    Some(ProviderLimitWindow {
        name: name.to_owned(),
        used_percent,
        window_duration_mins,
        resets_at,
        status,
    })
}

pub(super) fn parse_rate_limit_event(
    frame: &Value,
    observed_at: DateTime<Utc>,
) -> Option<ClaudeRateLimitEvent> {
    if frame["type"] != "rate_limit_event" {
        return None;
    }
    let info = &frame["rate_limit_info"];
    if !info.is_object() {
        return None;
    }
    let status = info["status"].as_str();
    let reset_at = info["resetsAt"]
        .as_i64()
        .and_then(|seconds| DateTime::from_timestamp(seconds, 0));

    let mut windows = Vec::new();
    if let Some(unified) = info.get("unifiedWindows").and_then(Value::as_object) {
        let preferred_order = ["five_hour", "seven_day", "seven_day_overage_included"];
        for key in preferred_order {
            if let Some(entry) = unified.get(key)
                && let Some(window) = parse_claude_window(key, entry)
            {
                windows.push(window);
            }
        }
        let mut extra_keys: Vec<&String> = unified
            .keys()
            .filter(|k| !preferred_order.contains(&k.as_str()))
            .collect();
        extra_keys.sort();
        for key in extra_keys {
            if let Some(entry) = unified.get(key)
                && let Some(window) = parse_claude_window(key, entry)
            {
                windows.push(window);
            }
        }
    }

    let top_name = info["rateLimitType"].as_str().unwrap_or("default");
    if !windows.iter().any(|window| window.name == top_name)
        && let Some(window) = parse_claude_window(top_name, info)
    {
        windows.push(window);
    }

    let snapshot = (!windows.is_empty()).then(|| ProviderLimitSnapshot {
        windows,
        plan_type: None,
        advisory: true,
        source: "claude-code/rate_limit_event".to_owned(),
        observed_at,
    });

    match status {
        Some("rejected") => {
            let message = "Claude Code reported a rejected rate limit".to_owned();
            Some(ClaudeRateLimitEvent {
                reset_at,
                detail: message.clone(),
                active: true,
                limits: snapshot.clone(),
                error: Some(AgentError::RateLimited {
                    reset_at,
                    message,
                    limits: snapshot.map(Box::new),
                }),
            })
        }
        Some(st @ ("allowed" | "allowed_warning")) => {
            if snapshot.is_none() && reset_at.is_none() {
                return None;
            }
            Some(ClaudeRateLimitEvent {
                reset_at,
                detail: format!("Claude Code advisory rate limit status: {st}"),
                active: false,
                limits: snapshot,
                error: None,
            })
        }
        _ => None,
    }
}

pub(super) fn rate_limit(frame: &Value) -> Option<AgentError> {
    parse_rate_limit_event(frame, Utc::now()).and_then(|event| event.error)
}

fn result_error(frame: &Value) -> AgentError {
    match frame["api_error_status"].as_u64() {
        Some(401 | 403) => return authentication(),
        Some(429) => return classify("rate_limit"),
        Some(408 | 500..=599) => {
            return transient("Claude Code API timed out or failed temporarily");
        }
        _ => {}
    }
    let details = frame["errors"]
        .as_array()
        .and_then(|errors| errors.first())
        .and_then(Value::as_str)
        .or_else(|| frame["result"].as_str())
        .unwrap_or_default();
    classify(details)
}

pub(super) fn classify(code: &str) -> AgentError {
    let code = code.to_ascii_lowercase();
    if [
        "authentication",
        "not logged in",
        "login required",
        "invalid api key",
        "unauthorized",
    ]
    .iter()
    .any(|label| code.contains(label))
    {
        authentication()
    } else if [
        "unsupported",
        "model not found",
        "invalid model",
        "invalid effort",
        "unknown control",
    ]
    .iter()
    .any(|label| code.contains(label))
    {
        unsupported("Claude Code rejected the requested capability")
    } else if code.contains("rate_limit") || code.contains("rate limit") {
        AgentError::RateLimited {
            reset_at: None,
            message: "Claude Code rate limited the request".into(),
            limits: None,
        }
    } else if [
        "overloaded",
        "timeout",
        "timed out",
        "server_error",
        "connection",
        "temporarily",
    ]
    .iter()
    .any(|label| code.contains(label))
    {
        transient("Claude Code reported a temporary failure")
    } else {
        AgentError::Permanent {
            message: "Claude Code reported a terminal failure".into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;

    use super::*;

    #[test]
    fn claude_rate_limit_event_parses_allowed_warning_and_unified_windows() {
        let now = Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap();
        let frame = json!({
            "type": "rate_limit_event",
            "rate_limit_info": {
                "status": "allowed_warning",
                "rateLimitType": "five_hour",
                "utilization": 0.85,
                "resetsAt": 1_800_000_000,
                "unifiedWindows": {
                    "five_hour": {
                        "status": "allowed_warning",
                        "utilization": 0.85,
                        "resetsAt": 1_800_000_000
                    },
                    "seven_day": {
                        "status": "allowed",
                        "utilization": 0.42,
                        "resetsAt": 1_800_500_000
                    },
                    "seven_day_overage_included": {
                        "status": "allowed",
                        "utilization": 0.40,
                        "resetsAt": 1_800_500_000
                    }
                }
            }
        });
        let event = parse_rate_limit_event(&frame, now).expect("parsed rate_limit_event");
        assert!(
            !event.active,
            "allowed_warning must stay advisory/non-active"
        );
        assert!(
            event.error.is_none(),
            "allowed_warning must not fail the turn"
        );
        let snapshot = event.limits.expect("advisory limits snapshot");
        assert!(snapshot.advisory);
        assert_eq!(snapshot.source, "claude-code/rate_limit_event");
        assert_eq!(snapshot.windows.len(), 3);
        assert_eq!(snapshot.windows[0].name, "five_hour");
        assert_eq!(snapshot.windows[0].used_percent, Some(85.0));
        assert_eq!(snapshot.windows[0].window_duration_mins, Some(300));
        assert_eq!(
            snapshot.windows[0].status.as_deref(),
            Some("allowed_warning")
        );
        assert_eq!(snapshot.windows[1].name, "seven_day");
        assert_eq!(snapshot.windows[1].used_percent, Some(42.0));
        assert_eq!(snapshot.windows[1].window_duration_mins, Some(10_080));
        assert_eq!(snapshot.windows[2].name, "seven_day_overage_included");
        assert_eq!(snapshot.windows[2].used_percent, Some(40.0));
    }

    #[test]
    fn claude_rate_limit_event_rejected_triggers_rate_limited_with_limits() {
        let now = Utc.with_ymd_and_hms(2026, 12, 4, 15, 0, 0).unwrap();
        let frame = json!({
            "type": "rate_limit_event",
            "rate_limit_info": {
                "status": "rejected",
                "rateLimitType": "five_hour",
                "utilization": 1.0,
                "resetsAt": 1_800_000_000
            }
        });
        let event = parse_rate_limit_event(&frame, now).expect("rejected event");
        assert!(event.active);
        match event.error {
            Some(AgentError::RateLimited {
                reset_at: Some(reset),
                limits: Some(limits),
                ..
            }) => {
                assert_eq!(reset.timestamp(), 1_800_000_000);
                assert!(limits.advisory);
                assert_eq!(limits.windows[0].used_percent, Some(100.0));
            }
            other => panic!("expected AgentError::RateLimited with limits, got {other:?}"),
        }
    }
}
