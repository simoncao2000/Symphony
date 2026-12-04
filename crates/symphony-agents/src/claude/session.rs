use std::{collections::VecDeque, time::Duration};

use chrono::DateTime;
use serde_json::{Value, json};
use symphony_core::{
    AgentError, BoxFuture, Session, SessionEvent, TurnInput, TurnOutcome, UsageSnapshot,
    agent::FinalResult,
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
        if let Some(error) = rate_limit(&frame) {
            if let AgentError::RateLimited { reset_at, message } = &error {
                self.pending.push_back(SessionEvent::RateLimitUpdated {
                    reset_at: *reset_at,
                    detail: message.clone(),
                });
            }
            self.failure = Some(error);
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

pub(super) fn rate_limit(frame: &Value) -> Option<AgentError> {
    let info = &frame["rate_limit_info"];
    (frame["type"] == "rate_limit_event" && info["status"] == "rejected").then(|| {
        AgentError::RateLimited {
            reset_at: info["resetsAt"]
                .as_i64()
                .and_then(|seconds| DateTime::from_timestamp(seconds, 0)),
            message: "Claude Code reported a rejected rate limit".into(),
        }
    })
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
