//! Generic ACP [`Session`] implementation over [`AcpTransport`].
//!
//! Manages turn lifecycle (`session/prompt`), streamed `session/update` mapping,
//! `session/request_permission` operator approval forwarding, `session/cancel`
//! notification handling, and bounded teardown.

use std::{collections::VecDeque, time::Duration};

use serde_json::json;
use symphony_core::{
    agent::{AgentError, Session, SessionEvent, TurnInput, TurnOutcome, UsageSnapshot},
    tracker::BoxFuture,
};

use super::{
    transport::{AcpTransport, Incoming},
    wire::{
        FINAL_RESULT_PROMPT_SUFFIX, ParsedUpdate, PermissionRequestParams, PromptResult,
        SessionUpdateNotification, classify_rpc_error, decode, denied, parse_final_result,
        parse_session_update, protocol, retry,
    },
};

const MAX_CONTINUATION_BYTES: usize = 4096;
const MAX_TURN_OUTPUT_BYTES: usize = 1024 * 1024;
const CLOSE_RPC_TIMEOUT: Duration = Duration::from_millis(500);

pub struct AcpSession {
    transport: Option<AcpTransport>,
    events: VecDeque<SessionEvent>,
    session_id: String,
    generation: u64,
    native_approval: Option<String>,
    provider: symphony_core::ProviderId,
    next_turn_seq: u64,
    turn: TurnState,
    /// Permission request answered with a native `reject_once` option.
    declined: Option<String>,
}

enum TurnState {
    Initial,
    BetweenTurns,
    Active(ActiveTurn),
    Terminal,
}

struct ActiveTurn {
    id: String,
    rpc_id: u64,
    output: String,
    output_truncated: bool,
    block: Option<String>,
    cancel_sent: bool,
    usage_reported: bool,
}

impl AcpSession {
    pub fn new(
        transport: AcpTransport,
        session_id: String,
        generation: u64,
        native_approval: Option<String>,
        provider: symphony_core::ProviderId,
    ) -> Self {
        Self {
            transport: Some(transport),
            events: VecDeque::from([SessionEvent::ThreadStarted {
                thread_id: session_id.clone(),
            }]),
            session_id,
            generation,
            native_approval,
            provider,
            next_turn_seq: 1,
            turn: TurnState::Initial,
            declined: None,
        }
    }

    fn transport(&mut self) -> Result<&mut AcpTransport, AgentError> {
        self.transport
            .as_mut()
            .ok_or_else(|| retry("ACP session closed"))
    }

    async fn start(&mut self, input: TurnInput) -> Result<String, AgentError> {
        let base_text = match (&self.turn, input) {
            (
                TurnState::Initial,
                TurnInput::Initial {
                    prompt,
                    controller_feedback,
                },
            ) => match controller_feedback {
                Some(feedback) => format!("{prompt}\n\nController feedback:\n{feedback}"),
                None => prompt,
            },
            (TurnState::BetweenTurns, TurnInput::Continuation { guidance })
                if guidance.len() <= MAX_CONTINUATION_BYTES =>
            {
                guidance
            }
            _ => {
                return Err(AgentError::Permanent {
                    message: "turn requires an idle session and the matching initial or bounded continuation input"
                        .into(),
                });
            }
        };

        let text = format!("{base_text}{FINAL_RESULT_PROMPT_SUFFIX}");
        // If sending session/prompt fails mid-flight, keep the session terminal.
        self.turn = TurnState::Terminal;
        let session_id = self.session_id.clone();
        let rpc_id = self
            .transport()?
            .send_request(
                "session/prompt",
                json!({
                    "sessionId": session_id,
                    "prompt": [{"type": "text", "text": text}],
                }),
            )
            .await?;

        let turn_id = format!("acp-turn-{}", self.next_turn_seq);
        self.next_turn_seq += 1;
        self.turn = TurnState::Active(ActiveTurn {
            id: turn_id.clone(),
            rpc_id,
            output: String::new(),
            output_truncated: false,
            block: None,
            cancel_sent: false,
            usage_reported: false,
        });
        self.events.push_back(SessionEvent::TurnStarted {
            thread_id: self.session_id.clone(),
            turn_id: turn_id.clone(),
        });
        Ok(turn_id)
    }

    async fn handle_incoming(
        &mut self,
        incoming: Incoming,
    ) -> Result<Option<SessionEvent>, AgentError> {
        match incoming {
            Incoming::Notification { method, params } => {
                if method != "session/update" {
                    return Ok(None);
                }
                let notice: SessionUpdateNotification = decode(params, "session/update")?;
                if notice.session_id != self.session_id {
                    return Ok(None);
                }
                match parse_session_update(&notice.update) {
                    ParsedUpdate::AgentMessageChunk { text } => {
                        if let TurnState::Active(turn) = &mut self.turn {
                            let remaining = MAX_TURN_OUTPUT_BYTES.saturating_sub(turn.output.len());
                            if remaining > 0 {
                                if text.len() <= remaining {
                                    turn.output.push_str(&text);
                                } else {
                                    let mut cut = remaining;
                                    while cut > 0 && !text.is_char_boundary(cut) {
                                        cut -= 1;
                                    }
                                    turn.output.push_str(&text[..cut]);
                                    turn.output_truncated = true;
                                }
                            } else {
                                turn.output_truncated = true;
                            }
                        }
                        Ok(Some(SessionEvent::OutputDelta { text }))
                    }
                    ParsedUpdate::ToolActivity { tool, detail } => {
                        Ok(Some(SessionEvent::ToolActivity { tool, detail }))
                    }
                    ParsedUpdate::Usage { snapshot } => {
                        if snapshot.has_known_counts()
                            && let TurnState::Active(turn) = &mut self.turn
                        {
                            turn.usage_reported = true;
                        }
                        Ok(Some(SessionEvent::UsageUpdated {
                            thread_id: self.session_id.clone(),
                            snapshot,
                        }))
                    }
                    ParsedUpdate::Ignored => Ok(None),
                }
            }
            Incoming::Request { id, method, params } => {
                let request_id = id.as_display_string();
                if method == "session/request_permission" {
                    let req: PermissionRequestParams =
                        decode(params, "session/request_permission")?;
                    if req.session_id != self.session_id {
                        return Err(protocol(
                            "ACP permission request belongs to another session",
                        ));
                    }
                    let active =
                        matches!(self.turn, TurnState::Active(ref turn) if !turn.cancel_sent);
                    if !active {
                        self.transport()?
                            .send_response(&id, json!({"outcome": {"outcome": "cancelled"}}))
                            .await?;
                        return Ok(None);
                    }
                    let fingerprint = (!req.tool_call["rawInput"].is_null()).then(|| {
                        let operation = json!([
                            self.provider,
                            req.tool_call["kind"],
                            req.tool_call["rawInput"]
                        ]);
                        symphony_core::WorkflowDigest::from_bytes(operation.to_string().as_bytes())
                            .to_string()
                    });
                    if fingerprint.is_some()
                        && self.native_approval == fingerprint
                        && let Some(option) = req
                            .options
                            .iter()
                            .find(|option| option.kind.as_deref() == Some("allow_once"))
                    {
                        self.native_approval = None;
                        self.transport()?
                            .send_response(
                                &id,
                                json!({
                                    "outcome": {"outcome": "selected", "optionId": option.option_id}
                                }),
                            )
                            .await?;
                        return Ok(None);
                    }
                    // Prefer the agent's native reject option so the turn can continue.
                    // Without one, `cancelled` is the only refusal ACP offers.
                    let reject = req
                        .options
                        .iter()
                        .find(|option| option.kind.as_deref() == Some("reject_once"));
                    let outcome = match reject {
                        Some(option) => {
                            json!({"outcome": {"outcome": "selected", "optionId": option.option_id}})
                        }
                        None => json!({"outcome": {"outcome": "cancelled"}}),
                    };
                    self.declined = reject.is_some().then(|| request_id.clone());
                    self.transport()?.send_response(&id, outcome).await?;
                    let title = req.tool_call["title"].as_str().unwrap_or("tool");
                    let target = req.tool_call["rawInput"]["command"]
                        .as_str()
                        .or_else(|| req.tool_call["rawInput"]["path"].as_str())
                        .unwrap_or_default();
                    let detail = format!(
                        "ACP permission requested for {} {}",
                        title.chars().take(128).collect::<String>(),
                        target.chars().take(256).collect::<String>()
                    );
                    if let TurnState::Active(turn) = &mut self.turn {
                        turn.block = Some(detail.clone());
                    }
                    return Ok(Some(SessionEvent::ApprovalRequested {
                        request_id,
                        detail,
                        fingerprint,
                    }));
                }
                // Reject any unsupported client capability request (e.g. fs/*, terminal/*).
                self.transport()?
                    .send_error(&id, -32601, "unsupported client capability request")
                    .await?;
                Err(protocol("unsupported ACP client capability request"))
            }
            Incoming::Response { id, result } => {
                let TurnState::Active(turn) = &mut self.turn else {
                    return Err(protocol("unsolicited ACP response outside an active turn"));
                };
                if id != turn.rpc_id {
                    return Err(protocol("ACP response ID does not match active turn"));
                }
                let turn_id = turn.id.clone();
                let reply: PromptResult = decode(result, "session/prompt")?;
                let outcome = if let Some(message) = turn.block.take() {
                    TurnOutcome::Failed {
                        error: denied(message),
                    }
                } else {
                    match reply.stop_reason.as_str() {
                        "end_turn" => {
                            if turn.output_truncated {
                                TurnOutcome::Failed {
                                    error: AgentError::Permanent {
                                        message: "ACP turn output exceeded bounded limit".into(),
                                    },
                                }
                            } else if let Some(final_result) = parse_final_result(&turn.output) {
                                TurnOutcome::Completed { final_result }
                            } else {
                                TurnOutcome::Failed {
                                    error: retry(
                                        "ACP protocol result error: expected one valid final answer",
                                    ),
                                }
                            }
                        }
                        "cancelled" => TurnOutcome::Interrupted {
                            reason: "ACP turn cancelled".into(),
                        },
                        "refusal" => TurnOutcome::Failed {
                            error: denied("ACP agent refused turn"),
                        },
                        "max_tokens" | "max_turn_requests" => TurnOutcome::Failed {
                            error: AgentError::Permanent {
                                message: format!("ACP turn stopped: {}", reply.stop_reason),
                            },
                        },
                        other => TurnOutcome::Failed {
                            error: protocol(format!("unexpected ACP stopReason `{other}`")),
                        },
                    }
                };
                let usage_reported = turn.usage_reported;
                self.turn = if matches!(outcome, TurnOutcome::Completed { .. }) {
                    TurnState::BetweenTurns
                } else {
                    TurnState::Terminal
                };
                let completed = SessionEvent::TurnCompleted {
                    thread_id: self.session_id.clone(),
                    turn_id,
                    outcome,
                };
                if !usage_reported {
                    self.events.push_back(completed);
                    Ok(Some(SessionEvent::UsageUpdated {
                        thread_id: self.session_id.clone(),
                        snapshot: UsageSnapshot::unknown(),
                    }))
                } else {
                    Ok(Some(completed))
                }
            }
            Incoming::Error { id, error } => {
                let TurnState::Active(turn) = &mut self.turn else {
                    return Err(protocol("unsolicited ACP error outside an active turn"));
                };
                if id != turn.rpc_id {
                    return Err(protocol("ACP error ID does not match active turn"));
                }
                let turn_id = turn.id.clone();
                let classified = classify_rpc_error(error.code, &error.message, &error.data);
                self.turn = TurnState::Terminal;
                Ok(Some(SessionEvent::TurnCompleted {
                    thread_id: self.session_id.clone(),
                    turn_id,
                    outcome: TurnOutcome::Failed { error: classified },
                }))
            }
        }
    }
}

impl Session for AcpSession {
    fn session_id(&self) -> &str {
        &self.session_id
    }

    fn generation(&self) -> u64 {
        self.generation
    }

    fn start_turn(&mut self, input: TurnInput) -> BoxFuture<'_, Result<String, AgentError>> {
        Box::pin(self.start(input))
    }

    fn next_event(&mut self) -> BoxFuture<'_, Option<SessionEvent>> {
        Box::pin(async {
            if let Some(event) = self.events.pop_front() {
                return Some(event);
            }
            loop {
                let incoming = match self.transport.as_mut()?.next_incoming().await {
                    Ok(item) => item,
                    Err(error) => {
                        self.turn = TurnState::Terminal;
                        if let Some(transport) = self.transport.take() {
                            let _ = transport.close().await;
                        }
                        return Some(SessionEvent::TransportFailed { error });
                    }
                };
                match self.handle_incoming(incoming).await {
                    Ok(Some(event)) => return Some(event),
                    Ok(None) => continue,
                    Err(error) => {
                        self.turn = TurnState::Terminal;
                        if let Some(transport) = self.transport.take() {
                            let _ = transport.close().await;
                        }
                        return Some(SessionEvent::TransportFailed { error });
                    }
                }
            }
        })
    }

    fn interrupt(&mut self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async {
            let TurnState::Active(turn) = &mut self.turn else {
                return Ok(());
            };
            turn.cancel_sent = true;
            let session_id = self.session_id.clone();
            // ACP requires session/cancel as a JSON-RPC notification (no id).
            if let Err(error) = self
                .transport()?
                .notify("session/cancel", json!({"sessionId": session_id}))
                .await
            {
                self.turn = TurnState::Terminal;
                return Err(error);
            }
            Ok(())
        })
    }

    fn decline_approval(&mut self, request_id: String) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async move {
            if self.declined.take() != Some(request_id) {
                return Err(AgentError::Unsupported {
                    message: "ACP permission request offered no reject_once option".into(),
                });
            }
            // The reject option is already on the wire. Let the turn finish on its own merits.
            if let TurnState::Active(turn) = &mut self.turn {
                turn.block = None;
            }
            Ok(())
        })
    }

    fn close<'a>(mut self: Box<Self>) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async move {
            if let Some(mut transport) = self.transport.take() {
                if matches!(self.turn, TurnState::Active(_)) {
                    let _ = transport
                        .notify("session/cancel", json!({"sessionId": self.session_id}))
                        .await;
                }
                if !matches!(self.turn, TurnState::Terminal) {
                    let _ = transport
                        .call_with_timeout(
                            "session/close",
                            json!({"sessionId": self.session_id}),
                            CLOSE_RPC_TIMEOUT,
                        )
                        .await;
                }
                transport.close().await?;
            }
            Ok(())
        })
    }
}
