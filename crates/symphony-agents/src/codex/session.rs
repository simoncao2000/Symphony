use std::collections::{HashSet, VecDeque};

use chrono::Utc;
use serde_json::json;
use symphony_core::{
    agent::{AgentError, FinalResult, Session, SessionEvent, TurnInput, TurnOutcome},
    policy::AuthorizedExecution,
    tracker::BoxFuture,
};

use super::{
    denied,
    stdio::{Notice, Stdio},
    wire::{
        self, Delta, InTurn, ItemNotice, RateLimits, TurnNotice, TurnReply, TurnStatus,
        UsageNotice, decode, final_answer, final_schema, protocol, retry,
    },
};

const MAX_CONTINUATION_BYTES: usize = 4096;

pub(super) struct CodexSession {
    stdio: Option<Stdio>,
    events: VecDeque<SessionEvent>,
    turn_ids: HashSet<String>,
    thread_id: String,
    generation: u64,
    authorized: AuthorizedExecution,
    turn_worktree: Option<std::path::PathBuf>,
    turn: TurnState,
    /// Approval request the transport already answered with the native decline.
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
    final_item: FinalCandidate,
    block: Option<String>,
}

enum FinalCandidate {
    Missing,
    Valid(FinalResult),
    Invalid,
}

impl CodexSession {
    pub(super) fn new(
        stdio: Stdio,
        thread_id: String,
        generation: u64,
        authorized: AuthorizedExecution,
        turn_worktree: Option<std::path::PathBuf>,
    ) -> Self {
        Self {
            stdio: Some(stdio),
            turn_ids: HashSet::new(),
            events: VecDeque::from([SessionEvent::ThreadStarted {
                thread_id: thread_id.clone(),
            }]),
            thread_id,
            generation,
            authorized,
            turn_worktree,
            turn: TurnState::Initial,
            declined: None,
        }
    }

    async fn start(&mut self, input: TurnInput) -> Result<String, AgentError> {
        let text = match (&self.turn, input) {
            (TurnState::Initial, TurnInput::Initial { prompt, controller_feedback }) => {
                match controller_feedback {
                    Some(feedback) => format!("{prompt}\n\nController feedback:\n{feedback}"),
                    None => prompt,
                }
            }
            (TurnState::BetweenTurns, TurnInput::Continuation { guidance }) if guidance.len() <= MAX_CONTINUATION_BYTES => guidance,
            _ => return Err(AgentError::Permanent {
                message: "turn requires an idle session and the matching initial or bounded continuation input".into(),
            }),
        };
        let effort = self
            .authorized
            .effort
            .ok_or_else(|| AgentError::Unsupported {
                message: "Codex turn requires an explicit reasoning effort".into(),
            })?;
        // An interrupted RPC leaves the accepted turn unknown. Keep the session terminal.
        self.turn = TurnState::Terminal;
        let mut params = json!({
            "threadId": self.thread_id, "input": [{"type": "text", "text": text, "text_elements": []}],
            "model": self.authorized.model, "effort": effort,
            "outputSchema": final_schema()
        });
        if let Some(worktree) = &self.turn_worktree {
            params["sandboxPolicy"] = json!({
                "type": "workspaceWrite", "writableRoots": [worktree], "networkAccess": true,
                "excludeTmpdirEnvVar": true, "excludeSlashTmp": true,
            });
        }
        let reply: TurnReply = decode(
            self.transport()?.call("turn/start", params).await?,
            "turn/start",
        )?;
        if reply.turn.id.is_empty() || !self.turn_ids.insert(reply.turn.id.clone()) {
            return Err(protocol("turn/start returned an empty or repeated turn ID"));
        }
        let id = reply.turn.id;
        self.turn = TurnState::Active(ActiveTurn {
            id: id.clone(),
            final_item: FinalCandidate::Missing,
            block: None,
        });
        self.events.push_back(SessionEvent::TurnStarted {
            thread_id: self.thread_id.clone(),
            turn_id: id.clone(),
        });
        Ok(id)
    }

    fn transport(&mut self) -> Result<&mut Stdio, AgentError> {
        self.stdio
            .as_mut()
            .ok_or_else(|| retry("App Server session closed"))
    }

    fn handle_notice(&mut self, notice: Notice) -> Result<Option<SessionEvent>, AgentError> {
        let (method, params) = match notice {
            Notice::Notification { method, params } => (method, params),
            Notice::Denied {
                id,
                method,
                input,
                fingerprint,
                target,
            } => {
                let detail = if method == "item/fileChange/requestApproval" {
                    "Codex file-change approvals cannot be replayed. The operator should re-run the operation.".to_owned()
                } else if !input {
                    format!("Codex permission requested for {method} {target}")
                } else {
                    format!("Codex server request denied: {method}")
                };
                // These methods were answered with Codex's native decline; others got an RPC error.
                self.declined = matches!(
                    method.as_str(),
                    "item/commandExecution/requestApproval"
                        | "item/fileChange/requestApproval"
                        | "item/permissions/requestApproval"
                )
                .then(|| id.clone());
                if let TurnState::Active(turn) = &mut self.turn {
                    turn.block = Some(detail.clone());
                }
                return Ok(Some(if input {
                    SessionEvent::InputRequested {
                        request_id: id,
                        detail,
                    }
                } else {
                    SessionEvent::ApprovalRequested {
                        request_id: id,
                        detail,
                        fingerprint,
                    }
                }));
            }
        };

        // Usage may follow completion. Keep it scoped to the authorized thread
        // and let the journal de-duplicate cumulative reports from earlier turns.
        if method == "thread/tokenUsage/updated" {
            let notice: InTurn<UsageNotice> = decode(params, &method)?;
            return Ok((notice.thread_id == self.thread_id
                && self.turn_ids.contains(&notice.turn_id))
            .then(|| SessionEvent::UsageUpdated {
                thread_id: notice.thread_id,
                snapshot: notice.payload.token_usage.total.into(),
            }));
        }
        if method == "account/rateLimits/updated" {
            let now = Utc::now();
            let limits: RateLimits = decode(params, &method)?;
            let (active, reset_at) = limits.active(now);
            let snapshot = limits.to_limit_snapshot("codex/account/rateLimits/updated", now);
            if !active && snapshot.is_none() {
                return Ok(None);
            }
            return Ok(Some(SessionEvent::RateLimitUpdated {
                reset_at,
                detail: if active {
                    "Codex account limit reached".into()
                } else {
                    "Codex advisory rate-limit snapshot updated".into()
                },
                active,
                limits: snapshot,
            }));
        }
        let TurnState::Active(turn) = &mut self.turn else {
            return Ok(None);
        };
        match method.as_str() {
            "item/completed" | "item/started" => {
                let notice: InTurn<ItemNotice> = decode(params, &method)?;
                if notice.thread_id != self.thread_id || notice.turn_id != turn.id {
                    return Ok(None);
                }
                let item = notice.payload.item;
                if item.kind != "agentMessage" {
                    return Ok(Some(SessionEvent::ToolActivity {
                        tool: item.kind,
                        detail: method,
                    }));
                }
                if method == "item/completed" && item.phase.as_deref() == Some("final_answer") {
                    turn.final_item = match turn.final_item {
                        FinalCandidate::Missing => item
                            .text
                            .as_deref()
                            .and_then(final_answer)
                            .map_or(FinalCandidate::Invalid, FinalCandidate::Valid),
                        _ => FinalCandidate::Invalid,
                    };
                }
                Ok(None)
            }
            "item/agentMessage/delta" => {
                let notice: InTurn<Delta> = decode(params, &method)?;
                Ok(
                    (notice.thread_id == self.thread_id && notice.turn_id == turn.id).then_some({
                        SessionEvent::OutputDelta {
                            text: notice.payload.delta,
                        }
                    }),
                )
            }
            "turn/completed" => {
                let notice: TurnNotice = decode(params, &method)?;
                if notice.thread_id != self.thread_id
                    || notice.turn.id != turn.id
                    || matches!(notice.turn.status, TurnStatus::InProgress)
                {
                    return Ok(None);
                }
                let outcome = if let Some(message) = turn.block.take() {
                    TurnOutcome::Failed {
                        error: denied(message),
                    }
                } else {
                    match notice.turn.status {
                        TurnStatus::Completed => {
                            match std::mem::replace(&mut turn.final_item, FinalCandidate::Missing) {
                                FinalCandidate::Valid(final_result) => {
                                    TurnOutcome::Completed { final_result }
                                }
                                _ => TurnOutcome::Failed {
                                    error: retry(
                                        "Codex protocol result error: expected one valid final answer",
                                    ),
                                },
                            }
                        }
                        TurnStatus::Failed => TurnOutcome::Failed {
                            error: notice.turn.error.map_or_else(
                                || retry("Codex turn failed"),
                                wire::TurnError::classify,
                            ),
                        },
                        TurnStatus::Interrupted => TurnOutcome::Interrupted {
                            reason: "Codex turn interrupted".into(),
                        },
                        TurnStatus::InProgress => unreachable!("filtered above"),
                    }
                };
                self.turn = if matches!(outcome, TurnOutcome::Completed { .. }) {
                    TurnState::BetweenTurns
                } else {
                    TurnState::Terminal
                };
                Ok(Some(SessionEvent::TurnCompleted {
                    thread_id: notice.thread_id,
                    turn_id: notice.turn.id,
                    outcome,
                }))
            }
            _ => Ok(None),
        }
    }
}

impl Session for CodexSession {
    fn session_id(&self) -> &str {
        &self.thread_id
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
                let result = self
                    .stdio
                    .as_mut()?
                    .next()
                    .await
                    .and_then(|notice| self.handle_notice(notice));
                match result {
                    Ok(Some(event)) => return Some(event),
                    Ok(None) => continue,
                    Err(error) => {
                        self.turn = TurnState::Terminal;
                        if let Some(stdio) = self.stdio.take() {
                            let _ = stdio.close().await;
                        }
                        return Some(SessionEvent::TransportFailed { error });
                    }
                }
            }
        })
    }

    fn interrupt(&mut self) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async {
            let TurnState::Active(turn) = &self.turn else {
                return Ok(());
            };
            let params = json!({"threadId": self.thread_id, "turnId": turn.id});
            let reply = self.transport()?.call("turn/interrupt", params).await;
            if reply.is_err() {
                self.turn = TurnState::Terminal;
            }
            let response = reply?;
            if response != json!({}) {
                self.turn = TurnState::Terminal;
                return Err(protocol("invalid turn/interrupt response"));
            }
            Ok(())
        })
    }

    fn decline_approval(&mut self, request_id: String) -> BoxFuture<'_, Result<(), AgentError>> {
        Box::pin(async move {
            if self.declined.take() != Some(request_id) {
                return Err(AgentError::Unsupported {
                    message: "Codex request was not answered with a native decline".into(),
                });
            }
            // The decline is already on the wire. Let the turn finish on its own merits.
            if let TurnState::Active(turn) = &mut self.turn {
                turn.block = None;
            }
            Ok(())
        })
    }

    fn close<'a>(mut self: Box<Self>) -> BoxFuture<'a, Result<(), AgentError>> {
        Box::pin(async move {
            if let Some(stdio) = self.stdio.take() {
                stdio.close().await?;
            }
            Ok(())
        })
    }
}
