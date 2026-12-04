use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::TaskId;

/// Operating mode governing human interaction on the shared execution engine (Phase 3A).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    #[default]
    Auto,
    Supervised,
    Collaborate,
    Learn,
}

impl ExecutionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Supervised => "supervised",
            Self::Collaborate => "collaborate",
            Self::Learn => "learn",
        }
    }

    /// Monotonic restrictiveness rank used to detect narrowing vs expanding mode transitions.
    ///
    /// `Auto (0) < Collaborate (1) < Supervised (2) < Learn (3)`.
    pub const fn restrictiveness_rank(self) -> u8 {
        match self {
            Self::Auto => 0,
            Self::Collaborate => 1,
            Self::Supervised => 2,
            Self::Learn => 3,
        }
    }

    pub const fn is_more_restrictive_than(self, other: Self) -> bool {
        self.restrictiveness_rank() > other.restrictiveness_rank()
    }

    pub const fn is_less_restrictive_than(self, other: Self) -> bool {
        self.restrictiveness_rank() < other.restrictiveness_rank()
    }
}

impl fmt::Display for ExecutionMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ExecutionMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "supervised" => Ok(Self::Supervised),
            "collaborate" => Ok(Self::Collaborate),
            "learn" => Ok(Self::Learn),
            other => Err(format!(
                "unknown execution mode `{other}`; expected one of auto, supervised, collaborate, learn"
            )),
        }
    }
}

/// Which configuration layer supplied the effective mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeSource {
    Task,
    Project,
    Global,
    Default,
}

impl ModeSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Task => "task",
            Self::Project => "project",
            Self::Global => "global",
            Self::Default => "default",
        }
    }
}

impl fmt::Display for ModeSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Result of resolving effective mode in `task > project > global > Auto` order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedMode {
    pub mode: ExecutionMode,
    pub source: ModeSource,
}

/// Pure Phase 3A mode precedence resolver:
/// `task` > `project` > `global` > `ExecutionMode::Auto` (Default).
pub fn resolve_effective_mode(
    task_mode: Option<ExecutionMode>,
    project_mode: Option<ExecutionMode>,
    global_mode: Option<ExecutionMode>,
) -> ResolvedMode {
    if let Some(mode) = task_mode {
        ResolvedMode {
            mode,
            source: ModeSource::Task,
        }
    } else if let Some(mode) = project_mode {
        ResolvedMode {
            mode,
            source: ModeSource::Project,
        }
    } else if let Some(mode) = global_mode {
        ResolvedMode {
            mode,
            source: ModeSource::Global,
        }
    } else {
        ResolvedMode {
            mode: ExecutionMode::Auto,
            source: ModeSource::Default,
        }
    }
}

/// When a requested mode transition takes effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeChangeTiming {
    Immediate,
    NextSafeCheckpoint,
}

impl ModeChangeTiming {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Immediate => "immediate",
            Self::NextSafeCheckpoint => "next_safe_checkpoint",
        }
    }
}

impl fmt::Display for ModeChangeTiming {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Receipt returned when changing a task's mode, exposing when it takes effect.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModeChangeReceipt {
    pub task_id: TaskId,
    pub effective_mode: ExecutionMode,
    pub pending_mode: Option<ExecutionMode>,
    pub takes_effect: ModeChangeTiming,
    pub journal_revision: u64,
}

/// Explicit edit/execution owner for a task or subtask (Phase 3A & 3C).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskOwner {
    #[default]
    Agent,
    Human,
}

impl TaskOwner {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::Human => "human",
        }
    }
}

impl fmt::Display for TaskOwner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TaskOwner {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "agent" => Ok(Self::Agent),
            "human" => Ok(Self::Human),
            other => Err(format!(
                "unknown owner `{other}`; expected `agent` or `human`"
            )),
        }
    }
}

/// Consequential actions that require explicit approval in `Supervised` mode (Phase 3B).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConsequentialAction {
    Edit,
    Command,
    Delete,
}

impl ConsequentialAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Edit => "edit",
            Self::Command => "command",
            Self::Delete => "delete",
        }
    }

    pub fn default_supervised_actions() -> Vec<Self> {
        vec![Self::Edit, Self::Delete]
    }
}

impl fmt::Display for ConsequentialAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for ConsequentialAction {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "edit" => Ok(Self::Edit),
            "command" => Ok(Self::Command),
            "delete" => Ok(Self::Delete),
            other => Err(format!(
                "unknown consequential action `{other}`; expected one of edit, command, delete"
            )),
        }
    }
}

/// Workflow-level interaction configuration (`interaction:` in `WORKFLOW.md`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InteractionConfig {
    /// Optional project-level default mode. When `None`, falls through to global then `Auto`.
    pub mode: Option<ExecutionMode>,
    /// Actions that pause for approval in `Supervised` mode.
    pub consequential_actions: Vec<ConsequentialAction>,
}

impl Default for InteractionConfig {
    fn default() -> Self {
        Self {
            mode: None,
            consequential_actions: ConsequentialAction::default_supervised_actions(),
        }
    }
}

impl InteractionConfig {
    pub fn requires_approval_for(&self, action: ConsequentialAction) -> bool {
        self.consequential_actions.contains(&action)
    }
}

/// Kind of pending human interaction request persisted in the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionRequestKind {
    Approval,
    Input,
    HumanTurn,
}

impl InteractionRequestKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Approval => "approval",
            Self::Input => "input",
            Self::HumanTurn => "human_turn",
        }
    }
}

impl fmt::Display for InteractionRequestKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for InteractionRequestKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "approval" => Ok(Self::Approval),
            "input" => Ok(Self::Input),
            "human_turn" => Ok(Self::HumanTurn),
            other => Err(format!("unknown interaction request kind `{other}`")),
        }
    }
}

/// Lifecycle status of a persisted interaction request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionRequestStatus {
    Pending,
    Approved,
    Rejected,
    Answered,
    Obsolete,
}

impl InteractionRequestStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Answered => "answered",
            Self::Obsolete => "obsolete",
        }
    }
}

impl fmt::Display for InteractionRequestStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for InteractionRequestStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "approved" => Ok(Self::Approved),
            "rejected" => Ok(Self::Rejected),
            "answered" => Ok(Self::Answered),
            "obsolete" => Ok(Self::Obsolete),
            other => Err(format!("unknown interaction request status `{other}`")),
        }
    }
}

/// Durable human interaction request bound to an exact task & journal revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InteractionRequest {
    pub request_id: String,
    pub task_id: TaskId,
    pub kind: InteractionRequestKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub action: Option<ConsequentialAction>,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    pub bound_task_revision: u64,
    pub bound_journal_revision: u64,
    pub status: InteractionRequestStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_text: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Decision applied by an operator to a pending interaction request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InteractionDecision {
    Approve,
    Reject,
    Answer,
}

/// Proof-carrying approval grant bound to an exact request ID, action, and journal revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApprovalGrant {
    pub request_id: String,
    pub action: ConsequentialAction,
    pub approved_at_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_approval: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approved_operation: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub granted_at: DateTime<Utc>,
}

/// Stage of the structured Learn mode workflow (Phase 3D).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LearnStage {
    #[default]
    Explaining,
    AwaitingHumanAttempt,
    Reviewing,
    Completed,
}

impl LearnStage {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Explaining => "explaining",
            Self::AwaitingHumanAttempt => "awaiting_human_attempt",
            Self::Reviewing => "reviewing",
            Self::Completed => "completed",
        }
    }
}

impl fmt::Display for LearnStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Durable pedagogical state for a task running in `Learn` mode (Phase 3D).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LearnState {
    pub stage: LearnStage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explanation: Option<String>,
    #[serde(default)]
    pub grounded_files: Vec<String>,
    #[serde(default)]
    pub hints: Vec<String>,
    pub hints_revealed: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub human_notes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub human_attempt_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_feedback: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub learning_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub human_attempt_preserved: Option<bool>,
}

impl LearnState {
    /// Returns the currently revealed hints without exposing unrevealed hints or a solution.
    pub fn revealed_hints(&self) -> &[String] {
        let count = self.hints_revealed.min(self.hints.len());
        &self.hints[..count]
    }

    /// Reveals the next progressive hint if one remains.
    pub fn reveal_next_hint(&mut self) -> Option<&str> {
        if self.hints_revealed < self.hints.len() {
            let idx = self.hints_revealed;
            self.hints_revealed += 1;
            Some(self.hints[idx].as_str())
        } else {
            None
        }
    }
}

/// Subtask specification for Collaborate decomposition (Phase 3C).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubtaskSpec {
    pub title: String,
    pub description: Option<String>,
    pub owner: TaskOwner,
    /// Optional explicit workspace key. When `None`, each subtask gets its own independent
    /// worktree keyed by its immutable `TaskId`. Duplicate explicit keys across active
    /// owners are rejected as conflicting edit ownership.
    pub workspace_key: Option<String>,
}

/// Outcome of sending a live session message in Collaborate mode (Phase 3C).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMessageOutcome {
    pub task_id: TaskId,
    pub delivered: bool,
    pub detail: String,
}

/// Edit ownership conflict diagnostic.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnershipClaim {
    pub task_id: TaskId,
    pub owner: TaskOwner,
    pub workspace_path: Option<PathBuf>,
    pub workspace_key: Option<String>,
}
