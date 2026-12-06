use std::path::Path;

use serde::{Deserialize, Serialize};
use symphony_core::{ExecutionMode, SubtaskSpec, TaskOwner, TrackerState};
use symphony_trackers::{CreateTaskInput, EditTaskInput, PlanSplitOwnership};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

const MAX_IPC_LINE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum IpcRequest {
    Status,
    Stop {
        reason: String,
    },
    TaskAdd {
        input: CreateTaskInput,
        #[serde(default)]
        mode: Option<ExecutionMode>,
        #[serde(default)]
        owner: Option<TaskOwner>,
        #[serde(default)]
        parent: Option<String>,
        #[serde(default)]
        workspace_key: Option<String>,
        #[serde(default)]
        command_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan_split: Option<PlanSplitOwnership>,
    },
    /// Distinct IPC op for `--review` draft creation so pre-6D services fail closed
    /// with `invalid_request` (unknown variant) rather than silently ignoring a `draft`
    /// field on `task_add` and queueing the draft for immediate dispatch.
    TaskAddDraft {
        input: CreateTaskInput,
        #[serde(default)]
        mode: Option<ExecutionMode>,
        #[serde(default)]
        owner: Option<TaskOwner>,
        #[serde(default)]
        parent: Option<String>,
        #[serde(default)]
        workspace_key: Option<String>,
        #[serde(default)]
        command_name: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan_split: Option<PlanSplitOwnership>,
    },
    /// Atomic unkeyed `run --plan` split: every subtask commits in one transaction or none do.
    TaskAddPlanSplit {
        items: Vec<(CreateTaskInput, PlanSplitOwnership)>,
        #[serde(default)]
        mode: Option<ExecutionMode>,
        #[serde(default)]
        draft: bool,
    },
    /// Pre-flight check for keyed `run --plan` splitting before any subtask is created or replayed.
    PlanSplitPreflight {
        base_key: String,
        count: usize,
        plan_digest: String,
        #[serde(default)]
        command_name: Option<String>,
    },
    /// What a keyed `run "<idea>" --id KEY` already created, so a replay skips planning.
    KeyedRunLookup {
        key: String,
    },
    TaskStart {
        reference: String,
        #[serde(default)]
        expected_revision: Option<u64>,
    },
    TaskEdit {
        reference: String,
        input: EditTaskInput,
    },
    TaskList {
        state: Option<TrackerState>,
    },
    TaskShow {
        reference: String,
    },
    TaskPriority {
        reference: String,
        priority: Option<u8>,
        expected_revision: Option<u64>,
    },
    TaskCancel {
        reference: String,
        reason: String,
    },
    TaskRetry {
        reference: String,
        changes: Option<String>,
        add_turns: Option<u32>,
        add_seconds: Option<u64>,
        add_tokens: Option<u64>,
        expected_revision: Option<u64>,
    },
    TaskVerify {
        reference: String,
    },
    TaskDone {
        reference: String,
        expected_revision: Option<u64>,
    },
    Logs {
        reference: String,
        limit: usize,
    },
    ModeShow,
    ModeSetGlobal {
        mode: Option<ExecutionMode>,
    },
    ModeSetProject {
        mode: Option<ExecutionMode>,
    },
    TaskMode {
        reference: String,
        mode: ExecutionMode,
    },
    TaskOwner {
        reference: String,
        owner: TaskOwner,
    },
    TaskApprove {
        reference: String,
        request_id: String,
        revision: u64,
        note: Option<String>,
    },
    TaskReject {
        reference: String,
        request_id: String,
        revision: u64,
        reason: Option<String>,
    },
    TaskRespond {
        reference: String,
        request_id: String,
        revision: u64,
        answer: String,
    },
    TaskDecompose {
        parent_reference: String,
        subtasks: Vec<SubtaskSpec>,
    },
    TaskMessage {
        reference: String,
        text: String,
    },
    TaskLearnHint {
        reference: String,
    },
    TaskLearnSubmit {
        reference: String,
        notes: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum IpcResponse {
    Ok {
        data: serde_json::Value,
    },
    Err {
        code: String,
        retryable: bool,
        message: String,
    },
}

impl IpcResponse {
    pub fn ok<T: Serialize>(value: &T) -> Self {
        match serde_json::to_value(value) {
            Ok(data) => Self::Ok { data },
            Err(err) => Self::Err {
                code: "serialization_error".to_owned(),
                retryable: false,
                message: err.to_string(),
            },
        }
    }

    pub fn err(code: impl Into<String>, retryable: bool, message: impl Into<String>) -> Self {
        Self::Err {
            code: code.into(),
            retryable,
            message: message.into(),
        }
    }
}

#[derive(Debug)]
pub enum IpcClientError {
    /// Control socket does not exist or refused connection (service not listening).
    Unavailable,
    /// Connected to socket but encountered transport/framing error.
    Protocol(String),
}

/// Sends one JSON-line request to the private Unix domain control socket and reads its response.
pub async fn send_request(
    socket_path: &Path,
    req: &IpcRequest,
) -> Result<IpcResponse, IpcClientError> {
    crate::project::validate_socket_path(socket_path)
        .map_err(|err| IpcClientError::Protocol(err.to_string()))?;
    let stream = UnixStream::connect(socket_path)
        .await
        .map_err(|err| match err.kind() {
            std::io::ErrorKind::NotFound
            | std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset => IpcClientError::Unavailable,
            _ => IpcClientError::Protocol(format!(
                "failed to connect to {}: {err}",
                socket_path.display()
            )),
        })?;

    let (reader, mut writer) = stream.into_split();
    let mut encoded = serde_json::to_string(req)
        .map_err(|err| IpcClientError::Protocol(format!("failed to encode request: {err}")))?;
    encoded.push('\n');
    writer
        .write_all(encoded.as_bytes())
        .await
        .map_err(|err| IpcClientError::Protocol(format!("failed to write IPC request: {err}")))?;
    writer
        .shutdown()
        .await
        .map_err(|err| IpcClientError::Protocol(format!("failed to flush IPC request: {err}")))?;

    let mut line = String::new();
    let mut buf_reader = BufReader::new(reader);
    let n = buf_reader
        .read_line(&mut line)
        .await
        .map_err(|err| IpcClientError::Protocol(format!("failed to read IPC response: {err}")))?;
    if n == 0 {
        return Err(IpcClientError::Protocol(
            "service closed control socket without response".to_owned(),
        ));
    }
    if line.len() > MAX_IPC_LINE_BYTES {
        return Err(IpcClientError::Protocol(
            "IPC response exceeded maximum frame size".to_owned(),
        ));
    }

    serde_json::from_str(&line)
        .map_err(|err| IpcClientError::Protocol(format!("invalid IPC response JSON: {err}")))
}
