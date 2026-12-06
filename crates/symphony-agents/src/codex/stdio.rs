use std::{
    collections::VecDeque, fs, io::Cursor, path::PathBuf, process::Stdio as Pipe, time::Duration,
};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde::Deserialize;
use serde_json::{Value, json};
use symphony_core::{AgentError, GroupProbe, probe_process_group};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

use super::wire::{RpcError, classify, protocol, retry};

const MAX_FRAME: usize = 256 * 1024;
const MAX_PENDING: usize = 32;
const STDERR_CAPACITY: usize = 8 * 1024;
const STOP_TIMEOUT: Duration = Duration::from_secs(1);

#[derive(Deserialize)]
#[serde(untagged)]
enum Frame {
    Request {
        method: String,
        id: RpcId,
        #[serde(default)]
        params: Value,
    },
    Notification {
        method: String,
        #[serde(default)]
        params: Value,
    },
    Failure {
        id: u64,
        error: RpcError,
    },
    Reply {
        id: u64,
        result: Value,
    },
}

#[derive(Deserialize, serde::Serialize)]
#[serde(untagged)]
enum RpcId {
    Number(i64),
    Text(String),
}

pub(super) enum Notice {
    Notification {
        method: String,
        params: Value,
    },
    Denied {
        id: String,
        method: String,
        input: bool,
        fingerprint: Option<String>,
        target: String,
    },
}

pub(super) struct Stdio {
    child: Child,
    process_group: Option<u32>,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    partial: Vec<u8>,
    stderr_task: JoinHandle<VecDeque<u8>>,
    next_id: u64,
    pending: VecDeque<Notice>,
    denial: Option<(Cursor<Vec<u8>>, Option<Notice>)>,
    native_approval: Option<String>,
    deadline: Duration,
    worktree_tmp: Option<PathBuf>,
    _isolation: TempDir,
}

impl Stdio {
    pub(super) fn spawn(
        mut command: Command,
        isolation: TempDir,
        worktree_tmp: Option<PathBuf>,
        deadline: Duration,
    ) -> Result<Self, AgentError> {
        let mut child = command
            .stdin(Pipe::piped())
            .stdout(Pipe::piped())
            .stderr(Pipe::piped())
            .process_group(0)
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| AgentError::Unsupported {
                message: format!("could not launch App Server: {error}"),
            })?;
        let process_group = child.id();
        let mut stderr = child.stderr.take().expect("piped stderr");
        let stderr_task = tokio::spawn(async move {
            let mut tail = VecDeque::with_capacity(STDERR_CAPACITY);
            let mut chunk = [0; 4096];
            while let Ok(size @ 1..) = stderr.read(&mut chunk).await {
                let excess = (tail.len() + size).saturating_sub(STDERR_CAPACITY);
                tail.drain(..excess);
                tail.extend(&chunk[..size]);
            }
            tail
        });
        Ok(Self {
            stdin: child.stdin.take(),
            stdout: BufReader::new(child.stdout.take().expect("piped stdout")),
            child,
            process_group,
            partial: Vec::new(),
            stderr_task,
            pending: VecDeque::new(),
            denial: None,
            native_approval: None,
            next_id: 0,
            deadline,
            worktree_tmp,
            _isolation: isolation,
        })
    }

    async fn send(&mut self, frame: Value) -> Result<(), AgentError> {
        let mut bytes =
            serde_json::to_vec(&frame).map_err(|_| protocol("invalid outbound frame"))?;
        if bytes.len() >= MAX_FRAME {
            return Err(AgentError::Permanent {
                message: "outbound App Server frame exceeds 256 KiB".into(),
            });
        }
        bytes.push(b'\n');
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| retry("App Server stdin closed"))?;
        timeout(self.deadline, stdin.write_all(&bytes))
            .await
            .map_err(|_| retry("App Server write timed out"))?
            .map_err(|error| retry(format!("App Server write failed: {error}")))
    }

    pub(super) async fn initialized(&mut self) -> Result<(), AgentError> {
        self.send(json!({"method": "initialized"})).await
    }

    async fn receive(&mut self) -> Result<Frame, AgentError> {
        // Keep partial bytes on the transport so canceling next_event preserves framing.
        loop {
            let bytes = self
                .stdout
                .fill_buf()
                .await
                .map_err(|error| retry(error.to_string()))?;
            if bytes.is_empty() {
                let status = self.child.try_wait().ok().flatten();
                return Err(retry(format!(
                    "App Server stdout closed (status {status:?})"
                )));
            }
            let newline = bytes.iter().position(|&byte| byte == b'\n');
            let count = newline.map_or(bytes.len(), |index| index + 1);
            if self.partial.len() + count > MAX_FRAME {
                return Err(protocol("App Server frame exceeds 256 KiB"));
            }
            self.partial.extend_from_slice(&bytes[..count]);
            self.stdout.consume(count);
            if newline.is_some() {
                let frame = serde_json::from_slice(&self.partial);
                self.partial.clear();
                return frame.map_err(|_| protocol("malformed App Server frame"));
            }
        }
    }

    pub(super) fn set_native_approval(&mut self, grant: Option<String>) {
        self.native_approval = grant;
    }

    async fn respond(
        &mut self,
        id: RpcId,
        method: String,
        params: Value,
    ) -> Result<Option<Notice>, AgentError> {
        let input =
            method == "item/tool/requestUserInput" || method == "mcpServer/elicitation/request";
        // Bind the operator grant to the command and its working directory because escalation can lift the sandbox.
        let target = params["command"].as_str().unwrap_or_default();
        let fingerprint = (method == "item/commandExecution/requestApproval"
            && !target.is_empty()
            && params["cwd"].is_string())
        .then(|| {
            let operation = json!([
                "codex",
                &method,
                target,
                params["cwd"],
                params["additionalPermissions"],
                params["proposedExecpolicyAmendment"],
                params["networkApprovalContext"]
            ]);
            symphony_core::WorkflowDigest::from_bytes(operation.to_string().as_bytes()).to_string()
        });
        let allowed = fingerprint.is_some() && self.native_approval == fingerprint;
        if allowed {
            self.native_approval = None;
        }
        let target = target.chars().take(256).collect();
        let result = match method.as_str() {
            "item/commandExecution/requestApproval" if allowed => {
                Some(json!({"decision": "accept"}))
            }
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                Some(json!({"decision": "decline"}))
            }
            "item/permissions/requestApproval" => Some(json!({"permissions": {}, "scope": "turn"})),
            "item/tool/requestUserInput" => Some(json!({"answers": {}})),
            _ => None,
        };
        let request_id = match &id {
            RpcId::Number(id) => id.to_string(),
            RpcId::Text(id) => id.clone(),
        };
        let frame = match result {
            Some(result) => json!({"id": id, "result": result}),
            None => {
                json!({"id": id, "error": {"code": -32601, "message": "Unsupported server request"}})
            }
        };
        let mut bytes =
            serde_json::to_vec(&frame).map_err(|_| protocol("invalid denial response"))?;
        if bytes.len() >= MAX_FRAME {
            return Err(protocol("server request ID exceeds response frame limit"));
        }
        bytes.push(b'\n');
        self.denial = Some((
            Cursor::new(bytes),
            (!allowed).then_some(Notice::Denied {
                id: request_id,
                method,
                input,
                fingerprint,
                target,
            }),
        ));
        self.flush_denial().await
    }

    async fn flush_denial(&mut self) -> Result<Option<Notice>, AgentError> {
        let Some((bytes, _)) = &mut self.denial else {
            return Ok(None);
        };
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| retry("App Server stdin closed"))?;
        // next_event can lose a select race to interrupt while a denial is being sent.
        // Keep both the write offset and the operator event on the transport.
        timeout(self.deadline, stdin.write_all_buf(bytes))
            .await
            .map_err(|_| retry("App Server denial response timed out"))?
            .map_err(|error| retry(format!("App Server denial response failed: {error}")))?;
        Ok(self.denial.take().and_then(|(_, notice)| notice))
    }

    pub(super) fn denied_during_discovery(&self) -> bool {
        self.pending
            .iter()
            .any(|notice| matches!(notice, Notice::Denied { .. }))
    }

    fn queue(&mut self, notice: Notice) -> Result<(), AgentError> {
        if self.pending.len() == MAX_PENDING {
            return Err(protocol("too many interleaved App Server notifications"));
        }
        self.pending.push_back(notice);
        Ok(())
    }

    pub(super) async fn call(&mut self, method: &str, params: Value) -> Result<Value, AgentError> {
        let id = self.next_id;
        self.next_id += 1;
        timeout(self.deadline, async {
            if let Some(notice) = self.flush_denial().await? {
                self.queue(notice)?;
            }
            self.send(json!({"id": id, "method": method, "params": params}))
                .await?;
            loop {
                let notice = match self.receive().await? {
                    Frame::Reply { id: reply, result } if reply == id => return Ok(result),
                    Frame::Failure { id: reply, error } if reply == id => {
                        return Err(classify(Some(error.code), &error.message, &error.data));
                    }
                    Frame::Notification { method, params } if Notice::tracked(&method) => {
                        Notice::Notification { method, params }
                    }
                    Frame::Notification { .. } => continue,
                    Frame::Request { id, method, params } => {
                        match self.respond(id, method, params).await? {
                            Some(notice) => notice,
                            None => continue,
                        }
                    }
                    _ => return Err(protocol("unexpected App Server response ID")),
                };
                self.queue(notice)?;
            }
        })
        .await
        .map_err(|_| retry(format!("App Server {method} timed out")))?
    }

    pub(super) async fn next(&mut self) -> Result<Notice, AgentError> {
        if let Some(notice) = self.pending.pop_front() {
            return Ok(notice);
        }
        if let Some(notice) = self.flush_denial().await? {
            return Ok(notice);
        }
        loop {
            match self.receive().await? {
                Frame::Notification { method, params } if Notice::tracked(&method) => {
                    return Ok(Notice::Notification { method, params });
                }
                Frame::Notification { .. } => {}
                Frame::Request { id, method, params } => {
                    if let Some(notice) = self.respond(id, method, params).await? {
                        return Ok(notice);
                    }
                }
                _ => return Err(protocol("unsolicited App Server response")),
            }
        }
    }

    pub(super) async fn close(mut self) -> Result<(), AgentError> {
        self.stdin.take();
        // Drain stdout so an EOF-aware child can finish even with pending output.
        let graceful = timeout(STOP_TIMEOUT, async {
            let mut sink = tokio::io::sink();
            tokio::try_join!(
                self.child.wait(),
                tokio::io::copy(&mut self.stdout, &mut sink)
            )
        })
        .await;
        if matches!(graceful, Ok(Ok(_))) && self.group_gone() {
            self.process_group = None;
            self.cleanup_worktree_tmp();
            return Ok(());
        }
        self.kill_group();
        let reaped = timeout(STOP_TIMEOUT, async {
            self.child.wait().await?;
            while !self.group_gone() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Ok::<(), std::io::Error>(())
        })
        .await;
        match reaped {
            Ok(Ok(())) => {
                self.process_group = None;
                self.cleanup_worktree_tmp();
                Ok(())
            }
            Ok(Err(error)) => Err(AgentError::TeardownUnconfirmed {
                message: format!("App Server reap failed: {error}"),
            }),
            Err(_) => Err(AgentError::TeardownUnconfirmed {
                message: "App Server process group did not exit before the teardown deadline"
                    .to_owned(),
            }),
        }
    }

    fn cleanup_worktree_tmp(&mut self) {
        let Some(path) = self.worktree_tmp.take() else {
            return;
        };
        if fs::symlink_metadata(&path)
            .is_ok_and(|meta| meta.is_dir() && !meta.file_type().is_symlink())
        {
            let _ = fs::remove_dir_all(&path);
        }
    }

    fn group_gone(&self) -> bool {
        self.process_group
            .is_some_and(|pgid| probe_process_group(pgid) == GroupProbe::Gone)
    }

    fn kill_group(&self) {
        if let Some(pgid) = self.process_group.and_then(|pgid| i32::try_from(pgid).ok())
            && pgid > 0
        {
            let _ = killpg(Pid::from_raw(pgid), Signal::SIGKILL);
        }
    }
}

impl Drop for Stdio {
    fn drop(&mut self) {
        self.kill_group();
        self.stderr_task.abort();
        if self.process_group.is_none() || self.group_gone() {
            self.cleanup_worktree_tmp();
        }
    }
}

impl Notice {
    fn tracked(method: &str) -> bool {
        matches!(
            method,
            "thread/started"
                | "item/completed"
                | "item/started"
                | "item/agentMessage/delta"
                | "turn/completed"
                | "thread/tokenUsage/updated"
                | "account/rateLimits/updated"
        )
    }
}
