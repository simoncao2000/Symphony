//! Generic Agent Client Protocol (ACP) newline-delimited JSON-RPC 2.0 over stdio transport.
//!
//! Owns the child process group, bounded framing, bounded stderr draining, and
//! confirmed whole-process-group teardown. Contains no provider-specific logic.

use std::{collections::VecDeque, process::Stdio as Pipe, time::Duration};

use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use symphony_core::{AgentError, GroupProbe, probe_process_group};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    task::JoinHandle,
    time::timeout,
};

use super::wire::{RpcError, classify_rpc_error, protocol, retry};

const MAX_FRAME: usize = 512 * 1024;
const MAX_PENDING: usize = 64;
const STDERR_CAPACITY: usize = 8 * 1024;
const STOP_TIMEOUT: Duration = Duration::from_secs(1);

/// JSON-RPC 2.0 request identifier (integer or string).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum RpcId {
    Number(i64),
    Text(String),
}

impl RpcId {
    pub fn as_display_string(&self) -> String {
        match self {
            Self::Number(id) => id.to_string(),
            Self::Text(id) => id.clone(),
        }
    }
}

/// Incoming JSON-RPC 2.0 message decoded from the ACP stdio stream.
#[derive(Debug)]
pub enum Incoming {
    Request {
        id: RpcId,
        method: String,
        params: Value,
    },
    Notification {
        method: String,
        params: Value,
    },
    Response {
        id: u64,
        result: Value,
    },
    Error {
        id: u64,
        error: RpcError,
    },
}

/// Generic ACP JSON-RPC 2.0 stdio transport bound to an owned child process group.
pub struct AcpTransport {
    child: Child,
    process_group: Option<u32>,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    partial: Vec<u8>,
    stderr_task: JoinHandle<VecDeque<u8>>,
    next_id: u64,
    pending: VecDeque<Incoming>,
    denied_during_handshake: bool,
    deadline: Duration,
    _isolation: TempDir,
}

impl AcpTransport {
    /// Spawns `command` in its own process group (`process_group(0)`) with piped stdio.
    pub fn spawn(
        mut command: Command,
        isolation: TempDir,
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
                message: format!("could not launch ACP server: {error}"),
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
            next_id: 1,
            pending: VecDeque::new(),
            denied_during_handshake: false,
            deadline,
            _isolation: isolation,
        })
    }

    async fn send_frame(&mut self, frame: Value) -> Result<(), AgentError> {
        let mut bytes =
            serde_json::to_vec(&frame).map_err(|_| protocol("invalid outbound ACP frame"))?;
        if bytes.len() >= MAX_FRAME {
            return Err(AgentError::Permanent {
                message: "outbound ACP frame exceeds size limit".into(),
            });
        }
        bytes.push(b'\n');
        let stdin = self
            .stdin
            .as_mut()
            .ok_or_else(|| retry("ACP server stdin closed"))?;
        timeout(self.deadline, stdin.write_all(&bytes))
            .await
            .map_err(|_| retry("ACP server write timed out"))?
            .map_err(|error| retry(format!("ACP server write failed: {error}")))?;
        timeout(self.deadline, stdin.flush())
            .await
            .map_err(|_| retry("ACP server flush timed out"))?
            .map_err(|error| retry(format!("ACP server flush failed: {error}")))
    }

    /// Sends a JSON-RPC 2.0 request without waiting for its response, returning the assigned ID.
    pub async fn send_request(&mut self, method: &str, params: Value) -> Result<u64, AgentError> {
        let id = self.next_id;
        self.next_id += 1;
        self.send_frame(json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .await?;
        Ok(id)
    }

    /// Sends a JSON-RPC 2.0 notification (no `id` field).
    ///
    /// Required by ACP for `session/cancel`: sending `session/cancel` with an `id` causes
    /// `agy acp` to hang without replying.
    pub async fn notify(&mut self, method: &str, params: Value) -> Result<(), AgentError> {
        self.send_frame(json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }))
        .await
    }

    /// Sends a JSON-RPC 2.0 result response to a server-initiated request.
    pub async fn send_response(&mut self, id: &RpcId, result: Value) -> Result<(), AgentError> {
        self.send_frame(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": result,
        }))
        .await
    }

    /// Sends a JSON-RPC 2.0 error response to a server-initiated request.
    pub async fn send_error(
        &mut self,
        id: &RpcId,
        code: i64,
        message: &str,
    ) -> Result<(), AgentError> {
        self.send_frame(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": code,
                "message": message,
            },
        }))
        .await
    }

    async fn read_frame(&mut self) -> Result<Incoming, AgentError> {
        // Keep partial bytes on the transport so canceling a read preserves line framing.
        loop {
            let bytes = self
                .stdout
                .fill_buf()
                .await
                .map_err(|error| retry(format!("ACP stdout read failed: {error}")))?;
            if bytes.is_empty() {
                let status = self.child.try_wait().ok().flatten();
                return Err(retry(format!(
                    "ACP server stdout closed (status {status:?})"
                )));
            }
            let newline = bytes.iter().position(|&byte| byte == b'\n');
            let count = newline.map_or(bytes.len(), |index| index + 1);
            if self.partial.len() + count > MAX_FRAME {
                return Err(protocol("ACP server frame exceeds size limit"));
            }
            self.partial.extend_from_slice(&bytes[..count]);
            self.stdout.consume(count);
            if newline.is_some() {
                let value: Value = serde_json::from_slice(&self.partial)
                    .map_err(|_| protocol("malformed JSON-RPC frame from ACP server"))?;
                self.partial.clear();
                return decode_incoming(value);
            }
        }
    }

    /// Returns the next buffered or newly read incoming JSON-RPC message.
    pub async fn next_incoming(&mut self) -> Result<Incoming, AgentError> {
        if let Some(item) = self.pending.pop_front() {
            return Ok(item);
        }
        self.read_frame().await
    }

    /// Sends a synchronous JSON-RPC request and waits for the matching reply within `deadline`.
    ///
    /// Interleaved notifications are buffered for later consumption; unexpected server requests
    /// during handshake/discovery are rejected immediately and flagged.
    pub async fn call(&mut self, method: &str, params: Value) -> Result<Value, AgentError> {
        self.call_with_timeout(method, params, self.deadline).await
    }

    /// Same as [`Self::call`] with an explicit timeout override.
    pub async fn call_with_timeout(
        &mut self,
        method: &str,
        params: Value,
        call_timeout: Duration,
    ) -> Result<Value, AgentError> {
        timeout(call_timeout, async {
            let id = self.send_request(method, params).await?;
            loop {
                match self.read_frame().await? {
                    Incoming::Response { id: reply, result } if reply == id => return Ok(result),
                    Incoming::Error { id: reply, error } if reply == id => {
                        return Err(classify_rpc_error(error.code, &error.message, &error.data));
                    }
                    Incoming::Notification { method, params } => {
                        if self.pending.len() >= MAX_PENDING {
                            return Err(protocol("too many interleaved ACP notifications"));
                        }
                        self.pending
                            .push_back(Incoming::Notification { method, params });
                    }
                    Incoming::Request { id: req_id, .. } => {
                        self.denied_during_handshake = true;
                        self.send_error(
                            &req_id,
                            -32601,
                            "server request rejected during handshake",
                        )
                        .await?;
                    }
                    Incoming::Response { .. } | Incoming::Error { .. } => {
                        return Err(protocol("unexpected ACP response ID"));
                    }
                }
            }
        })
        .await
        .map_err(|_| retry(format!("ACP {method} timed out")))?
    }

    pub fn denied_during_handshake(&self) -> bool {
        self.denied_during_handshake
    }

    /// Closes stdin, waits briefly for graceful exit, then SIGKILLs and reaps the process group.
    pub async fn close(mut self) -> Result<(), AgentError> {
        self.stdin.take();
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
                Ok(())
            }
            Ok(Err(error)) => Err(AgentError::TeardownUnconfirmed {
                message: format!("ACP server reap failed: {error}"),
            }),
            Err(_) => Err(AgentError::TeardownUnconfirmed {
                message: "ACP server process group did not exit before the teardown deadline"
                    .to_owned(),
            }),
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

impl Drop for AcpTransport {
    fn drop(&mut self) {
        self.kill_group();
        self.stderr_task.abort();
    }
}

fn decode_incoming(value: Value) -> Result<Incoming, AgentError> {
    let Some(obj) = value.as_object() else {
        return Err(protocol("ACP JSON-RPC frame is not an object"));
    };
    if let Some(method) = obj.get("method").and_then(Value::as_str) {
        let params = obj.get("params").cloned().unwrap_or(Value::Null);
        if let Some(id_val) = obj.get("id") {
            let id: RpcId = serde_json::from_value(id_val.clone())
                .map_err(|_| protocol("invalid ACP request id"))?;
            return Ok(Incoming::Request {
                id,
                method: method.to_owned(),
                params,
            });
        }
        return Ok(Incoming::Notification {
            method: method.to_owned(),
            params,
        });
    }
    let Some(id) = obj.get("id").and_then(Value::as_u64) else {
        return Err(protocol("ACP response missing integer id"));
    };
    if let Some(err_val) = obj.get("error") {
        let error: RpcError = serde_json::from_value(err_val.clone())
            .map_err(|_| protocol("invalid ACP error payload"))?;
        return Ok(Incoming::Error { id, error });
    }
    if let Some(result) = obj.get("result") {
        return Ok(Incoming::Response {
            id,
            result: result.clone(),
        });
    }
    Err(protocol("ACP response missing both result and error"))
}
