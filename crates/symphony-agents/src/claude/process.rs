use std::{io, process::Stdio, time::Duration};

use nix::{
    sys::signal::{Signal, killpg},
    unistd::Pid,
};
use serde_json::Value;
use symphony_core::{AgentError, GroupProbe, probe_process_group};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{sleep, timeout},
};

use super::{protocol, transient};

const MAX_FRAME: usize = 1024 * 1024;
const MAX_OUTPUT: usize = 32 * MAX_FRAME;
const STOP_TIMEOUT: Duration = Duration::from_secs(1);

pub(super) struct Process {
    child: Child,
    group: Option<u32>,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    frame: Vec<u8>,
    output_bytes: usize,
    pub(super) scratch: TempDir,
}

impl Process {
    pub(super) fn spawn(mut command: Command, scratch: TempDir) -> Result<Self, AgentError> {
        let mut child = command
            .process_group(0)
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| transient("could not start Claude Code"))?;
        Ok(Self {
            group: child.id(),
            stdin: child.stdin.take(),
            stdout: BufReader::new(child.stdout.take().expect("piped stdout")),
            child,
            frame: Vec::new(),
            output_bytes: 0,
            scratch,
        })
    }

    pub(super) async fn send(&mut self, value: Value) -> Result<(), AgentError> {
        let mut frame = serde_json::to_vec(&value).map_err(|_| protocol("invalid input frame"))?;
        frame.push(b'\n');
        self.stdin
            .as_mut()
            .ok_or_else(|| transient("Claude Code stdin closed"))?
            .write_all(&frame)
            .await
            .map_err(|_| transient("Claude Code stdin failed"))
    }

    pub(super) async fn read(&mut self) -> Result<Value, AgentError> {
        // Preserve the partial frame if a controller select cancels the pending read.
        let mut reader = (&mut self.stdout).take((MAX_FRAME + 1 - self.frame.len()) as u64);
        tokio::select! {
            biased;
            read = reader.read_until(b'\n', &mut self.frame) => {
                read.map_err(|_| transient("Claude Code stdout failed"))?;
            }
            _ = self.child.wait() => return Err(transient("Claude Code exited before a result")),
        }
        if self.frame.is_empty() {
            return Err(transient("Claude Code closed stdout before a result"));
        }
        self.output_bytes += self.frame.len();
        if self.frame.len() > MAX_FRAME || self.output_bytes > MAX_OUTPUT {
            return Err(protocol("Claude Code output exceeded its byte limit"));
        }
        let result = serde_json::from_slice(&self.frame)
            .map_err(|_| protocol("invalid Claude Code stream-json frame"));
        self.frame.clear();
        result
    }

    pub(super) async fn close(&mut self, graceful: bool) -> Result<(), AgentError> {
        self.stdin.take();
        if self.group.is_none() {
            return Ok(());
        }
        if graceful {
            let _ = timeout(STOP_TIMEOUT, async {
                let mut sink = tokio::io::sink();
                tokio::try_join!(
                    self.child.wait(),
                    tokio::io::copy(&mut self.stdout, &mut sink)
                )
            })
            .await;
        }
        if !self.gone() {
            self.kill();
        }
        match timeout(STOP_TIMEOUT, async {
            self.child.wait().await?;
            while !self.gone() {
                sleep(Duration::from_millis(10)).await;
            }
            Ok::<(), io::Error>(())
        })
        .await
        {
            Ok(Ok(())) => {
                self.group = None;
                Ok(())
            }
            _ => Err(AgentError::TeardownUnconfirmed {
                message: "Claude Code process group did not exit before the teardown deadline"
                    .into(),
            }),
        }
    }

    fn gone(&self) -> bool {
        self.group
            .is_some_and(|group| probe_process_group(group) == GroupProbe::Gone)
    }

    fn kill(&self) {
        if let Some(group) = self.group.and_then(|group| i32::try_from(group).ok())
            && group > 0
        {
            let _ = killpg(Pid::from_raw(group), Signal::SIGKILL);
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !self.gone() {
            self.kill();
        }
    }
}
