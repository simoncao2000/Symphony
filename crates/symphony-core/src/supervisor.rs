use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufRead, BufReader, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::thread;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::process::{Child as TokioChild, ChildStdin as TokioChildStdin, Command as TokioCommand};

use crate::agent::TeardownReceipt;
use crate::domain::{TaskId, TrackerId};
use crate::journal::{Journal, JournalError, JournalState, ReconciliationReport};
use crate::tracker::LocalTrackerTxHook;
use crate::worktree::validate_task_key;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::os::unix::process::{CommandExt, ExitStatusExt};

#[cfg(unix)]
use nix::errno::Errno;
#[cfg(unix)]
use nix::sys::signal::{Signal, kill, killpg};
#[cfg(unix)]
use nix::unistd::Pid;

const RECEIPT_SCHEMA_VERSION: u32 = 1;
const MAX_FORWARDED_LINE_BYTES: usize = 4096;
const MAX_FORWARDED_LINES: usize = 256;
const POLL_INTERVAL_MS: u64 = 10;
const SIGKILL_CONFIRM_TIMEOUT_MS: u64 = 10_000;
const SIGKILL_REISSUE_INTERVAL_MS: u64 = 50;

pub const DEFAULT_TEARDOWN_GRACE_MS: u64 = 250;

#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("invalid task key `{key}`: {reason}")]
    InvalidTaskKey { key: String, reason: String },

    #[error("execution lock already held at `{path}`")]
    LockContended { path: PathBuf },

    #[error("invalid worktree directory `{path}`: {reason}")]
    InvalidWorktree { path: PathBuf, reason: String },

    #[error("refusing to publish unconfirmed teardown receipt: {reason}")]
    UnconfirmedTeardown { reason: String },

    #[error("supervisor protocol error: {detail}")]
    Protocol { detail: String },

    #[error("I/O error at `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

/// Stable outside-the-worktree path for a task's exclusive execution lock.
pub fn lock_path_for_task(locks_dir: &Path, task_id: &TaskId) -> Result<PathBuf, SupervisorError> {
    validate_task_key(task_id.as_str()).map_err(|err| SupervisorError::InvalidTaskKey {
        key: task_id.as_str().to_owned(),
        reason: err.to_string(),
    })?;
    Ok(locks_dir.join(format!("{}.lock", task_id.as_str())))
}

/// Stable outside-the-worktree path for a generation's durable teardown receipt.
pub fn receipt_path_for_generation(
    receipts_dir: &Path,
    task_id: &TaskId,
    generation: u64,
) -> Result<PathBuf, SupervisorError> {
    validate_task_key(task_id.as_str()).map_err(|err| SupervisorError::InvalidTaskKey {
        key: task_id.as_str().to_owned(),
        reason: err.to_string(),
    })?;
    Ok(receipts_dir.join(format!("{}-g{generation}.json", task_id.as_str())))
}

/// Exclusive OS file lock held by the worker supervisor outside the worktree across
/// preparation, child execution, teardown grace, SIGKILL escalation, child reap,
/// process-group disappearance confirmation (`ESRCH`), and durable receipt publication.
///
/// Uses Rust 1.89+ `std::fs::File::try_lock()` (zero unsafe code). Rust opens files
/// with `O_CLOEXEC` on Unix, so child processes never inherit this lock descriptor.
/// The lock file is never unlinked so all contenders test the exact same inode.
#[derive(Debug)]
pub struct WorktreeExecutionLock {
    _file: File,
    path: PathBuf,
}

impl WorktreeExecutionLock {
    pub fn try_acquire(lock_path: &Path) -> Result<Option<Self>, SupervisorError> {
        ensure_private_parent_dir(lock_path)?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .map_err(|source| SupervisorError::Io {
                path: lock_path.to_path_buf(),
                source,
            })?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(lock_path, fs::Permissions::from_mode(0o600));
        }

        match file.try_lock() {
            Ok(()) => Ok(Some(Self {
                _file: file,
                path: lock_path.to_path_buf(),
            })),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(source)) => Err(SupervisorError::Io {
                path: lock_path.to_path_buf(),
                source,
            }),
        }
    }

    /// Probes whether another process currently holds the exclusive execution lock.
    pub fn is_held(lock_path: &Path) -> Result<bool, SupervisorError> {
        match OpenOptions::new()
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
        {
            Ok(file) => match file.try_lock() {
                Ok(()) => {
                    drop(file);
                    Ok(false)
                }
                Err(TryLockError::WouldBlock) => Ok(true),
                Err(TryLockError::Error(source)) => Err(SupervisorError::Io {
                    path: lock_path.to_path_buf(),
                    source,
                }),
            },
            Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
            Err(source) => Err(SupervisorError::Io {
                path: lock_path.to_path_buf(),
                source,
            }),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// On-disk JSON payload written durably outside the worktree by the supervisor ONLY after
/// confirmed direct-child reap AND `ESRCH` process-group disappearance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeardownReceiptDocument {
    pub schema_version: u32,
    pub task_id: TaskId,
    pub generation: u64,
    pub worktree_path: PathBuf,
    pub confirmed_at: DateTime<Utc>,
    pub exit_status: Option<i32>,
    pub signal: Option<i32>,
    pub child_reaped: bool,
    pub group_disappeared: bool,
    pub escalated_to_sigkill: bool,
    pub termination_reason: String,
}

/// Result of verifying an on-disk teardown receipt against journal expectations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiptVerification {
    Valid(TeardownReceipt),
    Missing,
    Stale {
        found_generation: u64,
        expected_generation: u64,
    },
    Incomplete {
        reason: String,
    },
}

/// Durably publishes a generation-scoped teardown receipt outside the worktree using:
/// temp file -> `sync_all()` -> atomic rename -> parent directory `sync_all()`.
///
/// Refuses to write unless both `child_reaped` and `group_disappeared` are confirmed true.
pub fn write_teardown_receipt_durable(
    receipt_path: &Path,
    doc: &TeardownReceiptDocument,
) -> Result<TeardownReceipt, SupervisorError> {
    if doc.schema_version != RECEIPT_SCHEMA_VERSION {
        return Err(SupervisorError::UnconfirmedTeardown {
            reason: format!("invalid receipt schema version {}", doc.schema_version),
        });
    }
    if !doc.child_reaped || !doc.group_disappeared {
        return Err(SupervisorError::UnconfirmedTeardown {
            reason: format!(
                "cannot publish receipt without confirmed child reap ({}) and ESRCH group disappearance ({})",
                doc.child_reaped, doc.group_disappeared
            ),
        });
    }

    ensure_private_parent_dir(receipt_path)?;
    let parent = receipt_path.parent().ok_or_else(|| SupervisorError::Io {
        path: receipt_path.to_path_buf(),
        source: io::Error::new(
            ErrorKind::InvalidInput,
            "receipt path has no parent directory",
        ),
    })?;
    let file_name = receipt_path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| SupervisorError::Io {
            path: receipt_path.to_path_buf(),
            source: io::Error::new(ErrorKind::InvalidInput, "invalid receipt file name"),
        })?;

    let bytes = serde_json::to_vec_pretty(doc).map_err(|err| SupervisorError::Protocol {
        detail: format!("failed to serialize teardown receipt: {err}"),
    })?;
    let sha256 = sha256_hex(&bytes);

    let tmp_path = parent.join(format!(".tmp-{file_name}-{}", std::process::id()));
    {
        let mut tmp_file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp_path)
            .map_err(|source| SupervisorError::Io {
                path: tmp_path.clone(),
                source,
            })?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
        }
        tmp_file
            .write_all(&bytes)
            .map_err(|source| SupervisorError::Io {
                path: tmp_path.clone(),
                source,
            })?;
        tmp_file.sync_all().map_err(|source| SupervisorError::Io {
            path: tmp_path.clone(),
            source,
        })?;
    }

    fs::rename(&tmp_path, receipt_path).map_err(|source| SupervisorError::Io {
        path: receipt_path.to_path_buf(),
        source,
    })?;

    let dir_file = File::open(parent).map_err(|source| SupervisorError::Io {
        path: parent.to_path_buf(),
        source,
    })?;
    dir_file.sync_all().map_err(|source| SupervisorError::Io {
        path: parent.to_path_buf(),
        source,
    })?;

    Ok(TeardownReceipt {
        task_id: doc.task_id.clone(),
        generation: doc.generation,
        worktree_path: doc.worktree_path.clone(),
        confirmed_at: doc.confirmed_at,
        exit_status: doc.exit_status,
        signal: doc.signal,
        group_disappeared: doc.group_disappeared,
        receipt_path: receipt_path.to_path_buf(),
        receipt_sha256: Some(sha256),
    })
}

/// Strictly reads and verifies an on-disk teardown receipt file against the journal's
/// expected task ID, generation, and worktree path.
pub fn read_and_verify_teardown_receipt(
    receipt_path: &Path,
    expected_task_id: &TaskId,
    expected_generation: u64,
    expected_worktree_path: Option<&Path>,
) -> ReceiptVerification {
    let meta = match fs::symlink_metadata(receipt_path) {
        Ok(m) => m,
        Err(err) if err.kind() == ErrorKind::NotFound => return ReceiptVerification::Missing,
        Err(err) => {
            return ReceiptVerification::Incomplete {
                reason: format!("failed to stat receipt `{}`: {err}", receipt_path.display()),
            };
        }
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return ReceiptVerification::Incomplete {
            reason: format!(
                "receipt path `{}` is not a regular file",
                receipt_path.display()
            ),
        };
    }

    let bytes = match fs::read(receipt_path) {
        Ok(b) => b,
        Err(err) => {
            return ReceiptVerification::Incomplete {
                reason: format!("failed to read receipt `{}`: {err}", receipt_path.display()),
            };
        }
    };
    let sha256 = sha256_hex(&bytes);
    let doc: TeardownReceiptDocument = match serde_json::from_slice(&bytes) {
        Ok(d) => d,
        Err(err) => {
            return ReceiptVerification::Incomplete {
                reason: format!("malformed teardown receipt JSON: {err}"),
            };
        }
    };

    if doc.schema_version != RECEIPT_SCHEMA_VERSION {
        return ReceiptVerification::Incomplete {
            reason: format!("unsupported receipt schema version {}", doc.schema_version),
        };
    }
    if doc.task_id != *expected_task_id {
        return ReceiptVerification::Incomplete {
            reason: format!(
                "receipt task_id `{}` does not match expected `{}`",
                doc.task_id, expected_task_id
            ),
        };
    }
    if doc.generation != expected_generation {
        return ReceiptVerification::Stale {
            found_generation: doc.generation,
            expected_generation,
        };
    }
    if !doc.child_reaped {
        return ReceiptVerification::Incomplete {
            reason: "receipt reports direct child was not reaped".to_owned(),
        };
    }
    if !doc.group_disappeared {
        return ReceiptVerification::Incomplete {
            reason: "receipt does not confirm process group disappearance (ESRCH)".to_owned(),
        };
    }
    if let Some(expected_wt) = expected_worktree_path {
        let doc_wt =
            fs::canonicalize(&doc.worktree_path).unwrap_or_else(|_| doc.worktree_path.clone());
        let exp_wt = fs::canonicalize(expected_wt).unwrap_or_else(|_| expected_wt.to_path_buf());
        if doc_wt != exp_wt {
            return ReceiptVerification::Incomplete {
                reason: format!(
                    "receipt worktree `{}` does not match expected `{}`",
                    doc_wt.display(),
                    exp_wt.display()
                ),
            };
        }
    }

    ReceiptVerification::Valid(TeardownReceipt {
        task_id: doc.task_id,
        generation: doc.generation,
        worktree_path: doc.worktree_path,
        confirmed_at: doc.confirmed_at,
        exit_status: doc.exit_status,
        signal: doc.signal,
        group_disappeared: doc.group_disappeared,
        receipt_path: receipt_path.to_path_buf(),
        receipt_sha256: Some(sha256),
    })
}

/// Result of probing an owned Unix process group via `killpg(pgid, None)`.
///
/// On Darwin, `EPERM` is treated as `Present` (unconfirmed) — ONLY `ESRCH` confirms
/// process-group disappearance (per P-C feasibility evidence).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupProbe {
    Gone,
    Present,
}

#[cfg(unix)]
pub fn probe_process_group(pgid: u32) -> GroupProbe {
    let Ok(raw) = i32::try_from(pgid) else {
        return GroupProbe::Present;
    };
    if raw <= 0 {
        return GroupProbe::Present;
    }
    match killpg(Pid::from_raw(raw), None) {
        Err(Errno::ESRCH) => GroupProbe::Gone,
        Ok(()) | Err(Errno::EPERM) | Err(_) => GroupProbe::Present,
    }
}

#[cfg(unix)]
pub fn probe_process_alive(pid: u32) -> bool {
    let Ok(raw) = i32::try_from(pid) else {
        return false;
    };
    if raw <= 0 {
        return false;
    }
    !matches!(kill(Pid::from_raw(raw), None), Err(Errno::ESRCH))
}

/// Launch specification written as line 1 on the private supervisor's stdin pipe.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SupervisorLaunchSpec {
    pub task_id: TaskId,
    pub generation: u64,
    pub worktree_path: PathBuf,
    pub lock_path: PathBuf,
    pub receipt_path: PathBuf,
    pub program: PathBuf,
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default = "default_true")]
    pub clear_env: bool,
    #[serde(default = "default_grace_ms")]
    pub grace_period_ms: u64,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Optional deterministic test hook to pause after confirmed reap/ESRCH and before
    /// durable receipt publication (used exclusively to test abrupt supervisor death
    /// in that exact crash window).
    #[serde(default)]
    pub pause_after_reap_before_receipt_ms: Option<u64>,
}

const fn default_true() -> bool {
    true
}

const fn default_grace_ms() -> u64 {
    DEFAULT_TEARDOWN_GRACE_MS
}

/// Control messages sent from controller to supervisor over the dedicated stdin pipe.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum SupervisorCommand {
    Cancel { reason: String },
    CloseChildStdin,
}

/// Structured JSON-lines events emitted by the supervisor on stdout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum SupervisorEvent {
    LockAcquired {
        supervisor_pid: u32,
    },
    LockContended {
        lock_path: PathBuf,
    },
    ChildSpawned {
        supervisor_pid: u32,
        child_pid: u32,
        pgid: u32,
    },
    ChildStdout {
        line: String,
    },
    ChildStderr {
        line: String,
    },
    ChildReaped {
        exit_status: Option<i32>,
        signal: Option<i32>,
        group_disappeared: bool,
    },
    TeardownComplete {
        receipt: TeardownReceipt,
    },
    TeardownUnconfirmed {
        reason: String,
    },
    Error {
        message: String,
    },
}

enum StdinCtrlMsg {
    Cancel(String),
    CloseChildStdin,
    ControllerEof,
}

/// Synchronous entry point for the private `symphony __worker-supervisor` subcommand.
///
/// Uses its stdin as the dedicated controller-lifetime pipe:
/// 1. Reads line 1 (`SupervisorLaunchSpec`).
/// 2. Acquires the exclusive outside-the-worktree `WorktreeExecutionLock` and holds it
///    through preparation, child execution, grace, SIGKILL escalation, direct-child reap,
///    `ESRCH` group disappearance confirmation, and durable receipt publication.
/// 3. Spawns the child in its own process group (`CommandExt::process_group(0)`).
/// 4. On `Cancel`, stdin EOF (controller crash/SIGKILL/SIGTERM), deadline expiry, or
///    lingering descendants after leader exit: closes child stdin, sends group `SIGTERM`,
///    waits bounded grace, escalates to group `SIGKILL`, reaps direct child, and polls
///    `killpg(pgid, None)` until `ESRCH`.
/// 5. Only after confirmed child reap AND `ESRCH`, durably publishes the generation-scoped
///    `TeardownReceipt` and THEN releases the execution lock.
pub fn run_supervisor_from_stdio() -> Result<(), SupervisorError> {
    let stdout_writer = Arc::new(Mutex::new(io::stdout()));
    let emit = |event: &SupervisorEvent| {
        if let Ok(mut out) = stdout_writer.lock()
            && let Ok(line) = serde_json::to_string(event)
        {
            let _ = writeln!(out, "{line}");
            let _ = out.flush();
        }
    };

    let stdin = io::stdin();
    let mut stdin_reader = BufReader::new(stdin);
    let mut first_line = String::new();
    let n = stdin_reader
        .read_line(&mut first_line)
        .map_err(|source| SupervisorError::Io {
            path: PathBuf::from("<stdin>"),
            source,
        })?;
    if n == 0 {
        return Err(SupervisorError::Protocol {
            detail: "supervisor stdin closed before receiving launch specification".to_owned(),
        });
    }

    let spec: SupervisorLaunchSpec =
        serde_json::from_str(&first_line).map_err(|err| SupervisorError::Protocol {
            detail: format!("invalid supervisor launch specification: {err}"),
        })?;

    // 1. Acquire exclusive execution lock OUTSIDE the worktree before anything else.
    let exec_lock = match WorktreeExecutionLock::try_acquire(&spec.lock_path)? {
        Some(lock) => lock,
        None => {
            emit(&SupervisorEvent::LockContended {
                lock_path: spec.lock_path.clone(),
            });
            return Err(SupervisorError::LockContended {
                path: spec.lock_path,
            });
        }
    };
    let supervisor_pid = std::process::id();
    emit(&SupervisorEvent::LockAcquired { supervisor_pid });

    // 2. Validate worktree path exists and is not a symlink.
    let wt_meta =
        fs::symlink_metadata(&spec.worktree_path).map_err(|source| SupervisorError::Io {
            path: spec.worktree_path.clone(),
            source,
        })?;
    if wt_meta.file_type().is_symlink() || !wt_meta.is_dir() {
        let msg = format!(
            "worktree path `{}` must be a real directory (not a symlink)",
            spec.worktree_path.display()
        );
        emit(&SupervisorEvent::Error {
            message: msg.clone(),
        });
        drop(exec_lock);
        return Err(SupervisorError::InvalidWorktree {
            path: spec.worktree_path,
            reason: msg,
        });
    }

    // 3. Spawn child in its own process group (`pgid == child.id()`).
    let mut cmd = Command::new(&spec.program);
    cmd.args(&spec.args)
        .current_dir(&spec.worktree_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if spec.clear_env {
        cmd.env_clear();
    }
    cmd.envs(&spec.env);
    #[cfg(unix)]
    {
        cmd.process_group(0);
    }

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(source) => {
            emit(&SupervisorEvent::Error {
                message: format!(
                    "failed to spawn child `{}`: {source}",
                    spec.program.display()
                ),
            });
            drop(exec_lock);
            return Err(SupervisorError::Io {
                path: spec.program,
                source,
            });
        }
    };

    let child_pid = child.id();
    let pgid = child_pid;
    emit(&SupervisorEvent::ChildSpawned {
        supervisor_pid,
        child_pid,
        pgid,
    });

    let mut child_stdin = child.stdin.take();
    let child_stdout = child.stdout.take();
    let child_stderr = child.stderr.take();

    // Forward bounded child stdout/stderr lines so pipes never deadlock.
    let stdout_thread = child_stdout.map(|pipe| {
        let writer = Arc::clone(&stdout_writer);
        thread::spawn(move || drain_child_stream(pipe, writer, false))
    });
    let stderr_thread = child_stderr.map(|pipe| {
        let writer = Arc::clone(&stdout_writer);
        thread::spawn(move || drain_child_stream(pipe, writer, true))
    });

    // Dedicated stdin monitor thread: detects controller commands OR controller EOF (crash).
    let (ctrl_tx, ctrl_rx) = std_mpsc::channel::<StdinCtrlMsg>();
    thread::spawn(move || {
        let mut line = String::new();
        loop {
            line.clear();
            match stdin_reader.read_line(&mut line) {
                Ok(0) => {
                    let _ = ctrl_tx.send(StdinCtrlMsg::ControllerEof);
                    break;
                }
                Ok(_) => {
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    match serde_json::from_str::<SupervisorCommand>(trimmed) {
                        Ok(SupervisorCommand::Cancel { reason }) => {
                            let _ = ctrl_tx.send(StdinCtrlMsg::Cancel(reason));
                        }
                        Ok(SupervisorCommand::CloseChildStdin) => {
                            let _ = ctrl_tx.send(StdinCtrlMsg::CloseChildStdin);
                        }
                        Err(_) => {
                            // Treat malformed control command as cancellation to fail closed.
                            let _ = ctrl_tx.send(StdinCtrlMsg::Cancel(
                                "malformed supervisor control frame".to_owned(),
                            ));
                        }
                    }
                }
                Err(_) => {
                    let _ = ctrl_tx.send(StdinCtrlMsg::ControllerEof);
                    break;
                }
            }
        }
    });

    let deadline = spec
        .timeout_ms
        .map(|ms| Instant::now() + Duration::from_millis(ms));

    let mut exit_status: Option<ExitStatus> = None;
    let mut termination_reason = "child exited normally".to_owned();
    let mut need_signal_teardown = false;

    // 4. Active monitoring loop.
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            exit_status = Some(status);
            // Even when the leader exits on its own, descendants in the process group may still
            // be alive (P-C leader-first exit case). Require ESRCH before returning!
            #[cfg(unix)]
            if probe_process_group(pgid) != GroupProbe::Gone {
                termination_reason = "leader exited with lingering descendants".to_owned();
                need_signal_teardown = true;
            }
            break;
        }

        while let Ok(msg) = ctrl_rx.try_recv() {
            match msg {
                StdinCtrlMsg::CloseChildStdin => {
                    drop(child_stdin.take());
                }
                StdinCtrlMsg::Cancel(reason) => {
                    termination_reason = format!("canceled: {reason}");
                    need_signal_teardown = true;
                    break;
                }
                StdinCtrlMsg::ControllerEof => {
                    termination_reason = "controller control pipe closed (EOF)".to_owned();
                    need_signal_teardown = true;
                    break;
                }
            }
        }
        if need_signal_teardown {
            break;
        }

        if let Some(dl) = deadline
            && Instant::now() >= dl
        {
            termination_reason = "supervisor execution deadline exceeded".to_owned();
            need_signal_teardown = true;
            break;
        }

        thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
    }

    // 5. Close child stdin immediately on teardown.
    drop(child_stdin.take());

    let mut escalated_to_sigkill = false;

    #[cfg(unix)]
    if need_signal_teardown
        || exit_status.is_none()
        || probe_process_group(pgid) != GroupProbe::Gone
    {
        let pgid_nix = Pid::from_raw(pgid as i32);

        // Send graceful group SIGTERM.
        let _ = killpg(pgid_nix, Signal::SIGTERM);

        // Wait up to grace_period_ms for direct-child reap AND ESRCH group disappearance.
        let grace_deadline = Instant::now() + Duration::from_millis(spec.grace_period_ms);
        while Instant::now() < grace_deadline {
            if exit_status.is_none()
                && let Ok(Some(status)) = child.try_wait()
            {
                exit_status = Some(status);
            }
            if exit_status.is_some() && probe_process_group(pgid) == GroupProbe::Gone {
                break;
            }
            thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
        }

        // Escalate to group SIGKILL if direct child is not reaped OR group is not ESRCH.
        if exit_status.is_none() || probe_process_group(pgid) != GroupProbe::Gone {
            escalated_to_sigkill = true;
            let _ = killpg(pgid_nix, Signal::SIGKILL);
            let kill_deadline = Instant::now() + Duration::from_millis(SIGKILL_CONFIRM_TIMEOUT_MS);
            let mut last_reissue = Instant::now();
            while Instant::now() < kill_deadline {
                if exit_status.is_none()
                    && let Ok(Some(status)) = child.try_wait()
                {
                    exit_status = Some(status);
                }
                if exit_status.is_some() && probe_process_group(pgid) == GroupProbe::Gone {
                    break;
                }
                if last_reissue.elapsed() >= Duration::from_millis(SIGKILL_REISSUE_INTERVAL_MS) {
                    let _ = killpg(pgid_nix, Signal::SIGKILL);
                    last_reissue = Instant::now();
                }
                thread::sleep(Duration::from_millis(POLL_INTERVAL_MS));
            }
        }
    }

    // Final non-blocking reap attempt.
    if exit_status.is_none()
        && let Ok(Some(status)) = child.try_wait()
    {
        exit_status = Some(status);
    }

    let child_reaped = exit_status.is_some();
    #[cfg(unix)]
    let group_disappeared = child_reaped && probe_process_group(pgid) == GroupProbe::Gone;
    #[cfg(not(unix))]
    let group_disappeared = child_reaped;

    let exit_code = exit_status.and_then(|s| s.code());
    #[cfg(unix)]
    let exit_signal = exit_status.and_then(|s| s.signal());
    #[cfg(not(unix))]
    let exit_signal: Option<i32> = None;

    // Drain stream threads briefly (pipes are closed once group is ESRCH).
    if let Some(handle) = stdout_thread {
        let _ = handle.join();
    }
    if let Some(handle) = stderr_thread {
        let _ = handle.join();
    }

    emit(&SupervisorEvent::ChildReaped {
        exit_status: exit_code,
        signal: exit_signal,
        group_disappeared,
    });

    if let Some(pause_ms) = spec.pause_after_reap_before_receipt_ms
        && pause_ms > 0
    {
        thread::sleep(Duration::from_millis(pause_ms));
    }

    // 6. Publish durable teardown receipt WHILE STILL HOLDING `exec_lock`!
    let result = if child_reaped && group_disappeared {
        let doc = TeardownReceiptDocument {
            schema_version: RECEIPT_SCHEMA_VERSION,
            task_id: spec.task_id,
            generation: spec.generation,
            worktree_path: spec.worktree_path,
            confirmed_at: Utc::now(),
            exit_status: exit_code,
            signal: exit_signal,
            child_reaped,
            group_disappeared,
            escalated_to_sigkill,
            termination_reason,
        };
        match write_teardown_receipt_durable(&spec.receipt_path, &doc) {
            Ok(receipt) => {
                emit(&SupervisorEvent::TeardownComplete { receipt });
                Ok(())
            }
            Err(err) => {
                emit(&SupervisorEvent::TeardownUnconfirmed {
                    reason: err.to_string(),
                });
                Err(err)
            }
        }
    } else {
        let reason = format!(
            "unconfirmed teardown: child_reaped={child_reaped}, group_disappeared={group_disappeared}"
        );
        emit(&SupervisorEvent::TeardownUnconfirmed {
            reason: reason.clone(),
        });
        Err(SupervisorError::UnconfirmedTeardown { reason })
    };

    // 7. Release exclusive execution lock ONLY AFTER receipt publication completes.
    drop(exec_lock);
    result
}

/// Async controller handle to a running `symphony __worker-supervisor` subprocess.
pub struct SupervisorProcess {
    child: TokioChild,
    stdin: Option<TokioChildStdin>,
    stdout_lines: tokio::io::Lines<TokioBufReader<tokio::process::ChildStdout>>,
    supervisor_pid: Option<u32>,
}

impl SupervisorProcess {
    /// Launches `supervisor_bin __worker-supervisor` in its own process group with stdin
    /// as the dedicated controller-lifetime pipe, then writes `spec` as line 1.
    pub async fn spawn(
        supervisor_bin: &Path,
        spec: &SupervisorLaunchSpec,
    ) -> Result<Self, SupervisorError> {
        let mut cmd = TokioCommand::new(supervisor_bin);
        cmd.arg("__worker-supervisor")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null());
        #[cfg(unix)]
        {
            // Place supervisor in its own process group so controller SIGTERM/SIGKILL
            // triggers deterministic stdin-EOF teardown rather than bypassing the supervisor.
            cmd.process_group(0);
        }

        let mut child = cmd.spawn().map_err(|source| SupervisorError::Io {
            path: supervisor_bin.to_path_buf(),
            source,
        })?;
        let supervisor_pid = child.id();

        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| SupervisorError::Protocol {
                detail: "supervisor stdin pipe unavailable".to_owned(),
            })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| SupervisorError::Protocol {
                detail: "supervisor stdout pipe unavailable".to_owned(),
            })?;

        let mut encoded = serde_json::to_string(spec).map_err(|err| SupervisorError::Protocol {
            detail: format!("failed to serialize launch spec: {err}"),
        })?;
        encoded.push('\n');
        stdin
            .write_all(encoded.as_bytes())
            .await
            .map_err(|source| SupervisorError::Io {
                path: PathBuf::from("<supervisor-stdin>"),
                source,
            })?;
        stdin.flush().await.map_err(|source| SupervisorError::Io {
            path: PathBuf::from("<supervisor-stdin>"),
            source,
        })?;

        let stdout_lines = TokioBufReader::new(stdout).lines();

        Ok(Self {
            child,
            stdin: Some(stdin),
            stdout_lines,
            supervisor_pid,
        })
    }

    pub fn pid(&self) -> Option<u32> {
        self.supervisor_pid
    }

    /// Sends a cancellation command over the dedicated controller pipe.
    pub async fn send_cancel(&mut self, reason: impl Into<String>) -> Result<(), SupervisorError> {
        if let Some(stdin) = self.stdin.as_mut() {
            let cmd = SupervisorCommand::Cancel {
                reason: reason.into(),
            };
            let mut encoded =
                serde_json::to_string(&cmd).map_err(|err| SupervisorError::Protocol {
                    detail: format!("failed to serialize cancel command: {err}"),
                })?;
            encoded.push('\n');
            let _ = stdin.write_all(encoded.as_bytes()).await;
            let _ = stdin.flush().await;
        }
        Ok(())
    }

    /// Closes the dedicated controller stdin pipe (triggers EOF teardown in the supervisor).
    pub fn close_control_pipe(&mut self) {
        self.stdin.take();
    }

    /// Reads the next structured `SupervisorEvent` from the supervisor's stdout stream.
    pub async fn next_event(&mut self) -> Result<Option<SupervisorEvent>, SupervisorError> {
        match self.stdout_lines.next_line().await {
            Ok(Some(line)) => {
                let event = serde_json::from_str::<SupervisorEvent>(&line).map_err(|err| {
                    SupervisorError::Protocol {
                        detail: format!("invalid supervisor event `{line}`: {err}"),
                    }
                })?;
                Ok(Some(event))
            }
            Ok(None) => Ok(None),
            Err(source) => Err(SupervisorError::Io {
                path: PathBuf::from("<supervisor-stdout>"),
                source,
            }),
        }
    }

    /// Waits for the supervisor process itself to exit and reaps it.
    pub async fn wait(&mut self) -> Result<ExitStatus, SupervisorError> {
        self.child
            .wait()
            .await
            .map_err(|source| SupervisorError::Io {
                path: PathBuf::from("<supervisor-child>"),
                source,
            })
    }
}

/// Controller directories inspected during startup crash recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryPaths {
    pub locks_dir: PathBuf,
    pub receipts_dir: PathBuf,
}

impl RecoveryPaths {
    pub fn new(locks_dir: PathBuf, receipts_dir: PathBuf) -> Self {
        Self {
            locks_dir,
            receipts_dir,
        }
    }
}

/// Inspects on-disk execution locks and generation-scoped teardown receipts for every
/// interrupted live/canceling/recovering generation, consumes valid receipts into the
/// journal, and reconciles startup state WITHOUT ever signaling any PID from the journal.
///
/// Rules (per SPEC and P-C):
/// - Execution lock held -> keep reservation in `Recovering`; do NOT start replacement.
/// - Execution lock free + valid generation-scoped receipt -> consume receipt and recover
///   (`Canceling` -> `Canceled`; live -> `RetryWait` for eligibility refresh).
/// - Execution lock free + missing, stale (wrong generation), or incomplete receipt ->
///   fence (`Blocked`, `fenced = true`), retain evidence, never launch overlapping worker.
pub async fn reconcile_startup_from_disk(
    journal: &Journal,
    tracker_id: &TrackerId,
    tx_hook: Option<Arc<dyn LocalTrackerTxHook>>,
    paths: &RecoveryPaths,
    now: DateTime<Utc>,
) -> Result<ReconciliationReport, JournalError> {
    let records = journal.list_tasks(tracker_id).await?;
    let mut locked_tasks = HashSet::new();
    let mut fencing_reasons = HashMap::new();

    for rec in records {
        let in_flight_cleanup = matches!(
            rec.cleanup_state.as_deref(),
            Some("running_before_remove" | "removing")
        );
        let in_flight_execution = matches!(
            rec.state,
            JournalState::Preparing
                | JournalState::Running
                | JournalState::Verifying
                | JournalState::Canceling
                | JournalState::Recovering
        );
        if !in_flight_execution && !in_flight_cleanup {
            continue;
        }

        let lock_path = match lock_path_for_task(&paths.locks_dir, &rec.task_id) {
            Ok(p) => p,
            Err(err) => {
                fencing_reasons.insert(
                    rec.task_id.clone(),
                    format!("ambiguous ownership on restart: invalid task key for lock: {err}"),
                );
                continue;
            }
        };

        match WorktreeExecutionLock::is_held(&lock_path) {
            Ok(true) => {
                locked_tasks.insert(rec.task_id.clone());
                continue;
            }
            Ok(false) => {}
            Err(err) => {
                fencing_reasons.insert(
                    rec.task_id.clone(),
                    format!(
                        "ambiguous ownership on restart: failed to probe execution lock: {err}"
                    ),
                );
                continue;
            }
        }

        if !in_flight_execution {
            continue;
        }

        let gen_id = rec.claimed_generation.unwrap_or(rec.current_generation);

        // Execution lock is free. Verify whether a valid receipt exists on disk for the
        // exact expected `(task_id, generation, worktree_path)`.
        let receipt_path =
            match receipt_path_for_generation(&paths.receipts_dir, &rec.task_id, gen_id) {
                Ok(p) => p,
                Err(err) => {
                    fencing_reasons.insert(
                        rec.task_id.clone(),
                        format!("ambiguous ownership on restart: invalid receipt path: {err}"),
                    );
                    continue;
                }
            };

        match read_and_verify_teardown_receipt(
            &receipt_path,
            &rec.task_id,
            gen_id,
            rec.worktree_path.as_deref(),
        ) {
            ReceiptVerification::Valid(receipt) => {
                journal.record_teardown_receipt(tracker_id, receipt).await?;
            }
            ReceiptVerification::Missing => {
                // Distinguish stale receipt from an earlier generation vs completely missing.
                if let Some(stale_gen) =
                    find_other_generation_receipt(&paths.receipts_dir, &rec.task_id, gen_id)
                {
                    fencing_reasons.insert(
                        rec.task_id.clone(),
                        format!(
                            "ambiguous ownership on restart: execution lock is free but only stale receipt for generation {stale_gen} exists (expected generation {gen_id})"
                        ),
                    );
                } else {
                    fencing_reasons.insert(
                        rec.task_id.clone(),
                        format!(
                            "ambiguous ownership on restart: execution lock is free with missing teardown receipt for generation {gen_id}"
                        ),
                    );
                }
            }
            ReceiptVerification::Stale {
                found_generation,
                expected_generation,
            } => {
                fencing_reasons.insert(
                    rec.task_id.clone(),
                    format!(
                        "ambiguous ownership on restart: stale teardown receipt for generation {found_generation} (expected generation {expected_generation})"
                    ),
                );
            }
            ReceiptVerification::Incomplete { reason } => {
                fencing_reasons.insert(
                    rec.task_id.clone(),
                    format!(
                        "ambiguous ownership on restart: incomplete teardown receipt for generation {gen_id}: {reason}"
                    ),
                );
            }
        }
    }

    journal
        .reconcile_on_startup_with_locked(tracker_id, tx_hook, &locked_tasks, &fencing_reasons, now)
        .await
}

fn find_other_generation_receipt(
    receipts_dir: &Path,
    task_id: &TaskId,
    expected_gen: u64,
) -> Option<u64> {
    let entries = fs::read_dir(receipts_dir).ok()?;
    let prefix = format!("{}-g", task_id.as_str());
    let mut highest: Option<u64> = None;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if let Some(rest) = name_str.strip_prefix(&prefix)
            && let Some(gen_str) = rest.strip_suffix(".json")
            && let Ok(found) = gen_str.parse::<u64>()
            && found != expected_gen
        {
            highest = Some(highest.map_or(found, |h| h.max(found)));
        }
    }
    highest
}

fn drain_child_stream<R: io::Read>(reader: R, writer: Arc<Mutex<io::Stdout>>, is_stderr: bool) {
    let mut buf_reader = BufReader::new(reader);
    let mut line_buf = Vec::new();
    let mut forwarded = 0usize;
    loop {
        line_buf.clear();
        match buf_reader.read_until(b'\n', &mut line_buf) {
            Ok(0) => break,
            Ok(_) => {
                if forwarded < MAX_FORWARDED_LINES {
                    forwarded += 1;
                    let truncated_len = line_buf.len().min(MAX_FORWARDED_LINE_BYTES);
                    let text = String::from_utf8_lossy(&line_buf[..truncated_len])
                        .trim_end_matches(&['\r', '\n'][..])
                        .to_owned();
                    let event = if is_stderr {
                        SupervisorEvent::ChildStderr { line: text }
                    } else {
                        SupervisorEvent::ChildStdout { line: text }
                    };
                    if let Ok(mut out) = writer.lock()
                        && let Ok(encoded) = serde_json::to_string(&event)
                    {
                        let _ = writeln!(out, "{encoded}");
                        let _ = out.flush();
                    }
                }
            }
            Err(_) => break,
        }
    }
}

fn ensure_private_parent_dir(path: &Path) -> Result<(), SupervisorError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent).map_err(|source| SupervisorError::Io {
            path: parent.to_path_buf(),
            source,
        })?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
        }
    }
    Ok(())
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}
