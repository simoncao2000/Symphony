//! On-demand background service start for commands that hand work to the scheduler.
//!
//! Ownership: the spawned `symphony start` runs in its own process group with null stdin and
//! its output appended to `<state-dir>/logs/service.log`, so it survives the CLI exiting and
//! ignores terminal Ctrl-C. The CLI never kills it; `symphony stop` does. A child that exits
//! while the CLI waits is reaped with `try_wait`; a running child is re-parented to init when
//! the short-lived CLI exits, so no zombie is left behind.
//!
//! Single service: the existing project lock decides who may start. A CLI spawns only after
//! it could take (and immediately release) the lock. A second `symphony start` that loses the
//! race fails on that lock and exits, and every waiter keeps polling the socket until the
//! winner answers.

use std::fs::OpenOptions;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::ipc::{IpcRequest, send_request};
use crate::project::{ProjectLock, ProjectPaths};

/// Set to any non-empty value other than `0` to keep commands offline when no service runs.
pub const NO_AUTOSTART_ENV: &str = "SYMPHONY_NO_AUTOSTART";
const READY_TIMEOUT: Duration = Duration::from_secs(15);
const POLL_INTERVAL: Duration = Duration::from_millis(100);

pub fn disabled() -> bool {
    std::env::var_os(NO_AUTOSTART_ENV).is_some_and(|v| !v.is_empty() && v != "0")
}

async fn service_ready(paths: &ProjectPaths) -> bool {
    send_request(&paths.socket_path, &IpcRequest::Status)
        .await
        .is_ok()
}

fn spawn_service(paths: &ProjectPaths, state_dir_override: Option<&Path>) -> Result<Child> {
    paths.ensure_dirs()?;
    let log_path = service_log_path(paths);
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .mode(0o600)
        .open(&log_path)
        .with_context(|| format!("failed to open service log `{}`", log_path.display()))?;
    // `mode` applies only on create; tighten a log left by an older run too.
    log.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    let repo_dir = paths.workflow_path.parent().unwrap_or(Path::new("."));
    let mut command = Command::new(std::env::current_exe()?);
    // The child runs from the repo root, so hand it the already-absolute state dir.
    if crate::project::effective_state_dir_override(state_dir_override)?.is_some() {
        command.arg("--state-dir").arg(&paths.state_dir);
    }
    command
        .arg("start")
        .arg("--workflow")
        .arg(&paths.workflow_path)
        .current_dir(repo_dir)
        .stdin(Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log)
        .process_group(0);
    command
        .spawn()
        .context("failed to spawn background `symphony start`")
}

pub fn service_log_path(paths: &ProjectPaths) -> PathBuf {
    paths.logs_dir.join("service.log")
}

/// Starts the project service in the background unless one already answers on the socket.
/// Returns the PID of the service this call started, or `None` when one was already running.
pub async fn ensure_service(
    paths: &ProjectPaths,
    state_dir_override: Option<&Path>,
) -> Result<Option<u32>> {
    crate::project::validate_socket_path(&paths.socket_path)?;
    let deadline = Instant::now() + READY_TIMEOUT;
    let mut child: Option<Child> = None;
    let mut child_failed = false;
    loop {
        if service_ready(paths).await {
            let alive = child
                .as_mut()
                .is_some_and(|c| matches!(c.try_wait(), Ok(None)));
            return Ok(child.filter(|_| alive).map(|c| c.id()));
        }
        let child_exited = match child.as_mut() {
            Some(c) => c.try_wait()?.is_some(),
            None => true,
        };
        // A held lock means a service (or an offline mutation) owns the project: wait for it.
        if child_exited && ProjectLock::try_acquire(&paths.lock_path)?.is_some() {
            if child_failed || child.is_some() {
                bail!(
                    "background service exited before it was ready; see `{}`",
                    service_log_path(paths).display()
                );
            }
            child = Some(spawn_service(paths, state_dir_override)?);
        } else if child_exited && child.is_some() {
            child_failed = true;
            child = None;
        }
        if Instant::now() >= deadline {
            bail!(
                "service did not become ready within {}s; see `{}`",
                READY_TIMEOUT.as_secs(),
                service_log_path(paths).display()
            );
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

/// Best-effort autostart before a command that hands work to the scheduler. Failures only warn:
/// the command then runs exactly as it does with the service stopped.
pub async fn autostart(paths: &ProjectPaths, state_dir_override: Option<&Path>) {
    if disabled() {
        return;
    }
    match ensure_service(paths, state_dir_override).await {
        Ok(Some(pid)) => eprintln!(
            "Started Symphony service in the background (pid {pid}); log: {}; stop it with `symphony stop`.",
            service_log_path(paths).display()
        ),
        Ok(None) => {}
        Err(err) => eprintln!(
            "warning: could not start the Symphony service ({err:#}); continuing without it. Set {NO_AUTOSTART_ENV}=1 to skip autostart."
        ),
    }
}
