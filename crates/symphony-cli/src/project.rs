use std::fs::{self, File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

/// Resolved private per-user state paths for one canonical Symphony project.
#[derive(Debug, Clone)]
pub struct ProjectPaths {
    pub project_id: String,
    pub state_dir: PathBuf,
    pub workflow_path: PathBuf,
    pub lock_path: PathBuf,
    pub socket_path: PathBuf,
    pub db_path: PathBuf,
    pub locks_dir: PathBuf,
    pub receipts_dir: PathBuf,
    pub evidence_dir: PathBuf,
    pub logs_dir: PathBuf,
}

impl ProjectPaths {
    /// Resolves project paths from an explicit `--state-dir` / `SYMPHONY_STATE_DIR`
    /// override, or from the canonical Git common directory so alternate worktrees
    /// share the exact same project identity, lock file, socket, and SQLite database.
    pub fn resolve(state_dir_override: Option<PathBuf>) -> Result<Self> {
        let effective_override = effective_state_dir_override(state_dir_override.as_deref())?;
        let (project_id, state_dir) = if let Some(dir) = effective_override {
            let hash = short_sha256(dir.to_string_lossy().as_bytes());
            (hash, dir)
        } else {
            let common_dir = resolve_git_path("--git-common-dir")?;
            let canonical = fs::canonicalize(&common_dir).with_context(|| {
                format!(
                    "failed to canonicalize Git common directory `{}`",
                    common_dir.display()
                )
            })?;
            let project_id = short_sha256(canonical.to_string_lossy().as_bytes());
            let base = default_user_state_root()?;
            (project_id.clone(), base.join(project_id))
        };

        let workflow_path = resolve_git_path("--show-toplevel")
            .unwrap_or(std::env::current_dir()?)
            .join("WORKFLOW.md");
        Ok(Self {
            project_id,
            workflow_path,
            lock_path: state_dir.join("project.lock"),
            socket_path: state_dir.join("ctl.sock"),
            db_path: state_dir.join("symphony.db"),
            locks_dir: state_dir.join("locks"),
            receipts_dir: state_dir.join("receipts"),
            evidence_dir: state_dir.join("evidence"),
            logs_dir: state_dir.join("logs"),
            state_dir,
        })
    }

    /// Resolves the default worktree root (`<state-dir>/worktrees`) for a repository at `repo_root`.
    pub fn default_workspace_root_for_repo(
        repo_root: &Path,
        state_dir_override: Option<&Path>,
    ) -> Result<PathBuf> {
        let state_dir = if let Some(dir) = effective_state_dir_override(state_dir_override)? {
            dir
        } else {
            let common_dir = resolve_git_path_in(Some(repo_root), "--git-common-dir")?;
            let canonical = fs::canonicalize(&common_dir).with_context(|| {
                format!(
                    "failed to canonicalize Git common directory `{}`",
                    common_dir.display()
                )
            })?;
            let project_id = short_sha256(canonical.to_string_lossy().as_bytes());
            let base =
                default_user_state_root().unwrap_or_else(|_| std::env::temp_dir().join("symphony"));
            base.join(project_id)
        };
        Ok(default_workspace_root(&state_dir))
    }

    /// Ensures the private per-user project state directory (and subdirectories) exist
    /// with owner-only (`0o700`) permissions on Unix.
    pub fn ensure_dirs(&self) -> Result<()> {
        for dir in [
            &self.state_dir,
            &self.locks_dir,
            &self.receipts_dir,
            &self.evidence_dir,
            &self.logs_dir,
        ] {
            fs::create_dir_all(dir)
                .with_context(|| format!("failed to create directory `{}`", dir.display()))?;
            #[cfg(unix)]
            {
                fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("failed to set 0o700 on `{}`", dir.display()))?;
            }
        }
        Ok(())
    }
}

/// The `--state-dir` / `SYMPHONY_STATE_DIR` override, made absolute against the current
/// directory so a background service started from the repo root shares the CLI's state.
pub fn effective_state_dir_override(explicit: Option<&Path>) -> Result<Option<PathBuf>> {
    let dir = explicit.map(Path::to_path_buf).or_else(|| {
        std::env::var_os("SYMPHONY_STATE_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    });
    dir.map(|dir| {
        std::path::absolute(&dir)
            .with_context(|| format!("failed to make state dir `{}` absolute", dir.display()))
    })
    .transpose()
}

/// Worktree root used when WORKFLOW.md omits `workspace.root`: `<state-dir>/worktrees`.
pub fn default_workspace_root(state_dir: &Path) -> PathBuf {
    state_dir.join("worktrees")
}

/// Exclusive OS file lock held on a stable path and inode (`project.lock`) using
/// Rust 1.89+ stable `std::fs::File::try_lock()` (zero unsafe code).
///
/// The lock file is never unlinked so concurrent services and offline CLI handlers
/// always contend on the exact same inode.
#[derive(Debug)]
pub struct ProjectLock {
    _file: File,
}

impl ProjectLock {
    /// Attempts a non-blocking exclusive lock on `lock_path`.
    /// Returns `Ok(None)` if another process currently holds the lock.
    pub fn try_acquire(lock_path: &Path) -> Result<Option<Self>> {
        if let Some(parent) = lock_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).with_context(|| {
                format!("failed to create lock directory `{}`", parent.display())
            })?;
            #[cfg(unix)]
            {
                let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
            }
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .with_context(|| format!("failed to open lock file `{}`", lock_path.display()))?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(lock_path, fs::Permissions::from_mode(0o600));
        }

        match file.try_lock() {
            Ok(()) => Ok(Some(Self { _file: file })),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(err)) => {
                Err(err).with_context(|| format!("failed to lock `{}`", lock_path.display()))
            }
        }
    }
}

fn resolve_git_path(query: &str) -> Result<PathBuf> {
    resolve_git_path_in(None, query)
}

fn resolve_git_path_in(dir: Option<&Path>, query: &str) -> Result<PathBuf> {
    let mut cmd = Command::new("git");
    if let Some(dir) = dir {
        cmd.current_dir(dir);
    }
    let output = cmd
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "rev-parse",
            "--path-format=absolute",
            query,
        ])
        .output()
        .context("failed to execute `git rev-parse`; pass --state-dir outside a Git repository")?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "failed to resolve Git path ({}); run inside a Git repository or pass --state-dir",
            stderr.trim()
        );
    }

    let raw = String::from_utf8(output.stdout).context("Git path is not valid UTF-8")?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("Git returned an empty path");
    }
    Ok(PathBuf::from(trimmed))
}

fn default_user_state_root() -> Result<PathBuf> {
    if let Ok(xdg) = std::env::var("XDG_STATE_HOME")
        && !xdg.trim().is_empty()
    {
        return Ok(PathBuf::from(xdg).join("symphony"));
    }
    let home = std::env::var("HOME")
        .context("HOME environment variable is not set; pass --state-dir explicitly")?;
    Ok(PathBuf::from(home).join(".local/state/symphony"))
}

fn short_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(16);
    for byte in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    hex
}

#[cfg(target_os = "macos")]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 103;
#[cfg(all(unix, not(target_os = "macos")))]
const MAX_UNIX_SOCKET_PATH_BYTES: usize = 107;

/// Validates that `socket_path` fits within the OS `sockaddr_un.sun_path` limit
/// (103 bytes on macOS, 107 bytes on other Unix platforms, excluding the trailing NUL).
pub fn validate_socket_path(socket_path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        let len = socket_path.as_os_str().as_encoded_bytes().len();
        if len > MAX_UNIX_SOCKET_PATH_BYTES {
            bail!(
                "control socket path `{}` ({len} bytes) exceeds the OS Unix socket path limit ({MAX_UNIX_SOCKET_PATH_BYTES} bytes); set a shorter `--state-dir` or `SYMPHONY_STATE_DIR`",
                socket_path.display()
            );
        }
    }
    Ok(())
}
