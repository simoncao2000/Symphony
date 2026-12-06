use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Output};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::domain::TaskId;
use crate::workflow::BaseRef;

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

const WORKTREE_RECORD_SCHEMA_VERSION: u32 = 1;
const MAX_TASK_KEY_LEN: usize = 128;

#[derive(Debug, Error)]
pub enum WorktreeError {
    #[error("invalid task key `{key}` for worktree path: {reason}")]
    InvalidTaskKey { key: String, reason: String },

    #[error("failed to resolve base_ref `{base_ref}`: {detail}")]
    BaseRefResolutionFailed { base_ref: String, detail: String },

    #[error("failed to merge dependency commits into a plan base: {detail}")]
    DependencyMergeFailed { detail: String },

    #[error("invalid workspace root `{path}`: {reason}")]
    InvalidRoot { path: PathBuf, reason: String },

    #[error("refusing symlink substitution at `{path}`")]
    SymlinkDetected { path: PathBuf },

    #[error("refusing pre-existing unowned path at `{path}`")]
    UnownedPathExists { path: PathBuf },

    #[error("worktree identity mismatch for `{path}`: {reason}")]
    IdentityMismatch { path: PathBuf, reason: String },

    #[error("invalid linked worktree `.git` pointer at `{path}`: {reason}")]
    PointerInvalid { path: PathBuf, reason: String },

    #[error("git command `{args}` failed (status {status:?}): {stderr}")]
    GitCommandFailed {
        args: String,
        status: Option<i32>,
        stderr: String,
    },

    #[error("I/O error at `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

/// Validates that an immutable task key is safe as a single worktree directory name
/// under the owner-only workspace root (rejecting traversal, separators, NULs, hidden/flag names).
pub fn validate_task_key(key: &str) -> Result<(), WorktreeError> {
    if key.is_empty() {
        return Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: "task key must not be empty".to_owned(),
        });
    }
    if key.len() > MAX_TASK_KEY_LEN {
        return Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: format!("task key exceeds maximum length of {MAX_TASK_KEY_LEN} bytes"),
        });
    }
    if key == "." || key == ".." || key.contains("..") {
        return Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: "path traversal sequences (`..`) are forbidden".to_owned(),
        });
    }
    if key.starts_with('.') || key.starts_with('-') {
        return Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: "task key must not start with `.` or `-`".to_owned(),
        });
    }
    if key.contains('/') || key.contains('\\') || key.contains('\0') {
        return Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: "path separators and NUL bytes are forbidden".to_owned(),
        });
    }
    if !key
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: "task key may contain only ASCII letters, digits, `_`, `-`, and `.`".to_owned(),
        });
    }

    let mut comps = Path::new(key).components();
    match (comps.next(), comps.next()) {
        (Some(Component::Normal(c)), None) if c == key => Ok(()),
        _ => Err(WorktreeError::InvalidTaskKey {
            key: key.to_owned(),
            reason: "task key must be a single normal path component".to_owned(),
        }),
    }
}

/// Controller-owned durable record of a task Git worktree bound to one task.
///
/// Serialized into `JournalTaskRecord.worktree_identity` so restarts and subsequent
/// inspections always pin the validated `--git-dir` and `--work-tree` from controller state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeRecord {
    pub schema_version: u32,
    pub task_id: TaskId,
    pub base_commit: String,
    pub worktree_path: PathBuf,
    pub git_admin_dir: PathBuf,
    pub git_common_dir: PathBuf,
    pub workspace_root: PathBuf,
}

impl WorktreeRecord {
    /// Recheck the registered worktree against its passing verification evidence.
    pub fn verify_digest(&self, expected: &str) -> Result<(), WorktreeError> {
        let manager = WorktreeManager::new(&self.git_common_dir, &self.workspace_root)?;
        if manager.inspect_worktree(self)?.content_digest != expected {
            return Err(WorktreeError::IdentityMismatch {
                path: self.worktree_path.clone(),
                reason: "worktree contents changed since last passing verification; run `symphony task verify <ID>` first".to_owned(),
            });
        }
        Ok(())
    }

    pub fn to_identity_string(&self) -> Result<String, WorktreeError> {
        serde_json::to_string(self).map_err(|err| WorktreeError::IdentityMismatch {
            path: self.worktree_path.clone(),
            reason: format!("failed to serialize worktree identity: {err}"),
        })
    }

    pub fn from_identity_string(raw: &str) -> Result<Self, WorktreeError> {
        let rec: Self =
            serde_json::from_str(raw).map_err(|err| WorktreeError::IdentityMismatch {
                path: PathBuf::from("<worktree-identity>"),
                reason: format!("failed to parse worktree identity: {err}"),
            })?;
        if rec.schema_version != WORKTREE_RECORD_SCHEMA_VERSION {
            return Err(WorktreeError::IdentityMismatch {
                path: rec.worktree_path,
                reason: format!(
                    "unsupported worktree identity schema version {}",
                    rec.schema_version
                ),
            });
        }
        validate_task_key(rec.task_id.as_str())?;
        if !is_full_commit_sha(&rec.base_commit) {
            return Err(WorktreeError::IdentityMismatch {
                path: rec.worktree_path,
                reason: format!("invalid pinned base_commit `{}`", rec.base_commit),
            });
        }
        Ok(rec)
    }
}

/// One parsed entry from `git status --porcelain=v1 -z --untracked-files=all`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeFileStatus {
    pub path: String,
    pub orig_path: Option<String>,
    pub index_status: char,
    pub worktree_status: char,
    pub is_untracked: bool,
}

/// Result of preparing a task Git worktree, distinguishing fresh creation
/// (`created_now == true`, which gates `hooks.after_create`) from validated reuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedWorktree {
    pub record: WorktreeRecord,
    pub created_now: bool,
}

/// Complete controller-side trusted Git inspection of a validated worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeInspection {
    pub base_commit: String,
    pub head_commit: String,
    pub entries: Vec<WorktreeFileStatus>,
    pub untracked_files: Vec<String>,
    pub diff_stat: String,
    pub diff_patch: String,
    pub content_digest: String,
}

/// Returns the restricted minimal environment used for controller Git calls and
/// isolated worker/verifier execution.
pub fn trusted_minimal_env(
    home: Option<&Path>,
    codex_home: Option<&Path>,
) -> BTreeMap<String, String> {
    let mut env = BTreeMap::new();
    env.insert("PATH".to_owned(), "/usr/bin:/bin".to_owned());
    env.insert(
        "HOME".to_owned(),
        home.map_or_else(
            || "/dev/null".to_owned(),
            |p| p.to_string_lossy().into_owned(),
        ),
    );
    if let Some(ch) = codex_home {
        env.insert("CODEX_HOME".to_owned(), ch.to_string_lossy().into_owned());
    }
    env.insert("GIT_CONFIG_NOSYSTEM".to_owned(), "1".to_owned());
    env.insert("GIT_CONFIG_GLOBAL".to_owned(), "/dev/null".to_owned());
    env.insert("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned());
    env.insert("GIT_EXTERNAL_DIFF".to_owned(), String::new());
    env.insert("GIT_DIFF_OPTS".to_owned(), String::new());
    env.insert("LC_ALL".to_owned(), "C".to_owned());
    env
}

/// Owns task Git worktree creation, validation, reuse, and trusted controller-side
/// Git inspection for one canonical repository and owner-only workspace root.
#[derive(Debug, Clone)]
pub struct WorktreeManager {
    repo_dir: PathBuf,
    git_common_dir: PathBuf,
    workspace_root: PathBuf,
    git_bin: PathBuf,
}

impl WorktreeManager {
    /// Initializes a `WorktreeManager` for `repo_dir` and owner-only `workspace_root`.
    ///
    /// Resolves and canonicalizes the Git common directory using trusted Git config,
    /// ensures `workspace_root` exists with `0o700` permissions, and rejects symlinked roots.
    pub fn new(
        repo_dir: impl AsRef<Path>,
        workspace_root: impl AsRef<Path>,
    ) -> Result<Self, WorktreeError> {
        let git_bin = resolve_trusted_git_bin();
        let repo_path = repo_dir.as_ref();
        let canonical_repo = fs::canonicalize(repo_path).map_err(|source| WorktreeError::Io {
            path: repo_path.to_path_buf(),
            source,
        })?;

        let common_raw = run_git_capture(
            &git_bin,
            &[
                "--no-optional-locks",
                "-C",
                &canonical_repo.to_string_lossy(),
                "rev-parse",
                "--path-format=absolute",
                "--git-common-dir",
            ],
            None,
        )?;
        let common_trimmed = common_raw.trim();
        if common_trimmed.is_empty() {
            return Err(WorktreeError::InvalidRoot {
                path: canonical_repo,
                reason: "git rev-parse --git-common-dir returned empty output".to_owned(),
            });
        }
        let git_common_dir =
            fs::canonicalize(common_trimmed).map_err(|source| WorktreeError::Io {
                path: PathBuf::from(common_trimmed),
                source,
            })?;

        let workspace_root = ensure_owner_only_dir(workspace_root.as_ref())?;
        if workspace_root.starts_with(&git_common_dir) {
            return Err(WorktreeError::InvalidRoot {
                path: workspace_root,
                reason: "workspace root must not be inside the Git common directory".to_owned(),
            });
        }

        Ok(Self {
            repo_dir: canonical_repo,
            git_common_dir,
            workspace_root,
            git_bin,
        })
    }

    pub fn repo_dir(&self) -> &Path {
        &self.repo_dir
    }

    pub fn git_common_dir(&self) -> &Path {
        &self.git_common_dir
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    /// Resolves an explicit `BaseRef` (`QualifiedRef` or full 40-char `CommitSha`)
    /// to a canonical 40-character lowercase hex commit SHA.
    pub fn resolve_base_ref(&self, base_ref: &BaseRef) -> Result<String, WorktreeError> {
        let spec = format!("{}^{{commit}}", base_ref.as_str());
        let git_dir_arg = format!("--git-dir={}", self.git_common_dir.display());
        let stdout = run_git_capture(
            &self.git_bin,
            &[
                "--no-optional-locks",
                &git_dir_arg,
                "rev-parse",
                "--verify",
                "--end-of-options",
                &spec,
            ],
            None,
        )
        .map_err(|err| WorktreeError::BaseRefResolutionFailed {
            base_ref: base_ref.to_string(),
            detail: err.to_string(),
        })?;

        let sha = stdout.trim().to_owned();
        if !is_full_commit_sha(&sha) {
            return Err(WorktreeError::BaseRefResolutionFailed {
                base_ref: base_ref.to_string(),
                detail: format!("resolved value `{sha}` is not a 40-char lowercase commit SHA"),
            });
        }
        if let BaseRef::CommitSha(expected) = base_ref
            && sha != *expected
        {
            return Err(WorktreeError::BaseRefResolutionFailed {
                base_ref: base_ref.to_string(),
                detail: format!("expected commit `{expected}`, resolved `{sha}`"),
            });
        }
        Ok(sha)
    }

    /// Creates a new task Git worktree for `task_id` at the resolved `base_ref`, or
    /// strictly revalidates and reuses an existing `WorktreeRecord` without modifying,
    /// resetting, or deleting any tracked or untracked files.
    pub fn prepare_worktree(
        &self,
        task_id: &TaskId,
        base_ref: &BaseRef,
        existing_record: Option<&WorktreeRecord>,
    ) -> Result<WorktreeRecord, WorktreeError> {
        Ok(self
            .prepare_worktree_with_status(task_id, base_ref, existing_record, false)?
            .record)
    }

    /// Creates a worktree at the pinned base or revalidates an existing one, also reporting
    /// whether the worktree was newly created (`created_now = true`) for `hooks.after_create`.
    pub fn prepare_worktree_with_status(
        &self,
        task_id: &TaskId,
        base_ref: &BaseRef,
        existing_record: Option<&WorktreeRecord>,
        require_new_branch: bool,
    ) -> Result<PreparedWorktree, WorktreeError> {
        validate_task_key(task_id.as_str())?;
        verify_owner_only_dir(&self.workspace_root)?;

        let target_path = self.workspace_root.join(task_id.as_str());

        if let Some(existing) = existing_record {
            if existing.task_id != *task_id {
                return Err(WorktreeError::IdentityMismatch {
                    path: target_path,
                    reason: format!(
                        "record task_id `{}` does not match requested `{}`",
                        existing.task_id, task_id
                    ),
                });
            }
            if existing.workspace_root != self.workspace_root {
                return Err(WorktreeError::IdentityMismatch {
                    path: target_path,
                    reason: format!(
                        "record workspace_root `{}` does not match `{}`",
                        existing.workspace_root.display(),
                        self.workspace_root.display()
                    ),
                });
            }
            if existing.git_common_dir != self.git_common_dir {
                return Err(WorktreeError::IdentityMismatch {
                    path: target_path,
                    reason: format!(
                        "record git_common_dir `{}` does not match `{}`",
                        existing.git_common_dir.display(),
                        self.git_common_dir.display()
                    ),
                });
            }
            if existing.worktree_path != target_path {
                return Err(WorktreeError::IdentityMismatch {
                    path: target_path,
                    reason: format!(
                        "record worktree_path `{}` does not match expected `{}`",
                        existing.worktree_path.display(),
                        self.workspace_root.join(task_id.as_str()).display()
                    ),
                });
            }
            self.revalidate_worktree(existing)?;
            return Ok(PreparedWorktree {
                record: existing.clone(),
                created_now: false,
            });
        }

        // First creation: refuse ANY pre-existing file, symlink, or unowned directory!
        match fs::symlink_metadata(&target_path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(WorktreeError::SymlinkDetected { path: target_path });
                }
                return Err(WorktreeError::UnownedPathExists { path: target_path });
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(source) => {
                return Err(WorktreeError::Io {
                    path: target_path,
                    source,
                });
            }
        }

        let base_commit = self.resolve_base_ref(base_ref)?;
        let git_dir_arg = format!("--git-dir={}", self.git_common_dir.display());
        let target_str = target_path.to_string_lossy().into_owned();

        let branch = format!("symphony/{task_id}");
        run_git_capture(
            &self.git_bin,
            &["check-ref-format", "--branch", &branch],
            None,
        )?;
        let branch_ref = format!("refs/heads/{branch}");
        let exists = match run_git_capture(
            &self.git_bin,
            &[&git_dir_arg, "show-ref", "--verify", "--quiet", &branch_ref],
            None,
        ) {
            Ok(_) => true,
            Err(WorktreeError::GitCommandFailed {
                status: Some(1), ..
            }) => false,
            Err(error) => return Err(error),
        };
        let mut args = vec![git_dir_arg.as_str(), "worktree", "add"];
        if exists && require_new_branch {
            return Err(WorktreeError::IdentityMismatch {
                path: target_path,
                reason: format!("unregistered plan branch {branch} already exists"),
            });
        }
        if exists {
            // Git rejects a branch already checked out by another worktree.
            args.extend([target_str.as_str(), branch.as_str()]);
        } else {
            args.extend(["-b", &branch, &target_str, &base_commit]);
        }
        run_git_capture(&self.git_bin, &args, None)?;

        let canonical_target =
            fs::canonicalize(&target_path).map_err(|source| WorktreeError::Io {
                path: target_path.clone(),
                source,
            })?;
        if canonical_target != target_path {
            return Err(WorktreeError::SymlinkDetected { path: target_path });
        }

        let git_admin_dir =
            parse_and_validate_git_pointer(&canonical_target, &self.git_common_dir, None)?;

        let record = WorktreeRecord {
            schema_version: WORKTREE_RECORD_SCHEMA_VERSION,
            task_id: task_id.clone(),
            base_commit,
            worktree_path: canonical_target,
            git_admin_dir,
            git_common_dir: self.git_common_dir.clone(),
            workspace_root: self.workspace_root.clone(),
        };

        self.revalidate_worktree(&record)?;
        Ok(PreparedWorktree {
            record,
            created_now: true,
        })
    }

    /// Revalidates every filesystem and Git ownership invariant of a recorded worktree:
    /// - valid task key and canonical parent under `workspace_root`
    /// - no symlink substitution at `workspace_root`, `worktree_path`, `.git` pointer, or admin dir
    /// - `.git` pointer is a regular file pointing to the exact recorded `git_admin_dir`
    /// - `git_admin_dir` resides under `<git_common_dir>/worktrees` and links back to `worktree_path/.git`
    /// - `git_admin_dir/commondir` and `git rev-parse --git-common-dir` resolve to `self.git_common_dir`
    pub fn revalidate_worktree(&self, record: &WorktreeRecord) -> Result<(), WorktreeError> {
        validate_task_key(record.task_id.as_str())?;
        verify_owner_only_dir(&self.workspace_root)?;

        if record.workspace_root != self.workspace_root {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: "workspace_root mismatch".to_owned(),
            });
        }
        if record.git_common_dir != self.git_common_dir {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: "git_common_dir mismatch".to_owned(),
            });
        }
        let expected_path = self.workspace_root.join(record.task_id.as_str());
        if record.worktree_path != expected_path {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: format!(
                    "worktree_path does not match expected `{}`",
                    expected_path.display()
                ),
            });
        }

        // Reject symlink substitution on the worktree directory itself.
        let wt_meta =
            fs::symlink_metadata(&record.worktree_path).map_err(|source| WorktreeError::Io {
                path: record.worktree_path.clone(),
                source,
            })?;
        if wt_meta.file_type().is_symlink() {
            return Err(WorktreeError::SymlinkDetected {
                path: record.worktree_path.clone(),
            });
        }
        if !wt_meta.is_dir() {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: "worktree path is not a directory".to_owned(),
            });
        }

        let canonical_wt =
            fs::canonicalize(&record.worktree_path).map_err(|source| WorktreeError::Io {
                path: record.worktree_path.clone(),
                source,
            })?;
        if canonical_wt != record.worktree_path {
            return Err(WorktreeError::SymlinkDetected {
                path: record.worktree_path.clone(),
            });
        }

        // Revalidate `.git` pointer file inside the worktree.
        let parsed_admin = parse_and_validate_git_pointer(
            &record.worktree_path,
            &self.git_common_dir,
            Some(&record.git_admin_dir),
        )?;
        if parsed_admin != record.git_admin_dir {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: format!(
                    "`.git` pointer targets `{}` instead of pinned `{}`",
                    parsed_admin.display(),
                    record.git_admin_dir.display()
                ),
            });
        }

        // Validate admin dir back-pointers (`gitdir` and `commondir`).
        let admin_gitdir_file = record.git_admin_dir.join("gitdir");
        let admin_gitdir_meta =
            fs::symlink_metadata(&admin_gitdir_file).map_err(|source| WorktreeError::Io {
                path: admin_gitdir_file.clone(),
                source,
            })?;
        if admin_gitdir_meta.file_type().is_symlink() || !admin_gitdir_meta.is_file() {
            return Err(WorktreeError::PointerInvalid {
                path: admin_gitdir_file,
                reason: "admin `gitdir` back-pointer must be a regular file".to_owned(),
            });
        }
        let back_target_raw =
            fs::read_to_string(&admin_gitdir_file).map_err(|source| WorktreeError::Io {
                path: admin_gitdir_file.clone(),
                source,
            })?;
        let back_target = PathBuf::from(back_target_raw.trim());
        let expected_dot_git = record.worktree_path.join(".git");
        let canonical_back =
            fs::canonicalize(&back_target).map_err(|source| WorktreeError::Io {
                path: back_target.clone(),
                source,
            })?;
        if canonical_back != expected_dot_git {
            return Err(WorktreeError::IdentityMismatch {
                path: admin_gitdir_file,
                reason: format!(
                    "admin back-pointer `{}` does not match `{}`",
                    canonical_back.display(),
                    expected_dot_git.display()
                ),
            });
        }

        let admin_commondir_file = record.git_admin_dir.join("commondir");
        let admin_commondir_raw =
            fs::read_to_string(&admin_commondir_file).map_err(|source| WorktreeError::Io {
                path: admin_commondir_file.clone(),
                source,
            })?;
        let common_resolved = record.git_admin_dir.join(admin_commondir_raw.trim());
        let canonical_common =
            fs::canonicalize(&common_resolved).map_err(|source| WorktreeError::Io {
                path: common_resolved,
                source,
            })?;
        if canonical_common != self.git_common_dir {
            return Err(WorktreeError::IdentityMismatch {
                path: admin_commondir_file,
                reason: format!(
                    "admin commondir `{}` does not match `{}`",
                    canonical_common.display(),
                    self.git_common_dir.display()
                ),
            });
        }

        // Cross-check using pinned `--git-dir` and `--work-tree`.
        let git_dir_arg = format!("--git-dir={}", record.git_admin_dir.display());
        let work_tree_arg = format!("--work-tree={}", record.worktree_path.display());
        let observed_common = run_git_capture(
            &self.git_bin,
            &[
                "--no-optional-locks",
                &git_dir_arg,
                &work_tree_arg,
                "rev-parse",
                "--path-format=absolute",
                "--git-common-dir",
            ],
            None,
        )?;
        let canonical_observed =
            fs::canonicalize(observed_common.trim()).map_err(|source| WorktreeError::Io {
                path: PathBuf::from(observed_common.trim()),
                source,
            })?;
        if canonical_observed != self.git_common_dir {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: format!(
                    "git common dir `{}` does not match pinned `{}`",
                    canonical_observed.display(),
                    self.git_common_dir.display()
                ),
            });
        }

        Ok(())
    }

    /// Store passing plan contents on the owned branch before recording
    /// its verification digest. A single-parent commit also covers untracked files.
    pub fn inspect_for_review(
        &self,
        record: &WorktreeRecord,
        checkpoint: bool,
    ) -> Result<WorktreeInspection, WorktreeError> {
        let inspection = self.inspect_worktree(record)?;
        if !checkpoint {
            return Ok(inspection);
        }
        let dir = format!("--git-dir={}", record.git_admin_dir.display());
        let tree = format!("--work-tree={}", record.worktree_path.display());
        let branch = format!("refs/heads/symphony/{}", record.task_id);
        let git = |args: &[&str]| {
            let mut command = vec![dir.as_str(), tree.as_str()];
            command.extend_from_slice(args);
            run_git_capture(&self.git_bin, &command, Some(&record.worktree_path))
        };
        if git(&["symbolic-ref", "HEAD"])?.trim() != branch {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: format!("expected task branch {branch}"),
            });
        }
        git(&[
            "merge-base",
            "--is-ancestor",
            &record.base_commit,
            &inspection.head_commit,
        ])?;
        if inspection.entries.is_empty() {
            return Ok(inspection);
        }
        git(&["add", "-A", "--", "."])?;
        let tree_id = git(&["write-tree"])?;
        let commit = git(&[
            "-c",
            "user.name=Symphony",
            "-c",
            "user.email=symphony@localhost",
            "commit-tree",
            tree_id.trim(),
            "-p",
            &inspection.head_commit,
            "-m",
            &format!("Checkpoint {}", record.task_id),
        ])?;
        git(&[
            "update-ref",
            "--no-deref",
            &branch,
            commit.trim(),
            &inspection.head_commit,
        ])?;
        let result = self.inspect_worktree(record)?;
        if result.head_commit != commit.trim() || !result.entries.is_empty() {
            return Err(WorktreeError::IdentityMismatch {
                path: record.worktree_path.clone(),
                reason: "checkpoint does not contain all verified changes".to_owned(),
            });
        }
        Ok(result)
    }

    /// Executes trusted controller-side Git status, untracked inventory, diff stat,
    /// diff patch, and deterministic content digest collection using pinned
    /// `--git-dir` and `--work-tree` after revalidating the worktree.
    pub fn inspect_worktree(
        &self,
        record: &WorktreeRecord,
    ) -> Result<WorktreeInspection, WorktreeError> {
        self.revalidate_worktree(record)?;

        let git_dir_arg = format!("--git-dir={}", record.git_admin_dir.display());
        let work_tree_arg = format!("--work-tree={}", record.worktree_path.display());

        let head_commit = run_git_capture(
            &self.git_bin,
            &[
                "--no-optional-locks",
                &git_dir_arg,
                &work_tree_arg,
                "rev-parse",
                "--verify",
                "HEAD",
            ],
            None,
        )?
        .trim()
        .to_owned();

        let status_bytes = run_git_capture_bytes(
            &self.git_bin,
            &[
                "--no-optional-locks",
                &git_dir_arg,
                &work_tree_arg,
                "status",
                "--porcelain=v1",
                "-z",
                "--untracked-files=all",
            ],
            None,
        )?;
        let entries = parse_porcelain_v1_z(&status_bytes);
        let untracked_files: Vec<String> = entries
            .iter()
            .filter(|e| e.is_untracked)
            .map(|e| e.path.clone())
            .collect();

        let diff_stat = run_git_capture(
            &self.git_bin,
            &[
                "--no-optional-locks",
                &git_dir_arg,
                &work_tree_arg,
                "diff",
                "--no-ext-diff",
                "--stat",
                &record.base_commit,
            ],
            None,
        )?;

        let diff_patch = run_git_capture(
            &self.git_bin,
            &[
                "--no-optional-locks",
                &git_dir_arg,
                &work_tree_arg,
                "diff",
                "--no-ext-diff",
                &record.base_commit,
            ],
            None,
        )?;

        let content_digest = compute_worktree_content_digest(
            &record.worktree_path,
            &record.base_commit,
            &head_commit,
            &entries,
            &diff_patch,
        )?;

        Ok(WorktreeInspection {
            base_commit: record.base_commit.clone(),
            head_commit,
            entries,
            untracked_files,
            diff_stat,
            diff_patch,
            content_digest,
        })
    }

    /// Builds a fresh commit whose tree is the merge of every supplied commit, using
    /// `git merge-tree --write-tree` (no working tree or index changes) followed by
    /// `git commit-tree`. A single commit is returned unchanged. Conflicting dependency
    /// work fails closed instead of choosing one side.
    pub fn merge_commits(
        &self,
        commits: &[String],
        message: &str,
    ) -> Result<String, WorktreeError> {
        // Only full object ids reach git: no revision syntax, ranges, or option-like values.
        if let Some(bad) = commits.iter().find(|c| !is_full_object_id(c)) {
            return Err(WorktreeError::DependencyMergeFailed {
                detail: format!("dependency commit `{bad}` is not a full lowercase object id"),
            });
        }
        let mut iter = commits.iter();
        let Some(first) = iter.next() else {
            return Err(WorktreeError::DependencyMergeFailed {
                detail: "no dependency commits supplied".to_owned(),
            });
        };
        let mut seen = HashSet::from([first.clone()]);
        let mut current = first.clone();
        let git_dir_arg = format!("--git-dir={}", self.git_common_dir.display());
        for next in iter {
            if !seen.insert(next.clone()) {
                continue;
            }
            let merged_tree = run_git_capture(
                &self.git_bin,
                &[&git_dir_arg, "merge-tree", "--write-tree", &current, next],
                None,
            )
            .map_err(|err| WorktreeError::DependencyMergeFailed {
                detail: format!("merge-tree failed: {err}"),
            })?;
            let tree = merged_tree.lines().next().unwrap_or("").trim().to_owned();
            if tree.is_empty() {
                return Err(WorktreeError::DependencyMergeFailed {
                    detail: "merge-tree returned no tree".to_owned(),
                });
            }
            current = run_git_capture(
                &self.git_bin,
                &[
                    &git_dir_arg,
                    "-c",
                    "user.name=Symphony",
                    "-c",
                    "user.email=symphony@localhost",
                    "commit-tree",
                    &tree,
                    "-p",
                    &current,
                    "-p",
                    next,
                    "-m",
                    message,
                ],
                None,
            )
            .map_err(|err| WorktreeError::DependencyMergeFailed {
                detail: format!("commit-tree failed: {err}"),
            })?
            .trim()
            .to_owned();
        }
        Ok(current)
    }

    /// Revalidates every ownership invariant and removes a positively owned
    /// worktree via `git worktree remove --force`. Refuses to touch symlinks, unowned
    /// paths, or mismatched Git admin pointers.
    pub fn remove_worktree(&self, record: &WorktreeRecord) -> Result<(), WorktreeError> {
        self.revalidate_worktree(record)?;

        let git_dir_arg = format!("--git-dir={}", self.git_common_dir.display());
        let target_str = record.worktree_path.to_string_lossy().into_owned();
        run_git_capture(
            &self.git_bin,
            &[&git_dir_arg, "worktree", "remove", "--force", &target_str],
            None,
        )?;

        if record.worktree_path.exists() {
            return Err(WorktreeError::Io {
                path: record.worktree_path.clone(),
                source: std::io::Error::other(
                    "worktree directory still exists after `git worktree remove --force`",
                ),
            });
        }
        Ok(())
    }

    /// Removes an ephemeral worktree (such as a disposable planner worktree) and deletes its
    /// `refs/heads/symphony/<task_id>` branch ref so temporary runs leave no dangling branches.
    pub fn remove_worktree_and_branch(&self, record: &WorktreeRecord) -> Result<(), WorktreeError> {
        self.remove_worktree(record)?;
        validate_task_key(record.task_id.as_str())?;
        let git_dir_arg = format!("--git-dir={}", self.git_common_dir.display());
        let branch_ref = format!("refs/heads/symphony/{}", record.task_id.as_str());
        run_git_capture(
            &self.git_bin,
            &[&git_dir_arg, "update-ref", "-d", &branch_ref],
            None,
        )?;
        Ok(())
    }
}

fn resolve_trusted_git_bin() -> PathBuf {
    let macos_git = Path::new("/usr/bin/git");
    if macos_git.is_file() {
        macos_git.to_path_buf()
    } else {
        PathBuf::from("git")
    }
}

fn ensure_owner_only_dir(path: &Path) -> Result<PathBuf, WorktreeError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(WorktreeError::SymlinkDetected {
                    path: path.to_path_buf(),
                });
            }
            if !meta.is_dir() {
                return Err(WorktreeError::InvalidRoot {
                    path: path.to_path_buf(),
                    reason: "path exists and is not a directory".to_owned(),
                });
            }
        }
        Err(err) if err.kind() == ErrorKind::NotFound => {
            fs::create_dir_all(path).map_err(|source| WorktreeError::Io {
                path: path.to_path_buf(),
                source,
            })?;
        }
        Err(source) => {
            return Err(WorktreeError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    }

    #[cfg(unix)]
    {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|source| {
            WorktreeError::Io {
                path: path.to_path_buf(),
                source,
            }
        })?;
    }

    let canonical = fs::canonicalize(path).map_err(|source| WorktreeError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    Ok(canonical)
}

fn verify_owner_only_dir(path: &Path) -> Result<(), WorktreeError> {
    let meta = fs::symlink_metadata(path).map_err(|source| WorktreeError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(WorktreeError::SymlinkDetected {
            path: path.to_path_buf(),
        });
    }
    if !meta.is_dir() {
        return Err(WorktreeError::InvalidRoot {
            path: path.to_path_buf(),
            reason: "workspace root is not a directory".to_owned(),
        });
    }
    #[cfg(unix)]
    {
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o700 {
            return Err(WorktreeError::InvalidRoot {
                path: path.to_path_buf(),
                reason: format!("workspace root mode {mode:#o} is not owner-only 0o700"),
            });
        }
    }
    Ok(())
}

fn parse_and_validate_git_pointer(
    worktree_path: &Path,
    git_common_dir: &Path,
    expected_admin_dir: Option<&Path>,
) -> Result<PathBuf, WorktreeError> {
    let dot_git = worktree_path.join(".git");
    let meta = fs::symlink_metadata(&dot_git).map_err(|source| WorktreeError::Io {
        path: dot_git.clone(),
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(WorktreeError::SymlinkDetected { path: dot_git });
    }
    if !meta.is_file() {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: "linked worktree `.git` must be a regular pointer file".to_owned(),
        });
    }

    let content = fs::read_to_string(&dot_git).map_err(|source| WorktreeError::Io {
        path: dot_git.clone(),
        source,
    })?;
    if content.contains('\0') {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: "`.git` pointer contains NUL byte".to_owned(),
        });
    }
    let lines: Vec<&str> = content.lines().collect();
    if lines.len() != 1 {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: format!(
                "expected single-line `gitdir:` pointer, got {} lines",
                lines.len()
            ),
        });
    }
    let Some(raw_target) = lines[0].strip_prefix("gitdir: ") else {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: "missing `gitdir: ` prefix".to_owned(),
        });
    };
    let raw_target = raw_target.trim();
    if raw_target.is_empty() {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: "empty `gitdir:` target".to_owned(),
        });
    }

    let admin_candidate = if Path::new(raw_target).is_absolute() {
        PathBuf::from(raw_target)
    } else {
        worktree_path.join(raw_target)
    };
    let admin_meta =
        fs::symlink_metadata(&admin_candidate).map_err(|source| WorktreeError::Io {
            path: admin_candidate.clone(),
            source,
        })?;
    if admin_meta.file_type().is_symlink() {
        return Err(WorktreeError::SymlinkDetected {
            path: admin_candidate,
        });
    }
    if !admin_meta.is_dir() {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: "`.git` pointer target is not a directory".to_owned(),
        });
    }

    let canonical_admin =
        fs::canonicalize(&admin_candidate).map_err(|source| WorktreeError::Io {
            path: admin_candidate,
            source,
        })?;
    let expected_worktrees_dir = git_common_dir.join("worktrees");
    if !canonical_admin.starts_with(&expected_worktrees_dir) {
        return Err(WorktreeError::PointerInvalid {
            path: dot_git,
            reason: format!(
                "admin dir `{}` is outside Git common worktrees directory `{}`",
                canonical_admin.display(),
                expected_worktrees_dir.display()
            ),
        });
    }
    if let Some(expected) = expected_admin_dir
        && canonical_admin != expected
    {
        return Err(WorktreeError::IdentityMismatch {
            path: dot_git,
            reason: format!(
                "admin dir `{}` does not match pinned `{}`",
                canonical_admin.display(),
                expected.display()
            ),
        });
    }

    Ok(canonical_admin)
}

fn run_git_capture(
    git_bin: &Path,
    args: &[&str],
    cwd: Option<&Path>,
) -> Result<String, WorktreeError> {
    let bytes = run_git_capture_bytes(git_bin, args, cwd)?;
    String::from_utf8(bytes).map_err(|err| WorktreeError::GitCommandFailed {
        args: args.join(" "),
        status: Some(0),
        stderr: format!("git stdout was not valid UTF-8: {err}"),
    })
}

fn run_git_capture_bytes(
    git_bin: &Path,
    args: &[&str],
    cwd: Option<&Path>,
) -> Result<Vec<u8>, WorktreeError> {
    let mut cmd = Command::new(git_bin);
    cmd.args([
        "-c",
        "core.hooksPath=/dev/null",
        "-c",
        "core.fsmonitor=false",
        "-c",
        "diff.external=",
        "-c",
        "core.pager=cat",
        "-c",
        "credential.helper=",
        "-c",
        "protocol.ext.allow=never",
        "-c",
        "core.quotepath=false",
    ]);
    cmd.args(args);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    cmd.env_clear();
    for (k, v) in trusted_minimal_env(None, None) {
        cmd.env(k, v);
    }

    let output: Output = cmd.output().map_err(|source| WorktreeError::Io {
        path: git_bin.to_path_buf(),
        source,
    })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
        let detail = if stderr.is_empty() {
            String::from_utf8_lossy(&output.stdout).trim().to_owned()
        } else {
            stderr
        };
        return Err(WorktreeError::GitCommandFailed {
            args: args.join(" "),
            status: output.status.code(),
            stderr: detail,
        });
    }

    Ok(output.stdout)
}

fn parse_porcelain_v1_z(bytes: &[u8]) -> Vec<WorktreeFileStatus> {
    let mut entries = Vec::new();
    let mut parts = bytes.split(|&b| b == 0).peekable();
    while let Some(part) = parts.next() {
        if part.len() < 4 {
            continue;
        }
        let x = part[0] as char;
        let y = part[1] as char;
        if part[2] != b' ' {
            continue;
        }
        let path = String::from_utf8_lossy(&part[3..]).into_owned();
        let is_rename_or_copy = matches!(x, 'R' | 'C') || matches!(y, 'R' | 'C');
        let orig_path = if is_rename_or_copy {
            parts
                .next()
                .map(|p| String::from_utf8_lossy(p).into_owned())
        } else {
            None
        };
        entries.push(WorktreeFileStatus {
            path,
            orig_path,
            index_status: x,
            worktree_status: y,
            is_untracked: x == '?' && y == '?',
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    entries
}

fn compute_worktree_content_digest(
    worktree_path: &Path,
    base_commit: &str,
    head_commit: &str,
    entries: &[WorktreeFileStatus],
    diff_patch: &str,
) -> Result<String, WorktreeError> {
    let mut hasher = Sha256::new();
    hasher.update(b"symphony-worktree-digest-v1\n");
    hasher.update(b"base:");
    hasher.update(base_commit.as_bytes());
    hasher.update(b"\nhead:");
    hasher.update(head_commit.as_bytes());
    hasher.update(b"\ndiff_len:");
    hasher.update(diff_patch.len().to_string().as_bytes());
    hasher.update(b"\n");
    hasher.update(diff_patch.as_bytes());
    hasher.update(b"\nentries:\n");

    for entry in entries {
        hasher.update([entry.index_status as u8, entry.worktree_status as u8, b' ']);
        hasher.update(entry.path.as_bytes());
        hasher.update(b"\0");
        let full_path = worktree_path.join(&entry.path);
        match fs::symlink_metadata(&full_path) {
            Ok(meta) if meta.file_type().is_symlink() => {
                hasher.update(b"symlink:");
                let target = fs::read_link(&full_path).map_err(|source| WorktreeError::Io {
                    path: full_path,
                    source,
                })?;
                hasher.update(target.to_string_lossy().as_bytes());
                hasher.update(b"\0");
            }
            Ok(meta) if meta.is_file() => {
                hasher.update(b"file:");
                let content = fs::read(&full_path).map_err(|source| WorktreeError::Io {
                    path: full_path,
                    source,
                })?;
                hasher.update(content.len().to_string().as_bytes());
                hasher.update(b":");
                hasher.update(&content);
                hasher.update(b"\0");
            }
            Ok(_) => {
                hasher.update(b"other\0");
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {
                hasher.update(b"deleted\0");
            }
            Err(source) => {
                return Err(WorktreeError::Io {
                    path: full_path,
                    source,
                });
            }
        }
    }

    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{byte:02x}");
    }
    Ok(hex)
}

fn is_full_commit_sha(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// A full SHA-1 (40) or SHA-256 (64) object id in lowercase hex.
fn is_full_object_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64)
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
