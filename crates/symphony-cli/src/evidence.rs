use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use symphony_core::{WorktreeFileStatus, WorktreeInspection};

use crate::logging::{redact_and_bound, redact_secrets};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

pub const REVIEW_RECORD_SCHEMA_VERSION: u32 = 1;
pub const MAX_DIFF_STAT_BYTES: usize = 8 * 1024;
pub const MAX_DIFF_PATCH_BYTES: usize = 32 * 1024;
pub const MAX_COMMAND_OUTPUT_BYTES: usize = 8 * 1024;
pub const MAX_SUMMARY_BYTES: usize = 2048;

/// Outcome of a single configured verification command executed in the task worktree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerificationCommandResult {
    pub argv: Vec<String>,
    pub exit_status: Option<i32>,
    pub timed_out: bool,
    pub passed: bool,
    pub duration_ms: u64,
    pub output: String,
}

/// Durable review evidence record persisted outside the worktree under `<state_dir>/evidence/`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewRecord {
    pub schema_version: u32,
    pub task_id: String,
    pub identifier: String,
    pub generation: u64,
    pub verified_at: DateTime<Utc>,
    pub passed: bool,
    pub trigger: String,
    pub pinned_base_commit: String,
    pub head_commit: String,
    pub worktree_path: PathBuf,
    pub worktree_content_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_commands_digest: Option<String>,
    #[serde(default)]
    pub reused_evidence: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reused_from_generation: Option<u64>,
    pub change_inventory: Vec<WorktreeFileStatus>,
    pub untracked_files: Vec<String>,
    pub diff_stat: String,
    pub diff_patch: String,
    pub verification_results: Vec<VerificationCommandResult>,
    pub agent_summary: Option<String>,
}

/// Removes terminal control characters (ESC, CR, ...) from agent-authored text while keeping
/// line structure (`\n`, `\t`), so prompts and terminal display cannot be spoofed.
pub fn strip_controls(text: &str) -> String {
    text.chars()
        .filter(|c| !c.is_control() || matches!(c, '\n' | '\t'))
        .collect()
}

impl ReviewRecord {
    /// The agent's handoff summary for dependents, redacted and stripped of control characters.
    /// Older evidence on disk may predate sanitization, so every reader goes through this.
    pub fn handoff(&self) -> Option<String> {
        self.agent_summary
            .as_deref()
            .map(|summary| redact_secrets(&strip_controls(summary)))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_inspection(
        task_id: String,
        identifier: String,
        generation: u64,
        passed: bool,
        trigger: &str,
        worktree_path: PathBuf,
        inspection: &WorktreeInspection,
        verification_results: Vec<VerificationCommandResult>,
        agent_summary: Option<&str>,
    ) -> Self {
        Self {
            schema_version: REVIEW_RECORD_SCHEMA_VERSION,
            task_id,
            identifier,
            generation,
            verified_at: Utc::now(),
            passed,
            trigger: trigger.to_owned(),
            pinned_base_commit: inspection.base_commit.clone(),
            head_commit: inspection.head_commit.clone(),
            worktree_path,
            worktree_content_digest: inspection.content_digest.clone(),
            verification_commands_digest: None,
            reused_evidence: false,
            reused_from_generation: None,
            change_inventory: inspection.entries.clone(),
            untracked_files: inspection.untracked_files.clone(),
            diff_stat: redact_and_bound(&inspection.diff_stat, MAX_DIFF_STAT_BYTES),
            diff_patch: redact_and_bound(&inspection.diff_patch, MAX_DIFF_PATCH_BYTES),
            verification_results: verification_results
                .into_iter()
                .map(|mut r| {
                    r.argv = r
                        .argv
                        .into_iter()
                        .map(|a| redact_and_bound(&a, 1024))
                        .collect();
                    r.output = redact_and_bound(&r.output, MAX_COMMAND_OUTPUT_BYTES);
                    r
                })
                .collect(),
            agent_summary: agent_summary.map(|s| redact_and_bound(s, MAX_SUMMARY_BYTES)),
        }
    }

    /// Durably writes this review record atomically (temp -> fsync -> rename) under `evidence_dir`.
    pub fn write_durable(&self, evidence_dir: &Path) -> Result<PathBuf> {
        fs::create_dir_all(evidence_dir).with_context(|| {
            format!(
                "failed to create evidence directory `{}`",
                evidence_dir.display()
            )
        })?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(evidence_dir, fs::Permissions::from_mode(0o700));
        }

        let file_name = format!("{}-g{}-review.json", self.task_id, self.generation);
        let final_path = evidence_dir.join(&file_name);
        let tmp_path = evidence_dir.join(format!(".tmp-{file_name}-{}", std::process::id()));

        let bytes = serde_json::to_vec_pretty(self).context("failed to serialize review record")?;
        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&tmp_path)
                .with_context(|| {
                    format!("failed to open temp evidence `{}`", tmp_path.display())
                })?;
            #[cfg(unix)]
            {
                let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
            }
            file.write_all(&bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp_path, &final_path).with_context(|| {
            format!(
                "failed to atomically persist review record `{}`",
                final_path.display()
            )
        })?;
        Ok(final_path)
    }

    pub fn with_verification_metadata(
        mut self,
        commands_digest: String,
        reused_from_generation: Option<u64>,
    ) -> Self {
        self.verification_commands_digest = Some(commands_digest);
        self.reused_evidence = reused_from_generation.is_some();
        self.reused_from_generation = reused_from_generation;
        self
    }

    /// Generation that originally executed the verification commands for this record.
    pub fn origin_generation(&self) -> u64 {
        self.reused_from_generation.unwrap_or(self.generation)
    }

    pub fn load(path: &Path) -> Result<Self> {
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read review record `{}`", path.display()))?;
        serde_json::from_str(&raw)
            .with_context(|| format!("failed to parse review record `{}`", path.display()))
    }
}

/// Finds a passing verification evidence record in `evidence_dir` that can be safely reused.
///
/// Invariants enforced:
/// - Same `task_id` (both filename and deserialized record; never reuses across tasks).
/// - Passing result only (`passed == true` and all recorded command results passed).
/// - Exact `worktree_content_digest` match.
/// - Exact `verification_commands_digest` match (fails closed if missing).
pub fn find_reusable_passing_evidence(
    evidence_dir: &Path,
    task_id: &str,
    worktree_content_digest: &str,
    verification_commands_digest: &str,
) -> Option<ReviewRecord> {
    let entries = fs::read_dir(evidence_dir).ok()?;
    let prefix = format!("{task_id}-g");
    let suffix = "-review.json";
    let mut best: Option<ReviewRecord> = None;

    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(rest) = name.strip_prefix(&prefix) else {
            continue;
        };
        let Some(gen_part) = rest.strip_suffix(suffix) else {
            continue;
        };
        if gen_part.is_empty() || !gen_part.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let Ok(record) = ReviewRecord::load(&entry.path()) else {
            continue;
        };
        if record.task_id != task_id {
            continue;
        }
        if !record.passed
            || record.verification_results.is_empty()
            || !record.verification_results.iter().all(|r| r.passed)
        {
            continue;
        }
        if record.worktree_content_digest != worktree_content_digest {
            continue;
        }
        if record.verification_commands_digest.as_deref() != Some(verification_commands_digest) {
            continue;
        }
        let is_newer = best.as_ref().is_none_or(|prev| {
            (record.generation, record.verified_at) > (prev.generation, prev.verified_at)
        });
        if is_newer {
            best = Some(record);
        }
    }

    best
}
