use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

/// Maximum size of the active structured log file before rotation (64 KiB).
pub const MAX_LOG_FILE_BYTES: u64 = 64 * 1024;
/// Maximum number of rotated archive files retained (`symphony.log.jsonl.1` .. `.3`).
pub const MAX_ROTATED_LOG_FILES: usize = 3;
/// Maximum redacted verifier feedback bytes passed back to the next agent turn.
pub const MAX_FEEDBACK_BYTES: usize = 4096;
/// Maximum redacted log message bytes stored per structured event.
pub const MAX_LOG_MESSAGE_BYTES: usize = 1024;

pub use symphony_core::{redact_and_bound, redact_secrets};

/// Structured JSONL log entry persisted under `<state_dir>/logs/symphony.log.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StructuredLogEntry {
    pub timestamp: DateTime<Utc>,
    pub project_id: String,
    pub task_id: Option<String>,
    pub generation: Option<u64>,
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub level: String,
    pub event_kind: String,
    pub message: String,
}

/// Thread-safe, bounded, rotating structured JSONL logger.
#[derive(Debug)]
pub struct RotatingLogWriter {
    project_id: String,
    logs_dir: PathBuf,
    active_path: PathBuf,
    max_file_bytes: u64,
    max_rotated_files: usize,
    guard: Mutex<()>,
}

impl RotatingLogWriter {
    pub fn new(project_id: String, logs_dir: PathBuf) -> Self {
        let active_path = logs_dir.join("symphony.log.jsonl");
        Self {
            project_id,
            logs_dir,
            active_path,
            max_file_bytes: MAX_LOG_FILE_BYTES,
            max_rotated_files: MAX_ROTATED_LOG_FILES,
            guard: Mutex::new(()),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn write_event(
        &self,
        task_id: Option<&str>,
        generation: Option<u64>,
        session_id: Option<&str>,
        turn_id: Option<&str>,
        level: &str,
        event_kind: &str,
        message: &str,
    ) {
        let entry = StructuredLogEntry {
            timestamp: Utc::now(),
            project_id: self.project_id.clone(),
            task_id: task_id.map(str::to_owned),
            generation,
            session_id: session_id.map(str::to_owned),
            turn_id: turn_id.map(str::to_owned),
            level: level.to_owned(),
            event_kind: event_kind.to_owned(),
            message: redact_and_bound(message, MAX_LOG_MESSAGE_BYTES),
        };
        let Ok(mut line) = serde_json::to_string(&entry) else {
            return;
        };
        line.push('\n');

        let Ok(_lock) = self.guard.lock() else {
            return;
        };
        let _ = self.append_and_rotate(line.as_bytes());
    }

    fn append_and_rotate(&self, line: &[u8]) -> std::io::Result<()> {
        fs::create_dir_all(&self.logs_dir)?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(&self.logs_dir, fs::Permissions::from_mode(0o700));
        }

        let current_size = fs::metadata(&self.active_path)
            .map(|m| m.len())
            .unwrap_or(0);
        if current_size > 0 && current_size.saturating_add(line.len() as u64) > self.max_file_bytes
        {
            self.rotate_files()?;
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.active_path)?;
        #[cfg(unix)]
        {
            let _ = fs::set_permissions(&self.active_path, fs::Permissions::from_mode(0o600));
        }
        file.write_all(line)?;
        Ok(())
    }

    fn rotate_files(&self) -> std::io::Result<()> {
        if self.max_rotated_files == 0 {
            let _ = fs::remove_file(&self.active_path);
            return Ok(());
        }
        let oldest = rotated_path(&self.active_path, self.max_rotated_files);
        if oldest.exists() {
            let _ = fs::remove_file(&oldest);
        }
        for idx in (1..self.max_rotated_files).rev() {
            let src = rotated_path(&self.active_path, idx);
            let dst = rotated_path(&self.active_path, idx + 1);
            if src.exists() {
                let _ = fs::rename(&src, &dst);
            }
        }
        if self.active_path.exists() {
            let first = rotated_path(&self.active_path, 1);
            let _ = fs::rename(&self.active_path, &first);
        }
        Ok(())
    }
}

fn rotated_path(active: &Path, index: usize) -> PathBuf {
    PathBuf::from(format!("{}.{index}", active.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_api_keys_bearer_github_and_env_secrets() {
        let raw = "OPENAI_API_KEY=sk-proj-abc123456789 Bearer tok_secret_999 ghp_1234567890abcdef password=\"mySecretPass\"";
        let clean = redact_secrets(raw);
        assert!(!clean.contains("sk-proj-abc123456789"), "{clean}");
        assert!(!clean.contains("tok_secret_999"), "{clean}");
        assert!(!clean.contains("ghp_1234567890abcdef"), "{clean}");
        assert!(!clean.contains("mySecretPass"), "{clean}");
        assert!(clean.contains("[REDACTED]"), "{clean}");
        assert_eq!(
            redact_secrets(&clean),
            clean,
            "redaction must be idempotent"
        );
    }
}
