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

/// Redacts synthetic and real credential patterns from arbitrary text so secrets
/// never appear in structured logs, verifier evidence, controller feedback, or CLI output.
pub fn redact_secrets(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let bytes = input.as_bytes();
    let len = bytes.len();
    let mut i = 0;

    while i < len {
        // 1. Bearer <token> (case-insensitive)
        if i + 7 <= len
            && input[i..i + 7].eq_ignore_ascii_case("bearer ")
            && is_token_boundary(bytes, i)
        {
            let val_start = i + 7;
            if input[val_start..].starts_with("[REDACTED]") {
                out.push_str(&input[i..val_start + "[REDACTED]".len()]);
                i = val_start + "[REDACTED]".len();
                continue;
            }
            let val_end = scan_secret_value(bytes, val_start);
            if val_end > val_start {
                out.push_str(&input[i..val_start]);
                out.push_str("[REDACTED]");
                i = val_end;
                continue;
            }
        }

        // 2. Known token prefixes: sk-, ghp_, gho_, ghu_, ghs_, ghr_, github_pat_, xoxb-, xoxp-, AIza
        if is_token_boundary(bytes, i) {
            let prefixes = [
                "sk-",
                "ghp_",
                "gho_",
                "ghu_",
                "ghs_",
                "ghr_",
                "github_pat_",
                "xoxb-",
                "xoxp-",
                "AIza",
            ];
            let mut matched_prefix = None;
            for p in prefixes {
                if input[i..].starts_with(p) {
                    let val_end = scan_token_chars(bytes, i + p.len());
                    if val_end - (i + p.len()) >= 6 {
                        matched_prefix = Some(val_end);
                        break;
                    }
                }
            }
            if let Some(val_end) = matched_prefix {
                out.push_str("[REDACTED]");
                i = val_end;
                continue;
            }
        }

        // 3. Key=Value or Key: Value where key ends with API_KEY, TOKEN, SECRET, PASSWORD, AUTH_KEY
        if is_key_start(bytes, i)
            && let Some((sep_end, val_end)) = match_secret_kv(input, bytes, i)
        {
            out.push_str(&input[i..sep_end]);
            out.push_str("[REDACTED]");
            i = val_end;
            continue;
        }

        // Copy one UTF-8 char
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn is_token_boundary(bytes: &[u8], idx: usize) -> bool {
    if idx == 0 {
        return true;
    }
    let prev = bytes[idx - 1];
    !(prev.is_ascii_alphanumeric() || prev == b'_')
}

fn is_key_start(bytes: &[u8], idx: usize) -> bool {
    if !bytes[idx].is_ascii_alphabetic() {
        return false;
    }
    is_token_boundary(bytes, idx)
}

fn scan_token_chars(bytes: &[u8], mut idx: usize) -> usize {
    while idx < bytes.len()
        && (bytes[idx].is_ascii_alphanumeric()
            || matches!(bytes[idx], b'_' | b'-' | b'.' | b'+' | b'/' | b'='))
    {
        idx += 1;
    }
    idx
}

fn scan_secret_value(bytes: &[u8], mut idx: usize) -> usize {
    while idx < bytes.len()
        && !bytes[idx].is_ascii_whitespace()
        && !matches!(bytes[idx], b'"' | b'\'' | b',' | b';' | b')' | b']' | b'}')
    {
        idx += 1;
    }
    idx
}

fn match_secret_kv(input: &str, bytes: &[u8], start: usize) -> Option<(usize, usize)> {
    let mut k = start;
    while k < bytes.len() && (bytes[k].is_ascii_alphanumeric() || matches!(bytes[k], b'_' | b'-')) {
        k += 1;
    }
    if k == start || k >= bytes.len() {
        return None;
    }
    let key_upper = input[start..k].to_ascii_uppercase();
    let is_secret_key = key_upper.ends_with("API_KEY")
        || key_upper.ends_with("API-KEY")
        || key_upper.ends_with("_TOKEN")
        || key_upper.ends_with("-TOKEN")
        || key_upper == "TOKEN"
        || key_upper.ends_with("_SECRET")
        || key_upper.ends_with("-SECRET")
        || key_upper == "SECRET"
        || key_upper.ends_with("PASSWORD")
        || key_upper.ends_with("PASSWD")
        || key_upper == "AUTHORIZATION";
    if !is_secret_key {
        return None;
    }

    let sep = bytes[k];
    if sep != b'=' && sep != b':' {
        return None;
    }
    let mut v = k + 1;
    while v < bytes.len() && (bytes[v] == b' ' || bytes[v] == b'\t') {
        v += 1;
    }
    if v >= bytes.len() {
        return None;
    }

    // Do not double-redact an already redacted marker.
    if input[v..].starts_with("[REDACTED]") {
        return None;
    }

    // Handle quoted or unquoted value.
    let (sep_end, val_end) = if bytes[v] == b'"' || bytes[v] == b'\'' {
        let quote = bytes[v];
        let val_start = v + 1;
        let mut end = val_start;
        while end < bytes.len() && bytes[end] != quote && bytes[end] != b'\n' {
            end += 1;
        }
        if end == val_start {
            return None;
        }
        (val_start, end)
    } else {
        let end = scan_secret_value(bytes, v);
        if end == v {
            return None;
        }
        (v, end)
    };

    // Do not double-redact an already redacted marker.
    if &input[sep_end..val_end] == "[REDACTED]" {
        return None;
    }

    Some((sep_end, val_end))
}

/// Redacts secrets and truncates `input` safely on a UTF-8 boundary to `max_bytes`.
pub fn redact_and_bound(input: &str, max_bytes: usize) -> String {
    let redacted = redact_secrets(input);
    if redacted.len() <= max_bytes {
        return redacted;
    }
    let suffix = "...[truncated]";
    if max_bytes <= suffix.len() {
        return suffix[..max_bytes].to_owned();
    }
    let mut end = max_bytes - suffix.len();
    while end > 0 && !redacted.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = redacted[..end].to_owned();
    out.push_str(suffix);
    out
}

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
