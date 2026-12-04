use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, RETRY_AFTER};
use reqwest::{Method, StatusCode};
use symphony_core::{BoxFuture, TrackerError, redact_and_bound};

use super::{JiraTracker, MAX_ERROR_REASON_BYTES};

/// Deterministic sleep hook used for retry backoff so tests can verify exact
/// retry/rate-limit delays without real wall-clock waiting.
pub type SleepFn = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

pub(super) fn default_sleeper() -> SleepFn {
    Arc::new(|delay| {
        Box::pin(async move {
            tokio::time::sleep(delay).await;
        })
    })
}

/// Wrapper holding Jira Cloud Basic Auth credentials.
///
/// Deliberately implements a redacted `Debug` representation and never derives
/// `Serialize` or `Display` so secrets cannot leak into logs or error strings.
#[derive(Clone)]
pub(super) struct JiraCredentials {
    email: String,
    api_token: String,
    basic_b64: String,
}

impl JiraCredentials {
    pub(super) fn new(email: String, api_token: String) -> Self {
        let basic_b64 = encode_base64(format!("{email}:{api_token}").as_bytes());
        Self {
            email,
            api_token,
            basic_b64,
        }
    }

    pub(super) fn from_env(email_env: &str, api_token_env: &str) -> Result<Self, TrackerError> {
        let email = read_required_env(email_env)?;
        let api_token = read_required_env(api_token_env)?;
        Ok(Self::new(email, api_token))
    }

    pub(super) fn scrub(&self, text: &str) -> String {
        let mut out = text.to_owned();
        for secret in [&self.api_token, &self.basic_b64, &self.email] {
            if !secret.is_empty() && out.contains(secret.as_str()) {
                out = out.replace(secret.as_str(), "[REDACTED]");
            }
        }
        out
    }
}

impl fmt::Debug for JiraCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JiraCredentials { [REDACTED] }")
    }
}

enum BodyReadError {
    TooLarge,
    Transport(String),
}

impl JiraTracker {
    pub(super) fn sanitize_error(&self, raw: &str) -> String {
        let scrubbed = self.creds.scrub(raw);
        redact_and_bound(&scrubbed, MAX_ERROR_REASON_BYTES)
    }

    pub(super) async fn send_with_retries(
        &self,
        method: Method,
        url: &str,
        json_body: Option<&[u8]>,
    ) -> Result<Vec<u8>, TrackerError> {
        let mut attempt: u32 = 0;
        loop {
            let mut req = self
                .client
                .request(method.clone(), url)
                .basic_auth(&self.creds.email, Some(&self.creds.api_token))
                .header(ACCEPT, "application/json");
            if let Some(body) = json_body {
                req = req
                    .header(CONTENT_TYPE, "application/json")
                    .body(body.to_vec());
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    let headers = resp.headers().clone();

                    if status.is_success() {
                        match self.read_bounded_body(resp).await {
                            Ok(bytes) => return Ok(bytes),
                            Err(BodyReadError::TooLarge) => {
                                return Err(TrackerError::Unavailable {
                                    reason: format!(
                                        "Jira response exceeded maximum size of {} bytes",
                                        self.config.max_response_bytes
                                    ),
                                });
                            }
                            Err(BodyReadError::Transport(err_msg)) => {
                                if attempt < self.config.max_retries {
                                    let delay = self.exponential_backoff(attempt);
                                    attempt += 1;
                                    (self.sleeper)(delay).await;
                                    continue;
                                }
                                return Err(TrackerError::Unavailable {
                                    reason: self.sanitize_error(&format!(
                                        "Jira response body read failed after retries: {err_msg}"
                                    )),
                                });
                            }
                        }
                    }

                    // Non-2xx status: read a small snippet for diagnostics (always scrubbed & redacted).
                    let snippet = self.read_error_snippet(resp).await;

                    if status == StatusCode::TOO_MANY_REQUESTS {
                        if attempt < self.config.max_retries {
                            let delay = self.retry_after_delay(&headers, attempt);
                            attempt += 1;
                            (self.sleeper)(delay).await;
                            continue;
                        }
                        return Err(TrackerError::Unavailable {
                            reason: self.sanitize_error(&format!(
                                "Jira rate limited (HTTP 429) after {} retries{}",
                                self.config.max_retries, snippet
                            )),
                        });
                    }

                    if status == StatusCode::SERVICE_UNAVAILABLE {
                        if attempt < self.config.max_retries {
                            let delay = self.retry_after_delay(&headers, attempt);
                            attempt += 1;
                            (self.sleeper)(delay).await;
                            continue;
                        }
                        return Err(TrackerError::Unavailable {
                            reason: self.sanitize_error(&format!(
                                "Jira service unavailable (HTTP 503) after {} retries{}",
                                self.config.max_retries, snippet
                            )),
                        });
                    }

                    if status.is_server_error() {
                        if attempt < self.config.max_retries {
                            let delay = self.exponential_backoff(attempt);
                            attempt += 1;
                            (self.sleeper)(delay).await;
                            continue;
                        }
                        return Err(TrackerError::Unavailable {
                            reason: self.sanitize_error(&format!(
                                "Jira server error (HTTP {}) after {} retries{}",
                                status.as_u16(),
                                self.config.max_retries,
                                snippet
                            )),
                        });
                    }

                    if status == StatusCode::UNAUTHORIZED {
                        return Err(TrackerError::Unavailable {
                            reason: self.sanitize_error(&format!(
                                "Jira authentication failed (HTTP 401){snippet}"
                            )),
                        });
                    }

                    if status == StatusCode::FORBIDDEN {
                        return Err(TrackerError::Unavailable {
                            reason: self.sanitize_error(&format!(
                                "Jira permission denied (HTTP 403){snippet}"
                            )),
                        });
                    }

                    return Err(TrackerError::Unavailable {
                        reason: self.sanitize_error(&format!(
                            "Jira request failed (HTTP {}){}",
                            status.as_u16(),
                            snippet
                        )),
                    });
                }
                Err(err) => {
                    if attempt < self.config.max_retries {
                        let delay = self.exponential_backoff(attempt);
                        attempt += 1;
                        (self.sleeper)(delay).await;
                        continue;
                    }
                    return Err(TrackerError::Unavailable {
                        reason: self.sanitize_error(&format!(
                            "Jira transport error after {} retries: {err}",
                            self.config.max_retries
                        )),
                    });
                }
            }
        }
    }

    async fn read_bounded_body(
        &self,
        mut resp: reqwest::Response,
    ) -> Result<Vec<u8>, BodyReadError> {
        let max_bytes = self.config.max_response_bytes;
        if let Some(len) = resp.content_length()
            && len > max_bytes as u64
        {
            return Err(BodyReadError::TooLarge);
        }
        let mut buf = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|err| BodyReadError::Transport(err.to_string()))?
        {
            if buf.len().saturating_add(chunk.len()) > max_bytes {
                return Err(BodyReadError::TooLarge);
            }
            buf.extend_from_slice(&chunk);
        }
        Ok(buf)
    }

    async fn read_error_snippet(&self, mut resp: reqwest::Response) -> String {
        let mut buf = Vec::new();
        while buf.len() < MAX_ERROR_REASON_BYTES {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    let remaining = MAX_ERROR_REASON_BYTES - buf.len();
                    let take = chunk.len().min(remaining);
                    buf.extend_from_slice(&chunk[..take]);
                }
                _ => break,
            }
        }
        let text = String::from_utf8_lossy(&buf).trim().to_owned();
        if text.is_empty() {
            String::new()
        } else {
            format!(": {text}")
        }
    }

    fn exponential_backoff(&self, attempt: u32) -> Duration {
        let multiplier = 1u64.checked_shl(attempt.min(20)).unwrap_or(u64::MAX);
        let ms = self
            .config
            .retry_base_backoff_ms
            .saturating_mul(multiplier)
            .min(self.config.retry_max_backoff_ms);
        Duration::from_millis(ms)
    }

    fn retry_after_delay(&self, headers: &HeaderMap, attempt: u32) -> Duration {
        let cap = Duration::from_millis(self.config.retry_max_backoff_ms);
        if let Some(raw) = headers.get(RETRY_AFTER).and_then(|v| v.to_str().ok()) {
            let trimmed = raw.trim();
            if let Ok(secs) = trimmed.parse::<u64>() {
                return Duration::from_secs(secs).min(cap);
            }
            if let Ok(target) = DateTime::parse_from_rfc2822(trimmed) {
                let delta_ms = (target.with_timezone(&Utc) - Utc::now()).num_milliseconds();
                let clamped = delta_ms.max(0) as u64;
                return Duration::from_millis(clamped).min(cap);
            }
        }
        self.exponential_backoff(attempt).min(cap)
    }
}

fn read_required_env(var_name: &str) -> Result<String, TrackerError> {
    match std::env::var(var_name) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(TrackerError::InvalidInput {
            reason: format!(
                "missing or empty required Jira credential environment variable `{var_name}`"
            ),
        }),
    }
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}
