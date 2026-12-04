use std::collections::BTreeMap;
use std::net::IpAddr;

use reqwest::Url;
use serde::Deserialize;
use symphony_core::{TrackerConfig, TrackerError, TrackerKind, TrackerState};

const DEFAULT_MAX_RESULTS_PER_PAGE: u32 = 50;
const MAX_RESULTS_PER_PAGE_CAP: u32 = 100;
const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 15_000;
const MIN_REQUEST_TIMEOUT_MS: u64 = 100;
const MAX_REQUEST_TIMEOUT_MS: u64 = 120_000;
const DEFAULT_CALL_TIMEOUT_MS: u64 = 45_000;
const MIN_CALL_TIMEOUT_MS: u64 = 100;
const MAX_CALL_TIMEOUT_MS: u64 = 60_000;
const DEFAULT_MAX_RETRIES: u32 = 3;
const MAX_RETRIES_CAP: u32 = 10;
const DEFAULT_RETRY_BASE_BACKOFF_MS: u64 = 500;
const MAX_RETRY_BASE_BACKOFF_MS: u64 = 30_000;
const DEFAULT_RETRY_MAX_BACKOFF_MS: u64 = 10_000;
const MAX_RETRY_MAX_BACKOFF_MS: u64 = 60_000;
const DEFAULT_MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const MIN_RESPONSE_BYTES: usize = 1024;
const MAX_RESPONSE_BYTES_CAP: usize = 16 * 1024 * 1024;

fn default_canceled_statuses() -> Vec<String> {
    vec![
        "Canceled".to_owned(),
        "Cancelled".to_owned(),
        "Won't Do".to_owned(),
        "Won't Fix".to_owned(),
    ]
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawJiraTrackerConfig {
    base_url: String,
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    jql: Option<String>,
    email_env: String,
    api_token_env: String,
    #[serde(default)]
    canceled_statuses: Option<Vec<String>>,
    #[serde(default)]
    priority_map: BTreeMap<String, u8>,
    #[serde(default)]
    max_results_per_page: Option<u32>,
    #[serde(default)]
    request_timeout_ms: Option<u64>,
    #[serde(default)]
    call_timeout_ms: Option<u64>,
    #[serde(default)]
    max_retries: Option<u32>,
    #[serde(default)]
    retry_base_backoff_ms: Option<u64>,
    #[serde(default)]
    retry_max_backoff_ms: Option<u64>,
    #[serde(default)]
    max_response_bytes: Option<usize>,
}

/// Validated, typed configuration for the read-only Jira Cloud REST v3 tracker adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JiraTrackerConfig {
    /// Normalized Jira base URL without trailing slash.
    /// Must use `https://`, except loopback `http://` (`localhost`, `127.0.0.1`, `::1`) for fixtures.
    pub base_url: String,
    /// Optional Jira project key (e.g. `ENG`). At least one of `project` or `jql` is required.
    pub project: Option<String>,
    /// Optional JQL scope query. At least one of `project` or `jql` is required.
    pub jql: Option<String>,
    /// Environment variable name holding the Atlassian account email.
    pub email_env: String,
    /// Environment variable name holding the Jira Cloud API token.
    pub api_token_env: String,
    /// Status names (matched case-insensitively) that map a `done`-category Jira status
    /// to `TrackerState::Canceled` instead of `TrackerState::Done`.
    pub canceled_statuses: Vec<String>,
    /// Optional lowercase priority-name overrides mapping to Symphony priorities `1..=4`.
    pub priority_map: BTreeMap<String, u8>,
    pub max_results_per_page: u32,
    pub request_timeout_ms: u64,
    /// Overall wall-clock deadline per public `Tracker` call across all retries and pages.
    /// Defaults to 45 s (`45_000` ms) and is capped at 60 s (`60_000` ms).
    pub call_timeout_ms: u64,
    pub max_retries: u32,
    pub retry_base_backoff_ms: u64,
    pub retry_max_backoff_ms: u64,
    pub max_response_bytes: usize,
}

impl JiraTrackerConfig {
    /// Parses and validates Jira tracker settings from the opaque `TrackerConfig` passthrough.
    pub fn from_tracker_config(tracker: &TrackerConfig) -> Result<Self, TrackerError> {
        if tracker.kind != TrackerKind::Jira {
            return Err(TrackerError::InvalidInput {
                reason: format!("expected tracker kind `jira`, got `{}`", tracker.kind),
            });
        }

        let settings_value = serde_json::Value::Object(
            tracker
                .settings
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let raw: RawJiraTrackerConfig =
            serde_json::from_value(settings_value).map_err(|err| TrackerError::InvalidInput {
                reason: format!("invalid Jira tracker configuration: {err}"),
            })?;

        let base_url = validate_base_url(&raw.base_url)?;

        let project = match raw.project {
            Some(ref raw_project) => {
                let trimmed = raw_project.trim();
                if trimmed.is_empty() || !is_valid_jira_project_key(trimmed) {
                    return Err(TrackerError::InvalidInput {
                        reason: format!(
                            "invalid `tracker.project` `{raw_project}`: expected Jira project key matching `[A-Za-z][A-Za-z0-9_]*`"
                        ),
                    });
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        let jql = match raw.jql {
            Some(ref raw_jql) => {
                let trimmed = raw_jql.trim();
                if trimmed.is_empty() || trimmed.contains('\0') {
                    return Err(TrackerError::InvalidInput {
                        reason: "invalid `tracker.jql`: must be non-empty and contain no NUL bytes"
                            .to_owned(),
                    });
                }
                Some(trimmed.to_owned())
            }
            None => None,
        };

        if project.is_none() && jql.is_none() {
            return Err(TrackerError::InvalidInput {
                reason: "Jira tracker requires at least one of `tracker.project` or `tracker.jql` to bound search scope".to_owned(),
            });
        }

        let email_env = validate_env_var_name("tracker.email_env", &raw.email_env)?;
        let api_token_env = validate_env_var_name("tracker.api_token_env", &raw.api_token_env)?;

        let canceled_statuses = match raw.canceled_statuses {
            Some(list) => {
                let mut normalized = Vec::with_capacity(list.len());
                for status in list {
                    let trimmed = status.trim();
                    if trimmed.is_empty() {
                        return Err(TrackerError::InvalidInput {
                            reason: "`tracker.canceled_statuses` entries must not be empty"
                                .to_owned(),
                        });
                    }
                    normalized.push(trimmed.to_owned());
                }
                normalized
            }
            None => default_canceled_statuses(),
        };

        let mut priority_map = BTreeMap::new();
        for (name, rank) in raw.priority_map {
            let trimmed = name.trim();
            if trimmed.is_empty() {
                return Err(TrackerError::InvalidInput {
                    reason: "`tracker.priority_map` keys must not be empty".to_owned(),
                });
            }
            if !(1..=4).contains(&rank) {
                return Err(TrackerError::InvalidPriority { priority: rank });
            }
            priority_map.insert(trimmed.to_ascii_lowercase(), rank);
        }

        let max_results_per_page = raw
            .max_results_per_page
            .unwrap_or(DEFAULT_MAX_RESULTS_PER_PAGE);
        if !(1..=MAX_RESULTS_PER_PAGE_CAP).contains(&max_results_per_page) {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.max_results_per_page` `{max_results_per_page}`: expected 1..={MAX_RESULTS_PER_PAGE_CAP}"
                ),
            });
        }

        let request_timeout_ms = raw.request_timeout_ms.unwrap_or(DEFAULT_REQUEST_TIMEOUT_MS);
        if !(MIN_REQUEST_TIMEOUT_MS..=MAX_REQUEST_TIMEOUT_MS).contains(&request_timeout_ms) {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.request_timeout_ms` `{request_timeout_ms}`: expected {MIN_REQUEST_TIMEOUT_MS}..={MAX_REQUEST_TIMEOUT_MS}"
                ),
            });
        }

        let call_timeout_ms = raw.call_timeout_ms.unwrap_or(DEFAULT_CALL_TIMEOUT_MS);
        if !(MIN_CALL_TIMEOUT_MS..=MAX_CALL_TIMEOUT_MS).contains(&call_timeout_ms) {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.call_timeout_ms` `{call_timeout_ms}`: expected {MIN_CALL_TIMEOUT_MS}..={MAX_CALL_TIMEOUT_MS}"
                ),
            });
        }

        let max_retries = raw.max_retries.unwrap_or(DEFAULT_MAX_RETRIES);
        if max_retries > MAX_RETRIES_CAP {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.max_retries` `{max_retries}`: expected 0..={MAX_RETRIES_CAP}"
                ),
            });
        }

        let retry_base_backoff_ms = raw
            .retry_base_backoff_ms
            .unwrap_or(DEFAULT_RETRY_BASE_BACKOFF_MS);
        if !(1..=MAX_RETRY_BASE_BACKOFF_MS).contains(&retry_base_backoff_ms) {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.retry_base_backoff_ms` `{retry_base_backoff_ms}`: expected 1..={MAX_RETRY_BASE_BACKOFF_MS}"
                ),
            });
        }

        let retry_max_backoff_ms = raw
            .retry_max_backoff_ms
            .unwrap_or(DEFAULT_RETRY_MAX_BACKOFF_MS.max(retry_base_backoff_ms));
        if retry_max_backoff_ms < retry_base_backoff_ms
            || retry_max_backoff_ms > MAX_RETRY_MAX_BACKOFF_MS
        {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.retry_max_backoff_ms` `{retry_max_backoff_ms}`: expected {retry_base_backoff_ms}..={MAX_RETRY_MAX_BACKOFF_MS}"
                ),
            });
        }

        let max_response_bytes = raw.max_response_bytes.unwrap_or(DEFAULT_MAX_RESPONSE_BYTES);
        if !(MIN_RESPONSE_BYTES..=MAX_RESPONSE_BYTES_CAP).contains(&max_response_bytes) {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.max_response_bytes` `{max_response_bytes}`: expected {MIN_RESPONSE_BYTES}..={MAX_RESPONSE_BYTES_CAP}"
                ),
            });
        }

        Ok(Self {
            base_url,
            project,
            jql,
            email_env,
            api_token_env,
            canceled_statuses,
            priority_map,
            max_results_per_page,
            request_timeout_ms,
            call_timeout_ms,
            max_retries,
            retry_base_backoff_ms,
            retry_max_backoff_ms,
            max_response_bytes,
        })
    }

    /// Builds the scoped JQL query for the requested normalized `states`.
    pub(super) fn build_search_jql(&self, states: &[TrackerState]) -> String {
        let base_scope = match (&self.project, &self.jql) {
            (Some(project), None) => format!("project = {project}"),
            (None, Some(jql)) => jql.clone(),
            (Some(project), Some(jql)) => {
                let (filter, order_by) = split_order_by(jql);
                let combined = format!("project = {project} AND ({filter})");
                match order_by {
                    Some(order) => format!("{combined} {order}"),
                    None => combined,
                }
            }
            (None, None) => unreachable!("validated at construction"),
        };

        let want_open = states.contains(&TrackerState::Open);
        let want_terminal =
            states.contains(&TrackerState::Done) || states.contains(&TrackerState::Canceled);

        let category_clause = match (want_open, want_terminal) {
            (true, false) => Some("statusCategory != Done"),
            (false, true) => Some("statusCategory = Done"),
            _ => None,
        };

        match category_clause {
            None => base_scope,
            Some(clause) => {
                let (filter, order_by) = split_order_by(&base_scope);
                let combined = format!("({filter}) AND {clause}");
                match order_by {
                    Some(order) => format!("{combined} {order}"),
                    None => combined,
                }
            }
        }
    }
}

fn validate_base_url(raw: &str) -> Result<String, TrackerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(TrackerError::InvalidInput {
            reason: "`tracker.base_url` must not be empty".to_owned(),
        });
    }
    let parsed = Url::parse(trimmed).map_err(|err| TrackerError::InvalidInput {
        reason: format!("invalid `tracker.base_url` `{trimmed}`: {err}"),
    })?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(TrackerError::InvalidInput {
            reason:
                "`tracker.base_url` must not embed credentials; use `email_env` and `api_token_env`"
                    .to_owned(),
        });
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(TrackerError::InvalidInput {
            reason: "`tracker.base_url` must not include query parameters or fragments".to_owned(),
        });
    }
    let Some(host) = parsed.host_str() else {
        return Err(TrackerError::InvalidInput {
            reason: "`tracker.base_url` must include a host".to_owned(),
        });
    };
    match parsed.scheme() {
        "https" => {}
        "http" if is_loopback_host(host) => {}
        "http" => {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.base_url` `{trimmed}`: `http://` is permitted only for loopback hosts (`localhost`, `127.0.0.1`, `::1`); use `https://` for remote Jira sites"
                ),
            });
        }
        other => {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "invalid `tracker.base_url` scheme `{other}`: expected `https` (or loopback `http` for fixtures)"
                ),
            });
        }
    }
    Ok(trimmed.trim_end_matches('/').to_owned())
}

fn is_loopback_host(host: &str) -> bool {
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if bare.eq_ignore_ascii_case("localhost") {
        return true;
    }
    bare.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn is_valid_jira_project_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphabetic() && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn validate_env_var_name(field: &str, raw: &str) -> Result<String, TrackerError> {
    let trimmed = raw.trim();
    let valid = !trimmed.is_empty()
        && trimmed
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_');
    if !valid {
        return Err(TrackerError::InvalidInput {
            reason: format!(
                "invalid `{field}`: expected an environment variable name matching `[A-Za-z_][A-Za-z0-9_]*`, not a literal credential"
            ),
        });
    }
    Ok(trimmed.to_owned())
}

/// Splits an optional top-level trailing `ORDER BY ...` clause outside quotes/parens so
/// JQL filters can be combined without breaking Jira JQL grammar.
fn split_order_by(jql: &str) -> (&str, Option<&str>) {
    let bytes = jql.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 && jql[i..].len() >= 8 => {
                let prev_ws = i == 0 || bytes[i - 1].is_ascii_whitespace();
                let next_ws = bytes
                    .get(i + 8)
                    .is_some_and(|next| next.is_ascii_whitespace());
                if prev_ws && next_ws && jql[i..i + 8].eq_ignore_ascii_case("order by") {
                    let filter = jql[..i].trim();
                    let order = jql[i..].trim();
                    if !filter.is_empty() {
                        return (filter, Some(order));
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }
    (jql.trim(), None)
}
