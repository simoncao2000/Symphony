mod config;
mod http;
mod wire;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use reqwest::{Client, Method};
use symphony_core::{
    BoxFuture, Task, TaskId, Tracker, TrackerConfig, TrackerError, TrackerId, TrackerState,
    redact_and_bound,
};

pub use config::JiraTrackerConfig;
pub use http::SleepFn;
pub use wire::compute_jira_dispatchability;

use http::{JiraCredentials, default_sleeper};
use wire::{
    JiraBulkFetchRequest, JiraBulkFetchResponse, JiraSearchRequest, JiraSearchResponse,
    normalize_issue,
};

pub const JIRA_TRACKER_ID: &str = "jira";

const MAX_SEARCH_PAGES: usize = 200;
const MAX_BULKFETCH_BATCH: usize = 100;
const MAX_BY_IDS_TOTAL: usize = 1000;
const MAX_ERROR_REASON_BYTES: usize = 512;

const JIRA_ISSUE_FIELDS: &[&str] = &[
    "summary",
    "status",
    "priority",
    "labels",
    "issuelinks",
    "updated",
    "created",
    "description",
];

/// Read-only Jira Cloud REST API v3 tracker adapter.
///
/// Uses only read-only endpoints:
/// - `POST /rest/api/3/search/jql` (enhanced JQL search with `nextPageToken` pagination)
/// - `POST /rest/api/3/issue/bulkfetch` (bounded active-ID refresh, <= 100 IDs per request)
#[derive(Clone)]
pub struct JiraTracker {
    tracker_id: TrackerId,
    config: JiraTrackerConfig,
    creds: JiraCredentials,
    client: Client,
    sleeper: SleepFn,
    last_seen: Arc<RwLock<HashMap<TaskId, Task>>>,
}

impl fmt::Debug for JiraTracker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JiraTracker")
            .field("tracker_id", &self.tracker_id)
            .field("base_url", &self.config.base_url)
            .field("project", &self.config.project)
            .field("email_env", &self.config.email_env)
            .field("api_token_env", &self.config.api_token_env)
            .field("credentials", &"[REDACTED]")
            .finish()
    }
}

impl JiraTracker {
    pub fn default_tracker_id() -> TrackerId {
        TrackerId::new(JIRA_TRACKER_ID).expect("jira tracker id is non-empty")
    }

    /// Constructs a `JiraTracker` from `TrackerConfig`, reading Basic Auth credentials
    /// from the configured environment variable names at construction time.
    pub fn from_tracker_config(tracker: &TrackerConfig) -> Result<Self, TrackerError> {
        let config = JiraTrackerConfig::from_tracker_config(tracker)?;
        Self::from_config(config)
    }

    /// Constructs a `JiraTracker` from a validated `JiraTrackerConfig`, reading Basic Auth
    /// credentials from the configured environment variable names.
    pub fn from_config(config: JiraTrackerConfig) -> Result<Self, TrackerError> {
        let creds = JiraCredentials::from_env(&config.email_env, &config.api_token_env)?;
        Self::build(config, creds, default_sleeper())
    }

    /// Constructs a `JiraTracker` with explicit credentials and sleeper for deterministic
    /// fixture tests without mutating process-wide environment variables.
    pub fn with_credentials_and_sleeper(
        config: JiraTrackerConfig,
        email: impl Into<String>,
        api_token: impl Into<String>,
        sleeper: SleepFn,
    ) -> Result<Self, TrackerError> {
        let email = email.into();
        let api_token = api_token.into();
        if email.trim().is_empty() {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "missing required Jira credential environment variable `{}`",
                    config.email_env
                ),
            });
        }
        if api_token.trim().is_empty() {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "missing required Jira credential environment variable `{}`",
                    config.api_token_env
                ),
            });
        }
        Self::build(config, JiraCredentials::new(email, api_token), sleeper)
    }

    fn build(
        config: JiraTrackerConfig,
        creds: JiraCredentials,
        sleeper: SleepFn,
    ) -> Result<Self, TrackerError> {
        let client = Client::builder()
            .timeout(Duration::from_millis(config.request_timeout_ms))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent("symphony-jira-tracker/0.1")
            .build()
            .map_err(|err| TrackerError::Unavailable {
                reason: redact_and_bound(
                    &format!("failed to initialize Jira HTTP client: {err}"),
                    MAX_ERROR_REASON_BYTES,
                ),
            })?;
        Ok(Self {
            tracker_id: Self::default_tracker_id(),
            config,
            creds,
            client,
            sleeper,
            last_seen: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn config(&self) -> &JiraTrackerConfig {
        &self.config
    }

    /// Returns the most recently fetched tasks cached in memory from prior reads.
    /// Used by CLI read-only status/list views so status stays responsive even during
    /// transient Jira outages.
    pub fn cached_tasks(&self) -> Vec<Task> {
        let guard = self.last_seen.read().unwrap_or_else(|e| e.into_inner());
        let mut tasks: Vec<Task> = guard.values().cloned().collect();
        tasks.sort_by(|a, b| {
            a.identifier
                .cmp(&b.identifier)
                .then_with(|| a.id.cmp(&b.id))
        });
        tasks
    }

    /// Resolves a task from the in-memory last-seen snapshot by immutable `TaskId` or
    /// Jira issue key (`identifier`, case-insensitive).
    pub fn cached_task(&self, reference: &str) -> Option<Task> {
        let trimmed = reference.trim();
        let guard = self.last_seen.read().unwrap_or_else(|e| e.into_inner());
        if let Some(id) = TaskId::new(trimmed)
            && let Some(task) = guard.get(&id)
        {
            return Some(task.clone());
        }
        guard
            .values()
            .find(|task| task.identifier.eq_ignore_ascii_case(trimmed))
            .cloned()
    }

    fn record_cached_tasks(&self, tasks: &[Task]) {
        let mut guard = self.last_seen.write().unwrap_or_else(|e| e.into_inner());
        for task in tasks {
            guard.insert(task.id.clone(), task.clone());
        }
    }

    /// Updates the in-memory display snapshot after a complete, successful `by_states` call.
    /// When `states` includes `Open`, replaces the entire `Open` portion of the snapshot so
    /// issues that leave the JQL scope do not linger as `Open`.
    /// Display-only cache; writes are unordered across calls, so it assumes the scheduler's
    /// single sequential caller. Concurrent callers could resurrect an evicted issue.
    fn update_cached_tasks_from_states(&self, states: &[TrackerState], tasks: &[Task]) {
        let mut guard = self.last_seen.write().unwrap_or_else(|e| e.into_inner());
        if states.contains(&TrackerState::Open) {
            guard.retain(|_, task| task.state != TrackerState::Open);
        }
        for task in tasks {
            guard.insert(task.id.clone(), task.clone());
        }
    }

    fn remove_cached_task(&self, id: &TaskId) {
        let mut guard = self.last_seen.write().unwrap_or_else(|e| e.into_inner());
        guard.remove(id);
    }

    async fn fetch_by_states(&self, states: &[TrackerState]) -> Result<Vec<Task>, TrackerError> {
        if states.is_empty() {
            return Ok(Vec::new());
        }

        let jql = self.config.build_search_jql(states);
        let url = format!("{}/rest/api/3/search/jql", self.config.base_url);
        let mut next_page_token: Option<String> = None;
        let mut seen_tokens: HashSet<String> = HashSet::new();
        let mut pages_fetched = 0usize;

        // Dedupe by immutable Jira issue ID across pages while preserving first-seen slot order.
        let mut tasks: Vec<Task> = Vec::new();
        let mut id_to_index: HashMap<TaskId, usize> = HashMap::new();

        loop {
            pages_fetched += 1;
            if pages_fetched > MAX_SEARCH_PAGES {
                return Err(TrackerError::Unavailable {
                    reason: format!(
                        "Jira search pagination exceeded safety limit of {MAX_SEARCH_PAGES} pages"
                    ),
                });
            }

            let body = JiraSearchRequest {
                jql: &jql,
                max_results: self.config.max_results_per_page,
                fields: JIRA_ISSUE_FIELDS,
                next_page_token: next_page_token.as_deref(),
            };
            let body_bytes =
                serde_json::to_vec(&body).map_err(|err| TrackerError::Unavailable {
                    reason: self
                        .sanitize_error(&format!("failed to serialize Jira search request: {err}")),
                })?;

            let bytes = self
                .send_with_retries(Method::POST, &url, Some(&body_bytes))
                .await?;

            let parsed: JiraSearchResponse =
                serde_json::from_slice(&bytes).map_err(|err| TrackerError::Unavailable {
                    reason: self
                        .sanitize_error(&format!("failed to decode Jira search response: {err}")),
                })?;

            for issue in parsed.issues {
                let task = normalize_issue(&self.tracker_id, &self.config, issue)?;
                if let Some(&idx) = id_to_index.get(&task.id) {
                    tasks[idx] = task;
                } else {
                    let idx = tasks.len();
                    id_to_index.insert(task.id.clone(), idx);
                    tasks.push(task);
                }
            }

            if parsed.is_last == Some(true) {
                break;
            }
            match parsed.next_page_token.filter(|tok| !tok.is_empty()) {
                Some(token) => {
                    if !seen_tokens.insert(token.clone()) {
                        return Err(TrackerError::Unavailable {
                            reason: "Jira search returned a repeated nextPageToken".to_owned(),
                        });
                    }
                    next_page_token = Some(token);
                }
                None => {
                    if parsed.is_last == Some(false) {
                        return Err(TrackerError::Unavailable {
                            reason: "Jira search returned isLast=false without nextPageToken"
                                .to_owned(),
                        });
                    }
                    break;
                }
            }
        }

        self.update_cached_tasks_from_states(states, &tasks);

        let wanted: HashSet<TrackerState> = states.iter().copied().collect();
        Ok(tasks
            .into_iter()
            .filter(|task| wanted.contains(&task.state))
            .collect())
    }

    async fn fetch_by_ids(&self, ids: &[TaskId]) -> Result<Vec<Task>, TrackerError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }

        let mut unique_ids: Vec<&TaskId> = Vec::with_capacity(ids.len());
        let mut seen: HashSet<&TaskId> = HashSet::new();
        for id in ids {
            if seen.insert(id) {
                unique_ids.push(id);
            }
        }
        if unique_ids.len() > MAX_BY_IDS_TOTAL {
            return Err(TrackerError::InvalidInput {
                reason: format!(
                    "by_ids batch size {} exceeds maximum bounded batch of {MAX_BY_IDS_TOTAL}",
                    unique_ids.len()
                ),
            });
        }

        let url = format!("{}/rest/api/3/issue/bulkfetch", self.config.base_url);
        let mut tasks: Vec<Task> = Vec::with_capacity(unique_ids.len());
        let mut returned_ids: HashSet<TaskId> = HashSet::new();

        // Read-only `POST /rest/api/3/issue/bulkfetch` accepts up to 100 IDs per request.
        // Note: Jira Cloud silently omits both deleted issues and permission-hidden issues
        // from `issues` on a 2xx response (`issueErrors` is not a missing-issue channel).
        for chunk in unique_ids.chunks(MAX_BULKFETCH_BATCH) {
            let chunk_ids: Vec<&str> = chunk.iter().map(|id| id.as_str().trim()).collect();
            let body = JiraBulkFetchRequest {
                issue_ids_or_keys: &chunk_ids,
                fields: JIRA_ISSUE_FIELDS,
            };
            let body_bytes =
                serde_json::to_vec(&body).map_err(|err| TrackerError::Unavailable {
                    reason: self.sanitize_error(&format!(
                        "failed to serialize Jira bulkfetch request: {err}"
                    )),
                })?;

            let bytes = self
                .send_with_retries(Method::POST, &url, Some(&body_bytes))
                .await?;
            let parsed: JiraBulkFetchResponse =
                serde_json::from_slice(&bytes).map_err(|err| TrackerError::Unavailable {
                    reason: self.sanitize_error(&format!(
                        "failed to decode Jira bulkfetch response: {err}"
                    )),
                })?;

            for issue in parsed.issues {
                let task = normalize_issue(&self.tracker_id, &self.config, issue)?;
                if seen.contains(&task.id) && returned_ids.insert(task.id.clone()) {
                    tasks.push(task);
                }
            }
        }

        // Remove confirmed-missing (absent on 2xx) IDs from the in-memory last-seen snapshot.
        for id in &unique_ids {
            if !returned_ids.contains(*id) {
                self.remove_cached_task(id);
            }
        }
        self.record_cached_tasks(&tasks);
        Ok(tasks)
    }
}

impl Tracker for JiraTracker {
    fn tracker_id(&self) -> &TrackerId {
        &self.tracker_id
    }

    fn by_states<'a>(
        &'a self,
        states: &'a [TrackerState],
    ) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        Box::pin(async move {
            let deadline = Duration::from_millis(self.config.call_timeout_ms);
            tokio::time::timeout(deadline, self.fetch_by_states(states))
                .await
                .map_err(|_| TrackerError::Unavailable {
                    reason: format!(
                        "Jira tracker call deadline exceeded ({} ms)",
                        self.config.call_timeout_ms
                    ),
                })?
        })
    }

    fn by_ids<'a>(&'a self, ids: &'a [TaskId]) -> BoxFuture<'a, Result<Vec<Task>, TrackerError>> {
        Box::pin(async move {
            let deadline = Duration::from_millis(self.config.call_timeout_ms);
            tokio::time::timeout(deadline, self.fetch_by_ids(ids))
                .await
                .map_err(|_| TrackerError::Unavailable {
                    reason: format!(
                        "Jira tracker call deadline exceeded ({} ms)",
                        self.config.call_timeout_ms
                    ),
                })?
        })
    }
}
