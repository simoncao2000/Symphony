use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use symphony_core::{
    DependencyRef, Dispatchability, Task, TaskId, TrackerError, TrackerId, TrackerState,
};

use super::JiraTrackerConfig;

// Jira Cloud REST v3 locale-independent statusCategory.key for terminal ("Done") states.
const JIRA_DONE_CATEGORY_KEY: &str = "done";
const MAX_ADF_DEPTH: usize = 16;
const MAX_DESCRIPTION_BYTES: usize = 16 * 1024;

#[derive(Serialize)]
pub(super) struct JiraBulkFetchRequest<'a> {
    #[serde(rename = "issueIdsOrKeys")]
    pub(super) issue_ids_or_keys: &'a [&'a str],
    pub(super) fields: &'a [&'a str],
}

#[derive(Deserialize)]
pub(super) struct JiraBulkFetchResponse {
    pub(super) issues: Vec<JiraIssue>,
}

#[derive(Serialize)]
pub(super) struct JiraSearchRequest<'a> {
    pub(super) jql: &'a str,
    #[serde(rename = "maxResults")]
    pub(super) max_results: u32,
    pub(super) fields: &'a [&'a str],
    #[serde(rename = "nextPageToken", skip_serializing_if = "Option::is_none")]
    pub(super) next_page_token: Option<&'a str>,
}

#[derive(Deserialize)]
pub(super) struct JiraSearchResponse {
    pub(super) issues: Vec<JiraIssue>,
    #[serde(rename = "nextPageToken", default)]
    pub(super) next_page_token: Option<String>,
    #[serde(rename = "isLast", default)]
    pub(super) is_last: Option<bool>,
}

#[derive(Deserialize)]
pub(super) struct JiraIssue {
    id: String,
    #[serde(default)]
    key: String,
    #[serde(default)]
    fields: JiraIssueFields,
}

#[derive(Default, Deserialize)]
struct JiraIssueFields {
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    description: Option<serde_json::Value>,
    #[serde(default)]
    status: Option<JiraStatus>,
    #[serde(default)]
    priority: Option<JiraPriority>,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    issuelinks: Vec<JiraIssueLink>,
    #[serde(default)]
    created: Option<String>,
    #[serde(default)]
    updated: Option<String>,
}

#[derive(Deserialize)]
struct JiraStatus {
    #[serde(default)]
    name: String,
    #[serde(rename = "statusCategory", default)]
    status_category: Option<JiraStatusCategory>,
}

#[derive(Deserialize)]
struct JiraStatusCategory {
    #[serde(default)]
    key: String,
}

#[derive(Deserialize)]
struct JiraPriority {
    #[serde(default)]
    name: String,
}

#[derive(Deserialize)]
struct JiraIssueLink {
    #[serde(rename = "type", default)]
    link_type: Option<JiraIssueLinkType>,
    #[serde(rename = "inwardIssue", default)]
    inward_issue: Option<JiraLinkedIssue>,
}

#[derive(Deserialize)]
struct JiraIssueLinkType {
    #[serde(default)]
    name: String,
}

#[derive(Deserialize)]
struct JiraLinkedIssue {
    id: String,
    #[serde(default)]
    key: String,
    #[serde(default)]
    fields: Option<JiraLinkedIssueFields>,
}

#[derive(Deserialize)]
struct JiraLinkedIssueFields {
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    status: Option<JiraStatus>,
}

pub(super) fn normalize_issue(
    tracker_id: &TrackerId,
    config: &JiraTrackerConfig,
    issue: JiraIssue,
) -> Result<Task, TrackerError> {
    let id = TaskId::new(issue.id.trim()).ok_or_else(|| TrackerError::Unavailable {
        reason: "Jira issue payload missing immutable `id`".to_owned(),
    })?;
    let identifier = if issue.key.trim().is_empty() {
        id.as_str().to_owned()
    } else {
        issue.key.trim().to_owned()
    };
    let fields = issue.fields;
    let title = fields
        .summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(identifier.as_str())
        .to_owned();

    let description = fields.description.as_ref().and_then(extract_adf_plain_text);
    let state = normalize_jira_status(fields.status.as_ref(), &config.canceled_statuses);
    let priority = normalize_jira_priority(fields.priority.as_ref(), &config.priority_map);
    let labels = normalize_jira_labels(fields.labels);
    let created_at = fields.created.as_deref().and_then(parse_jira_timestamp);
    let updated_at = fields.updated.as_deref().and_then(parse_jira_timestamp);
    let revision = updated_at
        .or(created_at)
        .map(|dt| dt.timestamp_millis().max(0) as u64)
        .unwrap_or(0);

    let mut dependencies = Vec::new();
    let mut seen_blockers = HashSet::new();
    for link in fields.issuelinks {
        let Some(link_type) = link.link_type else {
            continue;
        };
        if link_type.name.trim() != "Blocks" {
            continue;
        }
        let Some(inward) = link.inward_issue else {
            continue;
        };
        let Some(blocker_id) = TaskId::new(inward.id.trim()) else {
            continue;
        };
        if !seen_blockers.insert(blocker_id.clone()) {
            continue;
        }
        let blocker_identifier = if inward.key.trim().is_empty() {
            blocker_id.as_str().to_owned()
        } else {
            inward.key.trim().to_owned()
        };
        let blocker_state = normalize_jira_status(
            inward.fields.as_ref().and_then(|f| f.status.as_ref()),
            &config.canceled_statuses,
        );
        let blocker_title = inward
            .fields
            .and_then(|f| f.summary)
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        dependencies.push(DependencyRef {
            id: blocker_id,
            identifier: blocker_identifier,
            state: blocker_state,
            title: blocker_title,
        });
    }

    let dispatchability = compute_jira_dispatchability(state, &dependencies);

    Ok(Task {
        tracker_id: tracker_id.clone(),
        id,
        identifier,
        title,
        description,
        state,
        revision,
        created_at,
        updated_at,
        priority,
        labels,
        provider: None,
        category: None,
        dependencies,
        chain: None,
        dispatchability,
    })
}

/// Computes adapter-authoritative dispatchability for a Jira issue.
///
/// An `Open` issue is `Ineligible` while any inward `Blocks` ("is blocked by")
/// blocker is non-terminal (`TrackerState::Open`). Once all blockers are terminal
/// (`Done` or `Canceled`), the issue becomes `Eligible`.
pub fn compute_jira_dispatchability(
    state: TrackerState,
    dependencies: &[DependencyRef],
) -> Dispatchability {
    match state {
        TrackerState::Done => Dispatchability::Ineligible {
            reason: "task is already Done".to_owned(),
        },
        TrackerState::Canceled => Dispatchability::Ineligible {
            reason: "task is Canceled".to_owned(),
        },
        TrackerState::Open => {
            let open_blockers: Vec<String> = dependencies
                .iter()
                .filter(|dep| !dep.state.is_terminal())
                .map(|dep| format!("{} ({}: {})", dep.identifier, dep.id, dep.state))
                .collect();
            if !open_blockers.is_empty() {
                return Dispatchability::Ineligible {
                    reason: format!("blocked by open Jira issues: {}", open_blockers.join(", ")),
                };
            }
            Dispatchability::Eligible
        }
    }
}

fn normalize_jira_status(
    status: Option<&JiraStatus>,
    canceled_statuses: &[String],
) -> TrackerState {
    let Some(status) = status else {
        return TrackerState::Open;
    };
    // Match strictly on `statusCategory.key` (locale-independent); missing statusCategory
    // stays non-terminal (`Open`).
    let is_done_category = status
        .status_category
        .as_ref()
        .is_some_and(|cat| cat.key.trim().eq_ignore_ascii_case(JIRA_DONE_CATEGORY_KEY));
    if !is_done_category {
        return TrackerState::Open;
    }
    let name = status.name.trim();
    if canceled_statuses
        .iter()
        .any(|canceled| canceled.eq_ignore_ascii_case(name))
    {
        TrackerState::Canceled
    } else {
        TrackerState::Done
    }
}

fn normalize_jira_priority(
    priority: Option<&JiraPriority>,
    overrides: &BTreeMap<String, u8>,
) -> Option<u8> {
    let name = priority?.name.trim();
    if name.is_empty() {
        return None;
    }
    let lower = name.to_ascii_lowercase();
    if let Some(&rank) = overrides.get(&lower) {
        return Some(rank);
    }
    match lower.as_str() {
        "highest" => Some(1),
        "high" => Some(2),
        "medium" => Some(3),
        "low" | "lowest" => Some(4),
        _ => None,
    }
}

fn normalize_jira_labels(labels: Vec<String>) -> Vec<String> {
    let mut set = BTreeSet::new();
    for label in labels {
        let trimmed = label.trim();
        if !trimmed.is_empty() {
            set.insert(trimmed.to_owned());
        }
    }
    set.into_iter().collect()
}

fn parse_jira_timestamp(raw: &str) -> Option<DateTime<Utc>> {
    let trimmed = raw.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Some(dt.with_timezone(&Utc));
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f%z", "%Y-%m-%dT%H:%M:%S%z"] {
        if let Ok(dt) = DateTime::parse_from_str(trimmed, fmt) {
            return Some(dt.with_timezone(&Utc));
        }
    }
    None
}

fn extract_adf_plain_text(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(truncate_utf8(trimmed, MAX_DESCRIPTION_BYTES))
            }
        }
        serde_json::Value::Object(map) => {
            if map.get("type").and_then(|v| v.as_str()) != Some("doc") {
                return None;
            }
            let mut out = String::new();
            collect_adf_text(value, 0, &mut out);
            let trimmed = out.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(truncate_utf8(trimmed, MAX_DESCRIPTION_BYTES))
            }
        }
        _ => None,
    }
}

fn collect_adf_text(node: &serde_json::Value, depth: usize, out: &mut String) {
    if depth > MAX_ADF_DEPTH || out.len() >= MAX_DESCRIPTION_BYTES {
        return;
    }
    let Some(obj) = node.as_object() else {
        return;
    };
    let node_type = obj.get("type").and_then(|v| v.as_str()).unwrap_or_default();
    match node_type {
        "text" => {
            if let Some(text) = obj.get("text").and_then(|v| v.as_str()) {
                out.push_str(text);
            }
        }
        "hardBreak" => {
            out.push('\n');
        }
        "doc" | "paragraph" | "heading" | "codeBlock" | "blockquote" | "bulletList"
        | "orderedList" | "listItem" => {
            let is_block = matches!(
                node_type,
                "paragraph" | "heading" | "codeBlock" | "blockquote" | "listItem"
            );
            if is_block && !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
            if let Some(children) = obj.get("content").and_then(|v| v.as_array()) {
                for child in children {
                    collect_adf_text(child, depth + 1, out);
                    if out.len() >= MAX_DESCRIPTION_BYTES {
                        break;
                    }
                }
            }
            if is_block && !out.is_empty() && !out.ends_with('\n') {
                out.push('\n');
            }
        }
        _ => {}
    }
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}
