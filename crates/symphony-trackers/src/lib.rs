#![forbid(unsafe_code)]

//! Tracker adapters for Symphony.
//!
//! Ships `LocalTracker` (SQLite tables inside the shared project database) and
//! `JiraTracker` (read-only Jira Cloud REST API v3 adapter).

pub mod jira;
pub mod local;

pub use jira::{
    JIRA_TRACKER_ID, JiraTracker, JiraTrackerConfig, SleepFn, compute_jira_dispatchability,
};
pub use local::{
    CreateTaskInput, CreateTaskOutcome, DRAFT_INELIGIBLE_REASON, EditTaskInput, KeyedRunLookup,
    LOCAL_TRACKER_ID, LocalTracker, LocalTrackerHook, PlanSplitConflict, PlanSplitOwnership,
    SETUP_PENDING_INELIGIBLE_REASON, TaskInteractionOptions, compute_local_dispatchability,
};
pub use symphony_core::domain::{Issue, IssueBlocker, TaskId, TrackerId};
pub use symphony_core::workflow::{TrackerConfig, TrackerKind};

/// Returns the tracker kind supported by this crate in Phase 1.
pub const fn phase1_tracker_kind() -> TrackerKind {
    TrackerKind::Local
}

/// Validates static tracker configuration (including adapter-specific settings)
/// without reading runtime credentials or making network calls.
pub fn validate_tracker_config(config: &TrackerConfig) -> Result<(), symphony_core::TrackerError> {
    match config.kind {
        TrackerKind::Local => {
            if let Some(unknown) = config.settings.keys().next() {
                return Err(symphony_core::TrackerError::InvalidInput {
                    reason: format!("unknown field `tracker.{unknown}` for `local` tracker"),
                });
            }
            Ok(())
        }
        TrackerKind::Jira => JiraTrackerConfig::from_tracker_config(config).map(|_| ()),
    }
}
