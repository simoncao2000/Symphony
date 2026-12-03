#![forbid(unsafe_code)]

//! Tracker adapters for Symphony.
//!
//! Phase 1 ships `LocalTracker` backed by local tracker tables inside the shared
//! project SQLite database.

pub mod local;

pub use local::{
    CreateTaskInput, CreateTaskOutcome, LOCAL_TRACKER_ID, LocalTracker, LocalTrackerHook,
    compute_local_dispatchability,
};
pub use symphony_core::domain::{Issue, IssueBlocker, TaskId, TrackerId};
pub use symphony_core::workflow::TrackerKind;

/// Returns the tracker kind supported by this crate in Phase 1.
pub const fn phase1_tracker_kind() -> TrackerKind {
    TrackerKind::Local
}
