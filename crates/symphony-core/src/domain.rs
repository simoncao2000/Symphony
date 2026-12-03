use std::fmt;
use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TaskId(String);

impl TaskId {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        if value.trim().is_empty() {
            None
        } else {
            Some(Self(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TrackerId(String);

impl TrackerId {
    pub fn new(value: impl Into<String>) -> Option<Self> {
        let value = value.into();
        if value.trim().is_empty() {
            None
        } else {
            Some(Self(value))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TrackerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// SHA-256 hex digest of the effective raw workflow file bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WorkflowDigest(String);

impl WorkflowDigest {
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let hash = Sha256::digest(bytes);
        let mut hex = String::with_capacity(hash.len() * 2);
        for byte in hash {
            use fmt::Write as _;
            let _ = write!(&mut hex, "{byte:02x}");
        }
        Self(hex)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkflowDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Attempt number passed to prompt rendering.
///
/// `First` renders as Liquid `null`/`nil`. `Retry(n)` is guaranteed positive (`>= 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Attempt {
    First,
    Retry(NonZeroU32),
}

impl Attempt {
    pub const fn first() -> Self {
        Self::First
    }

    pub fn retry(attempt: u32) -> Option<Self> {
        NonZeroU32::new(attempt).map(Self::Retry)
    }

    pub const fn from_non_zero(attempt: NonZeroU32) -> Self {
        Self::Retry(attempt)
    }

    pub const fn number(self) -> Option<u32> {
        match self {
            Self::First => None,
            Self::Retry(n) => Some(n.get()),
        }
    }

    pub const fn is_retry(self) -> bool {
        matches!(self, Self::Retry(_))
    }
}

impl fmt::Display for Attempt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::First => f.write_str("first"),
            Self::Retry(n) => write!(f, "retry #{n}"),
        }
    }
}

/// Nested blocker reference exposed on `issue.blockers` during prompt rendering.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueBlocker {
    pub id: String,
    pub identifier: String,
    pub state: String,
    pub title: Option<String>,
}

/// Domain prompt input passed as `issue` to the workflow Liquid template.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Issue {
    pub id: String,
    pub identifier: String,
    pub title: String,
    pub description: Option<String>,
    pub state: String,
    pub priority: Option<u8>,
    pub labels: Vec<String>,
    pub blockers: Vec<IssueBlocker>,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
}

impl Issue {
    /// Deterministic example issue with nested labels and blockers used by `preflight` and tests.
    pub fn preflight_example() -> Self {
        Self {
            id: "task-0001".to_owned(),
            identifier: "SYM-1".to_owned(),
            title: "Verify workflow template rendering".to_owned(),
            description: Some(
                "Deterministic example issue for configuration-only preflight.".to_owned(),
            ),
            state: "Open".to_owned(),
            priority: Some(2),
            labels: vec!["phase-1".to_owned(), "preflight".to_owned()],
            blockers: vec![IssueBlocker {
                id: "task-0000".to_owned(),
                identifier: "SYM-0".to_owned(),
                state: "Done".to_owned(),
                title: Some("Bootstrap repository".to_owned()),
            }],
            created_at: Some("2026-12-03T00:00:00Z".to_owned()),
            updated_at: Some("2026-12-03T00:05:00Z".to_owned()),
        }
    }
}
