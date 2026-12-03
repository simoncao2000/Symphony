use chrono::{DateTime, Duration as ChronoDuration, Utc};
use tokio::time::Instant;

/// Abstraction over wall-clock UTC time and monotonic Tokio time so scheduler
/// timers and durable timestamps remain strictly aligned under `tokio::time::pause()`.
pub trait Clock: Send + Sync {
    fn now_utc(&self) -> DateTime<Utc>;
    fn now_instant(&self) -> Instant;
}

/// Real system clock for production runs.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn now_instant(&self) -> Instant {
        Instant::now()
    }
}

/// Deterministic clock anchored to a `(DateTime<Utc>, tokio::time::Instant)` pair.
///
/// Advancing Tokio's paused clock advances `now_utc()` by the exact same delta,
/// keeping durable SQLite timestamps (`retry_due_at`, `updated_at`) synchronized
/// with Tokio timers across single runs and simulated service restarts.
#[derive(Debug, Clone, Copy)]
pub struct TokioAnchoredClock {
    anchor_utc: DateTime<Utc>,
    anchor_instant: Instant,
}

impl TokioAnchoredClock {
    pub fn new(anchor_utc: DateTime<Utc>) -> Self {
        Self {
            anchor_utc,
            anchor_instant: Instant::now(),
        }
    }

    pub fn from_now() -> Self {
        Self::new(Utc::now())
    }

    pub fn anchor_utc(&self) -> DateTime<Utc> {
        self.anchor_utc
    }
}

impl Clock for TokioAnchoredClock {
    fn now_utc(&self) -> DateTime<Utc> {
        let elapsed = Instant::now().saturating_duration_since(self.anchor_instant);
        let delta = ChronoDuration::from_std(elapsed).unwrap_or(ChronoDuration::MAX);
        self.anchor_utc + delta
    }

    fn now_instant(&self) -> Instant {
        Instant::now()
    }
}
