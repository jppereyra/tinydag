//! Run and task transitions, broadcast to anyone who subscribes.
//!
//! The channel is bounded and the driver never waits on it: a subscriber that
//! falls behind loses the oldest events and its next `recv` returns
//! `RecvError::Lagged(n)` with how many it missed. With no subscribers, events
//! are simply dropped. When the scheduler stops, every receiver drains what
//! is buffered and then gets `RecvError::Closed`.

use super::core::{Effect, RunOutcome};

/// Events kept for a slow subscriber before the oldest are dropped.
pub const CAPACITY: usize = 1024;

/// A run's id. `Display` gives 32 lowercase hex digits, as in
/// `RunContext::run_id`; `Scheduler::cancel` takes it back.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RunId(pub(crate) [u8; 16]);

impl RunId {
    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl std::fmt::Display for RunId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}

/// One transition. `node` is the index into the `nodes` of the DAG version the
/// run was started with (a later re-registration doesn't change it).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    RunQueued {
        run_id: RunId,
    },
    RunStarted {
        run_id: RunId,
    },
    RunFinished {
        run_id: RunId,
        outcome: RunOutcome,
    },
    TaskDispatched {
        run_id: RunId,
        node: u16,
        attempt: u64,
    },
    TaskSucceeded {
        run_id: RunId,
        node: u16,
        attempt: u64,
    },
    /// `code` is the core's error code (see `core::error_code`).
    TaskFailed {
        run_id: RunId,
        node: u16,
        attempt: u64,
        code: u8,
    },
    /// The attempt was told to stop; it still reports before its slot frees.
    TaskCancelRequested {
        run_id: RunId,
        node: u16,
        attempt: u64,
    },
}

impl Event {
    /// The event for an effect, if it is one subscribers see.
    pub(crate) fn from_effect(e: &Effect) -> Option<Event> {
        Some(match *e {
            Effect::RunQueued { run_id, .. } => Event::RunQueued {
                run_id: RunId(run_id),
            },
            Effect::RunStarted { run_id, .. } => Event::RunStarted {
                run_id: RunId(run_id),
            },
            Effect::RunFinished { run_id, outcome } => Event::RunFinished {
                run_id: RunId(run_id),
                outcome,
            },
            Effect::Dispatch {
                run_id,
                node,
                attempt,
                ..
            } => Event::TaskDispatched {
                run_id: RunId(run_id),
                node,
                attempt,
            },
            Effect::Cancel {
                run_id,
                node,
                attempt,
                ..
            } => Event::TaskCancelRequested {
                run_id: RunId(run_id),
                node,
                attempt,
            },
            Effect::TaskSucceeded {
                run_id,
                node,
                attempt,
            } => Event::TaskSucceeded {
                run_id: RunId(run_id),
                node,
                attempt,
            },
            Effect::TaskFailed {
                run_id,
                node,
                attempt,
                error,
            } => Event::TaskFailed {
                run_id: RunId(run_id),
                node,
                attempt,
                code: error,
            },
            Effect::Registered { .. } => return None,
        })
    }
}
