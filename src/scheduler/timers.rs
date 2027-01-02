//! Timers for the core (design/09 §Timers), outside the region.
//!
//! **Contract (any implementation, including Phase 5's wheel):** a timer is a *hint*,
//! the row is the truth. The core honours a fired entry only if all of these still hold
//! for the row at `idx`:
//! - its generation is `generation` (the row was not freed and reused);
//! - its state matches the kind: `Retry` only in RetryWait, `Deadline` only while
//!   Dispatched or Running (both kinds read `deadline_ms`, so the field alone can't
//!   tell a stale Deadline from a live Retry);
//! - its `attempt` is `attempt` (a new attempt can get the same `due_ms` as the old
//!   one, so the time alone can't tell them apart);
//! - its field for that kind still equals `due_ms`, so a rescheduled timer's old
//!   entry is dropped.
//!
//! Otherwise the entry is dropped. So nothing is ever removed from a `Timers`:
//! cancelling or rescheduling just writes the row, and stale entries die when they
//! fire. Stale entries do make the store grow until then, which is fine for now.
//!
//! Implementations may return entries that share a `due_ms` in any order. Tests assert
//! the *set* fired per call, never the order within one millisecond.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

/// What a timer is for. The kind says which row field holds the truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimerKind {
    /// A task in RetryWait becomes Ready (`TaskRow.deadline_ms` while waiting).
    Retry,
    /// A dispatched attempt runs out of time (`TaskRow.deadline_ms`).
    Deadline,
    /// The attempt's process is gone but no terminal came yet: after this grace it
    /// fails `EXITED_NO_REPORT` (valid while the attempt is in `released_early`).
    ExitGrace,
}

/// One scheduled wake-up for row `idx` (generation `generation`) at `due_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timer {
    pub due_ms: i64,
    pub kind: TimerKind,
    pub idx: u32,
    pub generation: u32,
    /// The task attempt the timer was armed for.
    pub attempt: u64,
}

/// The core's timer store. See the module doc for the lazy-deletion contract.
pub trait Timers {
    /// Adds an entry. Duplicates are allowed; the row decides which one counts.
    fn schedule(&mut self, t: Timer);
    /// The earliest `due_ms`, for the driver's sleep. `None` when empty. It may belong
    /// to a stale entry, so an early wake that fires nothing is expected.
    fn next_due(&self) -> Option<i64>;
    /// Moves up to `max` entries with `due_ms <= now` into `out`, earliest
    /// millisecond first. Order within one millisecond is unspecified.
    fn drain_due(&mut self, now: i64, max: usize, out: &mut Vec<Timer>);
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Phase 2's implementation: a binary min-heap. Phase 5 swaps in the wheel.
#[derive(Debug, Default)]
pub struct HeapTimers {
    heap: BinaryHeap<Reverse<Timer>>,
}

impl HeapTimers {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Timers for HeapTimers {
    fn schedule(&mut self, t: Timer) {
        self.heap.push(Reverse(t));
    }

    fn next_due(&self) -> Option<i64> {
        self.heap.peek().map(|Reverse(t)| t.due_ms)
    }

    fn drain_due(&mut self, now: i64, max: usize, out: &mut Vec<Timer>) {
        for _ in 0..max {
            match self.heap.peek() {
                Some(Reverse(t)) if t.due_ms <= now => {
                    out.push(self.heap.pop().expect("peeked").0);
                }
                _ => return,
            }
        }
    }

    fn len(&self) -> usize {
        self.heap.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn t(due_ms: i64, idx: u32) -> Timer {
        Timer {
            due_ms,
            kind: TimerKind::Retry,
            idx,
            generation: 1,
            attempt: 1,
        }
    }

    fn set(v: &[Timer]) -> BTreeSet<Timer> {
        v.iter().copied().collect()
    }

    #[test]
    fn nothing_fires_early() {
        let mut h = HeapTimers::new();
        h.schedule(t(100, 1));
        let mut out = Vec::new();
        h.drain_due(99, usize::MAX, &mut out);
        assert!(out.is_empty());
        assert_eq!(h.next_due(), Some(100));
        h.drain_due(100, usize::MAX, &mut out);
        assert_eq!(out, [t(100, 1)], "due_ms == now fires");
        assert!(h.is_empty());
        assert_eq!(h.next_due(), None);
    }

    /// Earlier milliseconds come first; within one millisecond only the set is pinned.
    #[test]
    fn drains_by_millisecond_as_sets() {
        let mut h = HeapTimers::new();
        for (due, idx) in [(30, 1), (10, 2), (20, 3), (10, 4), (30, 5), (40, 6)] {
            h.schedule(t(due, idx));
        }
        let mut out = Vec::new();
        h.drain_due(30, usize::MAX, &mut out);
        assert_eq!(set(&out[..2]), set(&[t(10, 2), t(10, 4)]));
        assert_eq!(out[2], t(20, 3));
        assert_eq!(set(&out[3..]), set(&[t(30, 1), t(30, 5)]));
        assert_eq!(h.len(), 1);
        assert_eq!(h.next_due(), Some(40));
    }

    #[test]
    fn max_bounds_one_drain() {
        let mut h = HeapTimers::new();
        for idx in 0..5 {
            h.schedule(t(10, idx));
        }
        let mut out = Vec::new();
        h.drain_due(10, 2, &mut out);
        assert_eq!(out.len(), 2);
        h.drain_due(10, usize::MAX, &mut out);
        assert_eq!(set(&out), (0..5).map(|i| t(10, i)).collect::<BTreeSet<_>>());
    }

    /// Lazy deletion lives in the caller: a rescheduled timer leaves its old entry,
    /// and both fire. The row decides which one counts.
    #[test]
    fn duplicates_are_kept() {
        let mut h = HeapTimers::new();
        h.schedule(t(10, 1));
        h.schedule(t(10, 1));
        h.schedule(t(20, 1));
        let mut out = Vec::new();
        h.drain_due(20, usize::MAX, &mut out);
        assert_eq!(out.len(), 3);
    }
}
