//! Control protocol v2: the transport side of one operator connection.
//!
//! Each operator stream gets its own [`Connection`]. It owns only transport:
//! the Hello handshake and its deadline, per-connection sequence numbers, and
//! dropping a seq it has already forwarded. Everything with meaning (which
//! attempt wins, duplicate terminals, verdicts, when to ack) belongs to the
//! scheduler core, which gets each forwarded message and answers through the
//! connection's reply handle.
//!
//! Reconnect is stateless: the task row is the truth, the stream a hint. A
//! connection keeps nothing a later one needs. The operator resends a terminal
//! until it is acked; a `Cancel` is re-derived from row state on Hello
//! ([`cancel_for`]).
//!
//! Nothing here is wired in yet (phase 3, slice 1).

pub mod proto {
    // Generated code; same as the v1 modules.
    #![allow(clippy::all)]
    tonic::include_proto!("operator_control.v2");
}

use proto::operator_msg::Msg;
use proto::{CancelReason, OperatorMsg, SchedulerMsg, scheduler_msg};

/// The protocol number an operator must send in `Hello`.
pub const PROTOCOL: u32 = 2;

/// How long a new connection may take to say `Hello`.
pub const HELLO_TIMEOUT_MS: i64 = 5_000;

/// The task attempt a connection speaks for, from its `Hello`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TaskKey {
    pub run_id: [u8; 16],
    pub node_id: String,
    pub attempt: u64,
}

/// An operator message for the core, after the transport checks.
#[derive(Debug, Clone, PartialEq)]
pub enum Report {
    Started,
    Succeeded { outputs_json: String },
    Failed(proto::Failed),
}

/// What the connection task does with one incoming message.
#[derive(Debug, Clone, PartialEq)]
pub enum Step {
    /// A valid `Hello`: ask the core about this attempt.
    Bind(TaskKey),
    /// Hand to the core; it acks `seq` through the reply handle if it applies it.
    Forward { seq: u32, report: Report },
    /// A seq this connection already forwarded (a resend after a lost ack).
    Drop,
    /// Close the stream.
    Close(CloseReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloseReason {
    /// No `Hello` within [`HELLO_TIMEOUT_MS`].
    HelloTimeout,
    /// The first message wasn't `Hello`.
    NoHello,
    /// A second `Hello` on the same connection.
    DuplicateHello,
    /// `Hello.protocol` isn't [`PROTOCOL`].
    ProtocolMismatch,
    /// `Hello.run_id` isn't 16 bytes.
    BadRunId,
    /// A message with no body.
    Empty,
    /// A seq that skips ahead (or a first seq other than 1). Acks are
    /// cumulative, so forwarding past a gap would ack messages never delivered.
    SeqGap,
}

/// Transport state of one operator connection.
#[derive(Debug)]
pub struct Connection {
    opened_ms: i64,
    key: Option<TaskKey>,
    /// Highest seq seen; anything at or below it is a resend.
    last_seq: Option<u32>,
}

impl Connection {
    pub fn new(now_ms: i64) -> Self {
        Connection {
            opened_ms: now_ms,
            key: None,
            last_seq: None,
        }
    }

    /// The attempt this connection is bound to, once it has said `Hello`.
    pub fn key(&self) -> Option<&TaskKey> {
        self.key.as_ref()
    }

    /// When the connection must have said `Hello` by.
    pub fn hello_deadline_ms(&self) -> i64 {
        self.opened_ms + HELLO_TIMEOUT_MS
    }

    /// `Some(HelloTimeout)` once the deadline has passed without a `Hello`.
    pub fn check_deadline(&self, now_ms: i64) -> Option<CloseReason> {
        (self.key.is_none() && now_ms >= self.hello_deadline_ms())
            .then_some(CloseReason::HelloTimeout)
    }

    pub fn on_message(&mut self, m: OperatorMsg) -> Step {
        let Some(msg) = m.msg else {
            return Step::Close(CloseReason::Empty);
        };
        // Dedup before anything else: a resent Hello (seq <= last) is dropped,
        // while a second Hello with a fresh seq closes as DuplicateHello.
        // Keep this order.
        let expected = self.last_seq.map_or(1, |last| last.wrapping_add(1));
        if self.last_seq.is_some_and(|last| m.seq <= last) {
            return Step::Drop;
        }
        if m.seq != expected {
            return Step::Close(CloseReason::SeqGap);
        }
        let step = match (msg, &self.key) {
            (Msg::Hello(h), None) => {
                if h.protocol != PROTOCOL {
                    return Step::Close(CloseReason::ProtocolMismatch);
                }
                let Ok(run_id) = <[u8; 16]>::try_from(h.run_id.as_slice()) else {
                    return Step::Close(CloseReason::BadRunId);
                };
                let key = TaskKey {
                    run_id,
                    node_id: h.node_id,
                    attempt: h.attempt,
                };
                self.key = Some(key.clone());
                Step::Bind(key)
            }
            (Msg::Hello(_), Some(_)) => return Step::Close(CloseReason::DuplicateHello),
            (_, None) => return Step::Close(CloseReason::NoHello),
            (Msg::Started(_), Some(_)) => Step::Forward {
                seq: m.seq,
                report: Report::Started,
            },
            (Msg::Succeeded(s), Some(_)) => Step::Forward {
                seq: m.seq,
                report: Report::Succeeded {
                    outputs_json: s.outputs_json,
                },
            },
            (Msg::Failed(f), Some(_)) => Step::Forward {
                seq: m.seq,
                report: Report::Failed(f),
            },
        };
        self.last_seq = Some(m.seq);
        step
    }
}

/// What the core knows about the attempt a `Hello` names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindOutcome {
    /// A live attempt: carry on.
    Live,
    /// The attempt is being cancelled.
    Cancelling { grace_ms: u32 },
    /// No such run, task or attempt (finished, retired, or never existed).
    Unknown,
}

/// The `Cancel` to send after binding, derived from row state alone.
pub fn cancel_for(outcome: BindOutcome) -> Option<SchedulerMsg> {
    let (reason, grace_ms) = match outcome {
        BindOutcome::Live => return None,
        BindOutcome::Cancelling { grace_ms } => (CancelReason::Requested, grace_ms),
        BindOutcome::Unknown => (CancelReason::UnknownTask, 0),
    };
    Some(SchedulerMsg {
        msg: Some(scheduler_msg::Msg::Cancel(proto::Cancel {
            reason: reason as i32,
            grace_ms,
        })),
    })
}

/// `Ack{seq}`.
pub fn ack(seq: u32) -> SchedulerMsg {
    SchedulerMsg {
        msg: Some(scheduler_msg::Msg::Ack(proto::Ack { seq })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const RUN: [u8; 16] = [7; 16];

    fn hello(seq: u32) -> OperatorMsg {
        OperatorMsg {
            seq,
            msg: Some(Msg::Hello(proto::Hello {
                protocol: PROTOCOL,
                run_id: RUN.to_vec(),
                node_id: "a".into(),
                attempt: 1,
            })),
        }
    }

    fn started(seq: u32) -> OperatorMsg {
        OperatorMsg {
            seq,
            msg: Some(Msg::Started(proto::Started {})),
        }
    }

    fn succeeded(seq: u32) -> OperatorMsg {
        OperatorMsg {
            seq,
            msg: Some(Msg::Succeeded(proto::Succeeded {
                outputs_json: "{}".into(),
            })),
        }
    }

    fn key() -> TaskKey {
        TaskKey {
            run_id: RUN,
            node_id: "a".into(),
            attempt: 1,
        }
    }

    /// A fake core: applies each forwarded report and acks it.
    #[derive(Default)]
    struct FakeCore {
        applied: Vec<Report>,
        acks: Vec<SchedulerMsg>,
    }

    impl FakeCore {
        fn feed(&mut self, conn: &mut Connection, m: OperatorMsg) -> Step {
            let step = conn.on_message(m);
            if let Step::Forward { seq, report } = &step {
                self.applied.push(report.clone());
                self.acks.push(ack(*seq));
            }
            step
        }
    }

    /// Livia 001 / slice 1 test 1: the ack for seq N is lost and the operator
    /// resends N on the same connection. It's dropped, never applied twice.
    #[test]
    fn a_resent_seq_is_dropped_not_applied_twice() {
        let mut core = FakeCore::default();
        let mut c = Connection::new(0);
        assert_eq!(core.feed(&mut c, hello(1)), Step::Bind(key()));
        assert!(matches!(
            core.feed(&mut c, started(2)),
            Step::Forward { seq: 2, .. }
        ));
        assert!(matches!(
            core.feed(&mut c, succeeded(3)),
            Step::Forward { seq: 3, .. }
        ));
        // Ack 3 lost; the operator resends it, and an older seq turns up too.
        assert_eq!(core.feed(&mut c, succeeded(3)), Step::Drop);
        assert_eq!(core.feed(&mut c, started(2)), Step::Drop);
        assert_eq!(core.feed(&mut c, hello(1)), Step::Drop);
        let successes = core
            .applied
            .iter()
            .filter(|r| matches!(r, Report::Succeeded { .. }))
            .count();
        assert_eq!(successes, 1);
        assert_eq!(core.acks, vec![ack(2), ack(3)]);
    }

    /// A new connection starts its seqs over; nothing carries across.
    #[test]
    fn a_new_connection_starts_over() {
        let mut core = FakeCore::default();
        let mut first = Connection::new(0);
        core.feed(&mut first, hello(1));
        core.feed(&mut first, succeeded(2));
        let mut second = Connection::new(10);
        assert_eq!(core.feed(&mut second, hello(1)), Step::Bind(key()));
        // The transport forwards it; deduplicating the terminal is the core's job.
        assert!(matches!(
            core.feed(&mut second, succeeded(2)),
            Step::Forward { seq: 2, .. }
        ));
    }

    /// Slice 1 test 5: no Hello within 5 s closes the connection.
    #[test]
    fn hello_timeout() {
        let c = Connection::new(1_000);
        assert_eq!(c.hello_deadline_ms(), 6_000);
        assert_eq!(c.check_deadline(5_999), None);
        assert_eq!(c.check_deadline(6_000), Some(CloseReason::HelloTimeout));
        let mut bound = Connection::new(1_000);
        bound.on_message(hello(1));
        assert_eq!(bound.check_deadline(1_000_000), None);
    }

    /// Slice 1 test 6: a Hello for an unknown run gets Cancel{UNKNOWN_TASK};
    /// a cancelling one gets Cancel{REQUESTED} with its grace; a live one nothing.
    #[test]
    fn cancel_is_derived_from_row_state_on_hello() {
        let rows: HashMap<TaskKey, BindOutcome> = [
            (key(), BindOutcome::Live),
            (
                TaskKey {
                    attempt: 2,
                    ..key()
                },
                BindOutcome::Cancelling { grace_ms: 10_000 },
            ),
        ]
        .into();
        let lookup = |k: &TaskKey| rows.get(k).copied().unwrap_or(BindOutcome::Unknown);
        let cancel = |reason: CancelReason, grace_ms| SchedulerMsg {
            msg: Some(scheduler_msg::Msg::Cancel(proto::Cancel {
                reason: reason as i32,
                grace_ms,
            })),
        };
        assert_eq!(cancel_for(lookup(&key())), None);
        assert_eq!(
            cancel_for(lookup(&TaskKey {
                attempt: 2,
                ..key()
            })),
            Some(cancel(CancelReason::Requested, 10_000))
        );
        assert_eq!(
            cancel_for(lookup(&TaskKey {
                run_id: [9; 16],
                ..key()
            })),
            Some(cancel(CancelReason::UnknownTask, 0))
        );
    }

    /// Livia 005: acks are cumulative, so a skipped seq closes the stream
    /// instead of forwarding past messages never delivered.
    #[test]
    fn a_seq_gap_closes_the_stream() {
        let mut c = Connection::new(0);
        c.on_message(hello(1));
        assert!(matches!(c.on_message(started(2)), Step::Forward { .. }));
        assert_eq!(c.on_message(succeeded(5)), Step::Close(CloseReason::SeqGap));

        let mut c = Connection::new(0);
        assert_eq!(c.on_message(hello(2)), Step::Close(CloseReason::SeqGap));
        let mut c = Connection::new(0);
        assert_eq!(c.on_message(hello(0)), Step::Close(CloseReason::SeqGap));
    }

    #[test]
    fn handshake_errors_close_the_stream() {
        let mut c = Connection::new(0);
        assert_eq!(c.on_message(started(1)), Step::Close(CloseReason::NoHello));

        let mut c = Connection::new(0);
        let mut h = hello(1);
        if let Some(Msg::Hello(x)) = &mut h.msg {
            x.protocol = 1;
        }
        assert_eq!(c.on_message(h), Step::Close(CloseReason::ProtocolMismatch));

        let mut c = Connection::new(0);
        let mut h = hello(1);
        if let Some(Msg::Hello(x)) = &mut h.msg {
            x.run_id = vec![1, 2, 3];
        }
        assert_eq!(c.on_message(h), Step::Close(CloseReason::BadRunId));

        let mut c = Connection::new(0);
        c.on_message(hello(1));
        assert_eq!(
            c.on_message(hello(2)),
            Step::Close(CloseReason::DuplicateHello)
        );

        let mut c = Connection::new(0);
        let empty = OperatorMsg { seq: 1, msg: None };
        assert_eq!(c.on_message(empty), Step::Close(CloseReason::Empty));
    }
}
