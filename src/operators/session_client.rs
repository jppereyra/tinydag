//! Control protocol v2, operator side: the pure state behind the client.
//!
//! No I/O here. The stream task (next commit) feeds this state and sends what it
//! returns. Three pieces, one per slice 2 rule:
//! - [`Outbox`]: per-connection seqs, the un-acked resend buffer and its cap
//!   (Livia 036.1: hitting the cap is an exit, never a silent drop);
//! - [`Reconnect`]: backoff under a *total* deadline of `orphan_timeout`,
//!   measured from the first disconnect (036.2);
//! - [`reaction`]: what the operator does with each `CancelReason` (006/028).
// Wired into `run_operator` in the next commit of slice 2a.
#![allow(dead_code)]

use std::collections::VecDeque;

use prost::Message;

use crate::session::proto::{self, CancelReason, OperatorMsg, operator_msg::Msg};

/// Exit codes for ends the operator chooses itself. All non-zero, so the
/// executor never reads them as task success.
pub const EXIT_PROTOCOL: i32 = 3;
/// A newer connection owns the attempt; this process stood down (036.3).
pub const EXIT_SUPERSEDED: i32 = 4;
/// Gave up: reconnect deadline passed, or the resend buffer filled.
pub const EXIT_GAVE_UP: i32 = 5;

/// Max un-acked messages kept for resend, and their max encoded size.
pub const RESEND_CAP_MSGS: usize = 64;
pub const RESEND_CAP_BYTES: usize = 1 << 20;

#[derive(Debug, PartialEq, Eq)]
pub struct Full;

#[derive(Debug)]
struct Entry {
    msg: Msg,
    len: usize,
    /// Its seq on the current connection; `None` while disconnected.
    seq: Option<u32>,
}

/// Seqs, the un-acked buffer, and resend after reconnect.
#[derive(Debug)]
pub struct Outbox {
    entries: VecDeque<Entry>,
    bytes: usize,
    next_seq: u32,
    connected: bool,
    cap_msgs: usize,
    cap_bytes: usize,
}

impl Outbox {
    pub fn new() -> Self {
        Self::with_caps(RESEND_CAP_MSGS, RESEND_CAP_BYTES)
    }

    pub fn with_caps(cap_msgs: usize, cap_bytes: usize) -> Self {
        Outbox {
            entries: VecDeque::new(),
            bytes: 0,
            next_seq: 1,
            connected: false,
            cap_msgs,
            cap_bytes,
        }
    }

    fn stamp(&mut self, msg: Msg) -> OperatorMsg {
        let seq = self.next_seq;
        self.next_seq += 1;
        OperatorMsg {
            seq,
            msg: Some(msg),
        }
    }

    /// A new connection: `Hello` as seq 1, then every un-acked message in order.
    pub fn connect(&mut self, hello: proto::Hello) -> Vec<OperatorMsg> {
        self.next_seq = 1;
        self.connected = true;
        let mut out = vec![self.stamp(Msg::Hello(hello))];
        let mut seq = self.next_seq;
        for e in &mut self.entries {
            e.seq = Some(seq);
            out.push(OperatorMsg {
                seq,
                msg: Some(e.msg.clone()),
            });
            seq += 1;
        }
        self.next_seq = seq;
        out
    }

    /// The stream ended. Seqs are per connection, so they're forgotten.
    pub fn disconnect(&mut self) {
        self.connected = false;
        for e in &mut self.entries {
            e.seq = None;
        }
    }

    /// Queue a report. While connected it comes back stamped, ready to send.
    /// `Err(Full)` when the resend buffer is at its cap: the caller exits.
    pub fn push(&mut self, msg: Msg) -> Result<Option<OperatorMsg>, Full> {
        let len = OperatorMsg {
            seq: 0,
            msg: Some(msg.clone()),
        }
        .encoded_len();
        if self.entries.len() >= self.cap_msgs || self.bytes + len > self.cap_bytes {
            return Err(Full);
        }
        self.bytes += len;
        if !self.connected {
            self.entries.push_back(Entry {
                msg,
                len,
                seq: None,
            });
            return Ok(None);
        }
        let m = self.stamp(msg.clone());
        self.entries.push_back(Entry {
            msg,
            len,
            seq: Some(m.seq),
        });
        Ok(Some(m))
    }

    /// Cumulative ack on the current connection: drop everything up to `seq`.
    pub fn on_ack(&mut self, seq: u32) {
        while let Some(e) = self.entries.front() {
            match e.seq {
                Some(s) if s <= seq => {
                    self.bytes -= e.len;
                    self.entries.pop_front();
                }
                _ => break,
            }
        }
    }

    /// Nothing left to resend: safe to exit after a terminal.
    pub fn is_drained(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for Outbox {
    fn default() -> Self {
        Self::new()
    }
}

/// Reconnect backoff under a total deadline.
#[derive(Debug)]
pub struct Reconnect {
    orphan_timeout_ms: i64,
    down_since_ms: Option<i64>,
    attempt: u32,
}

const BACKOFF_BASE_MS: i64 = 100;
const BACKOFF_MAX_MS: i64 = 5_000;

impl Reconnect {
    pub fn new(orphan_timeout_ms: i64) -> Self {
        Reconnect {
            orphan_timeout_ms,
            down_since_ms: None,
            attempt: 0,
        }
    }

    /// How long to wait before the next attempt, or `None` to give up: the
    /// total time since the first disconnect has reached `orphan_timeout`.
    pub fn next_delay_ms(&mut self, now_ms: i64) -> Option<i64> {
        let since = *self.down_since_ms.get_or_insert(now_ms);
        let left = self.orphan_timeout_ms - (now_ms - since);
        if left <= 0 {
            return None;
        }
        let step = BACKOFF_BASE_MS.saturating_mul(1 << self.attempt.min(16));
        self.attempt += 1;
        Some(step.min(BACKOFF_MAX_MS).min(left))
    }

    /// A connection said Hello and got going again: the clock resets.
    pub fn connected(&mut self) {
        self.down_since_ms = None;
        self.attempt = 0;
    }
}

/// What the operator does with a `Cancel` from the scheduler.
#[derive(Debug, PartialEq, Eq)]
pub enum Reaction {
    /// Stop the task (SIGTERM its group, SIGKILL after `grace_ms`) and report
    /// `Failed{CANCELLED}`.
    CancelTask { grace_ms: u32 },
    /// Kill the task's process group and exit with `code` without reporting.
    Exit { code: i32, why: &'static str },
    /// Drop this stream and connect again.
    Reconnect,
}

pub fn reaction(c: &proto::Cancel) -> Reaction {
    match CancelReason::try_from(c.reason) {
        Ok(CancelReason::Requested) => Reaction::CancelTask {
            grace_ms: c.grace_ms,
        },
        Ok(CancelReason::UnknownTask) => Reaction::Exit {
            code: EXIT_PROTOCOL,
            why: "scheduler has no live task for this attempt",
        },
        Ok(CancelReason::Superseded) => Reaction::Exit {
            code: EXIT_SUPERSEDED,
            why: "superseded by a newer connection",
        },
        Ok(CancelReason::ProtocolMismatch) => Reaction::Exit {
            code: EXIT_PROTOCOL,
            why: "protocol mismatch",
        },
        Ok(CancelReason::BadHello) => Reaction::Exit {
            code: EXIT_PROTOCOL,
            why: "bad hello",
        },
        // STREAM_ERROR, and anything unknown: a lost or odd reason costs a
        // reconnect, never a wrong exit (see the proto).
        _ => Reaction::Reconnect,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello() -> proto::Hello {
        proto::Hello {
            protocol: 2,
            run_id: vec![7; 16],
            node_id: "a".into(),
            attempt: 1,
        }
    }

    fn started() -> Msg {
        Msg::Started(proto::Started {})
    }

    fn succeeded(out: &str) -> Msg {
        Msg::Succeeded(proto::Succeeded {
            outputs_json: out.into(),
        })
    }

    fn seqs(v: &[OperatorMsg]) -> Vec<u32> {
        v.iter().map(|m| m.seq).collect()
    }

    #[test]
    fn hello_is_seq_one_then_reports_count_up() {
        let mut o = Outbox::new();
        assert_eq!(seqs(&o.connect(hello())), vec![1]);
        assert_eq!(o.push(started()).unwrap().unwrap().seq, 2);
        assert_eq!(o.push(succeeded("{}")).unwrap().unwrap().seq, 3);
    }

    /// Un-acked reports are resent in order after a reconnect, renumbered from 2.
    #[test]
    fn reconnect_resends_unacked_in_order() {
        let mut o = Outbox::new();
        o.connect(hello());
        o.push(started()).unwrap();
        o.push(succeeded("{\"x\":1}")).unwrap();
        o.disconnect();
        let again = o.connect(hello());
        assert_eq!(seqs(&again), vec![1, 2, 3]);
        assert!(matches!(again[1].msg, Some(Msg::Started(_))));
        assert!(matches!(again[2].msg, Some(Msg::Succeeded(_))));
    }

    /// Acks are cumulative and per connection.
    #[test]
    fn acks_drop_up_to_seq() {
        let mut o = Outbox::new();
        o.connect(hello());
        o.push(started()).unwrap();
        o.push(succeeded("{}")).unwrap();
        o.on_ack(2);
        assert!(!o.is_drained());
        o.on_ack(3);
        assert!(o.is_drained());
    }

    /// Reports made while disconnected wait, then go out after Hello.
    #[test]
    fn reports_while_down_wait_for_the_next_connection() {
        let mut o = Outbox::new();
        assert_eq!(o.push(started()), Ok(None));
        assert_eq!(seqs(&o.connect(hello())), vec![1, 2]);
    }

    /// An ack from a dead connection can't drop entries renumbered since.
    #[test]
    fn nothing_is_acked_while_disconnected() {
        let mut o = Outbox::new();
        o.connect(hello());
        o.push(started()).unwrap();
        o.disconnect();
        o.on_ack(10);
        assert!(!o.is_drained());
    }

    /// Livia 036.1: at the cap, push fails (the caller exits); nothing is dropped.
    #[test]
    fn the_resend_buffer_is_capped_by_count_and_bytes() {
        let mut o = Outbox::with_caps(2, 1 << 20);
        o.push(started()).unwrap();
        o.push(started()).unwrap();
        assert_eq!(o.push(started()), Err(Full));
        let mut o = Outbox::with_caps(64, 32);
        assert_eq!(o.push(succeeded(&"x".repeat(64))), Err(Full));
        assert_eq!(seqs(&o.connect(hello())), vec![1]);
        // Acks free room again.
        let mut o = Outbox::with_caps(1, 1 << 20);
        o.connect(hello());
        o.push(started()).unwrap();
        o.on_ack(2);
        assert!(o.push(succeeded("{}")).is_ok());
    }

    /// Livia 036.2: the deadline is total, from the first disconnect; delays
    /// grow but never overshoot what's left; a connection resets it.
    #[test]
    fn reconnect_gives_up_after_orphan_timeout_in_total() {
        let mut r = Reconnect::new(1_000);
        assert_eq!(r.next_delay_ms(0), Some(100));
        assert_eq!(r.next_delay_ms(100), Some(200));
        assert_eq!(r.next_delay_ms(300), Some(400));
        assert_eq!(r.next_delay_ms(700), Some(300)); // capped by what's left
        assert_eq!(r.next_delay_ms(1_000), None);
        r.connected();
        assert_eq!(r.next_delay_ms(5_000), Some(100));
    }

    #[test]
    fn close_reasons_map_to_exit_or_reconnect() {
        let c = |r: CancelReason| {
            reaction(&proto::Cancel {
                reason: r as i32,
                grace_ms: 250,
            })
        };
        assert_eq!(
            c(CancelReason::Requested),
            Reaction::CancelTask { grace_ms: 250 }
        );
        for (r, code) in [
            (CancelReason::ProtocolMismatch, EXIT_PROTOCOL),
            (CancelReason::BadHello, EXIT_PROTOCOL),
            (CancelReason::UnknownTask, EXIT_PROTOCOL),
            (CancelReason::Superseded, EXIT_SUPERSEDED),
        ] {
            assert!(
                matches!(c(r), Reaction::Exit { code: x, .. } if x == code),
                "{r:?}"
            );
        }
        assert_eq!(c(CancelReason::StreamError), Reaction::Reconnect);
        assert_eq!(c(CancelReason::Unspecified), Reaction::Reconnect);
        for code in [EXIT_PROTOCOL, EXIT_SUPERSEDED, EXIT_GAVE_UP] {
            assert_ne!(code, 0);
        }
    }
}
