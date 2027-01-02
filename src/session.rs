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

// ---------------------------------------------------------------------------
// The tonic service (slice 1c)
// ---------------------------------------------------------------------------

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{Notify, mpsc};

use crate::scheduler::driver::SessionMsg;

/// Outbound messages one connection may queue. The scheduler only ever sends
/// cumulative Acks and at most one Cancel per connection, so a full queue means
/// the client stopped reading (Sibilla 030): the stream is closed, never waited on.
pub const OUTBOUND_CAP: usize = 16;

/// Largest inbound message accepted (tonic's default, set explicitly so an
/// operator can't push a huge `outputs_json` into scheduler memory).
pub const MAX_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// How a connection's messages reach the scheduler. The driver never waits on
/// a connection: [`Reply::send`] is `try_send`, and a full queue closes the stream.
#[derive(Clone, Debug)]
pub struct Reply {
    tx: mpsc::Sender<SchedulerMsg>,
    overflow: Arc<Notify>,
}

impl Reply {
    /// A reply handle and its receiving end, with room for `cap` messages.
    pub fn channel(cap: usize) -> (Reply, mpsc::Receiver<SchedulerMsg>) {
        let (tx, rx) = mpsc::channel(cap);
        let overflow = Arc::new(Notify::new());
        (Reply { tx, overflow }, rx)
    }

    /// Queues `m` without waiting. A full queue marks the connection for closing.
    pub fn send(&self, m: SchedulerMsg) {
        if let Err(mpsc::error::TrySendError::Full(_)) = self.tx.try_send(m) {
            self.overflow.notify_one();
        }
    }
}

/// Where connections hand their messages (the driver, or a fake in tests).
pub trait SessionSink: Send + Sync + 'static {
    fn send(&self, msg: SessionMsg);
}

/// Sends `Closed` for the connection's bound attempt when dropped: on EOF,
/// error, a close, the task being aborted or panicking. The only place `Closed`
/// is ever sent (Livia 029, Sibilla 030), so "every stream end" is structural.
struct ClosedGuard {
    sink: Arc<dyn SessionSink>,
    conn: u64,
    key: Option<TaskKey>,
}

impl Drop for ClosedGuard {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.sink.send(SessionMsg::Closed {
                key,
                conn: self.conn,
            });
        }
    }
}

fn cancel_msg(reason: CancelReason) -> SchedulerMsg {
    SchedulerMsg {
        msg: Some(scheduler_msg::Msg::Cancel(proto::Cancel {
            reason: reason as i32,
            grace_ms: 0,
        })),
    }
}

/// The `Cancel` reason sent before closing, which tells the operator whether to
/// exit (can't be fixed by retrying) or reconnect.
pub fn close_reason(r: CloseReason) -> CancelReason {
    match r {
        CloseReason::ProtocolMismatch => CancelReason::ProtocolMismatch,
        CloseReason::BadRunId | CloseReason::DuplicateHello => CancelReason::BadHello,
        CloseReason::HelloTimeout
        | CloseReason::NoHello
        | CloseReason::Empty
        | CloseReason::SeqGap => CancelReason::StreamError,
    }
}

/// `OperatorControl` v2. Loopback for now: any local process can connect, so the
/// Hello key (16 random `run_id` bytes) is the capability until the UDS endpoint
/// (0600, slice 4). Never log a full `run_id` from a rejected Hello.
pub struct Service {
    sink: Arc<dyn SessionSink>,
    next_conn: AtomicU64,
    hello_timeout: Duration,
}

impl Service {
    pub fn new(sink: Arc<dyn SessionSink>) -> Self {
        Service {
            sink,
            next_conn: AtomicU64::new(1),
            hello_timeout: Duration::from_millis(HELLO_TIMEOUT_MS as u64),
        }
    }

    /// Shorter Hello deadline (tests).
    pub fn with_hello_timeout(mut self, d: Duration) -> Self {
        self.hello_timeout = d;
        self
    }

    /// The tonic service, with the inbound size cap set.
    pub fn into_server(self) -> proto::operator_control_server::OperatorControlServer<Self> {
        proto::operator_control_server::OperatorControlServer::new(self)
            .max_decoding_message_size(MAX_MESSAGE_BYTES)
    }
}

type Outbound = mpsc::Sender<Result<SchedulerMsg, tonic::Status>>;

/// One connection, start to end. Returns when the stream ends or is closed.
async fn run_connection(
    mut inbound: tonic::Streaming<OperatorMsg>,
    out: Outbound,
    sink: Arc<dyn SessionSink>,
    conn: u64,
    hello_timeout: Duration,
) {
    let mut guard = ClosedGuard {
        sink: Arc::clone(&sink),
        conn,
        key: None,
    };
    let (reply, mut replies) = Reply::channel(OUTBOUND_CAP);
    let overflow = Arc::clone(&reply.overflow);
    let mut c = Connection::new(0);
    let deadline = tokio::time::sleep(hello_timeout);
    tokio::pin!(deadline);
    let close = |out: &Outbound, r: CancelReason| {
        // Best effort: on a full or gone stream the reason is lost (see proto).
        let _ = out.try_send(Ok(cancel_msg(r)));
    };
    loop {
        tokio::select! {
            biased;
            () = overflow.notified() => {
                close(&out, CancelReason::StreamError);
                return;
            }
            Some(m) = replies.recv() => {
                if out.try_send(Ok(m)).is_err() {
                    return; // the client stopped reading, or is gone
                }
            }
            () = &mut deadline, if c.key().is_none() => {
                close(&out, close_reason(CloseReason::HelloTimeout));
                return;
            }
            msg = inbound.message() => {
                let Ok(Some(m)) = msg else {
                    return; // EOF, a transport error, or an oversize message
                };
                match c.on_message(m) {
                    Step::Bind(key) => {
                        guard.key = Some(key.clone());
                        sink.send(SessionMsg::Hello { key, conn, reply: reply.clone() });
                    }
                    Step::Forward { seq, report } => {
                        let key = c.key().expect("forwarded after Hello").clone();
                        sink.send(SessionMsg::Report { key, seq, report, reply: reply.clone() });
                    }
                    Step::Drop => {}
                    Step::Close(r) => {
                        close(&out, close_reason(r));
                        return;
                    }
                }
            }
        }
    }
}

#[tonic::async_trait]
impl proto::operator_control_server::OperatorControl for Service {
    type SessionStream =
        tokio_stream::wrappers::ReceiverStream<Result<SchedulerMsg, tonic::Status>>;

    async fn session(
        &self,
        req: tonic::Request<tonic::Streaming<OperatorMsg>>,
    ) -> Result<tonic::Response<Self::SessionStream>, tonic::Status> {
        let (out, rx) = mpsc::channel(OUTBOUND_CAP);
        let conn = self.next_conn.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(run_connection(
            req.into_inner(),
            out,
            Arc::clone(&self.sink),
            conn,
            self.hello_timeout,
        ));
        Ok(tonic::Response::new(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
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

    // --- slice 1c: the service over a real loopback tonic channel ---

    #[derive(Default)]
    struct Sink {
        log: std::sync::Mutex<Vec<&'static str>>,
        ack: bool,
    }

    impl SessionSink for Sink {
        fn send(&self, msg: SessionMsg) {
            let kind = match &msg {
                SessionMsg::Hello { .. } => "hello",
                SessionMsg::Report { .. } => "report",
                SessionMsg::Closed { .. } => "closed",
            };
            self.log.lock().unwrap().push(kind);
            if let SessionMsg::Report { seq, reply, .. } = msg
                && self.ack
            {
                reply.send(ack(seq));
            }
        }
    }

    impl Sink {
        fn count(&self, kind: &str) -> usize {
            self.log
                .lock()
                .unwrap()
                .iter()
                .filter(|k| **k == kind)
                .count()
        }
    }

    async fn serve(sink: Arc<Sink>, hello_timeout: Duration) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = Service::new(sink)
            .with_hello_timeout(hello_timeout)
            .into_server();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        format!("http://{addr}")
    }

    type Client = proto::operator_control_client::OperatorControlClient<tonic::transport::Channel>;

    /// Opens a stream; returns the sender for operator messages and the replies.
    async fn open(url: &str) -> (mpsc::Sender<OperatorMsg>, tonic::Streaming<SchedulerMsg>) {
        let mut client = Client::connect(url.to_string()).await.unwrap();
        let (tx, rx) = mpsc::channel(256);
        let replies = client
            .session(tokio_stream::wrappers::ReceiverStream::new(rx))
            .await
            .unwrap()
            .into_inner();
        (tx, replies)
    }

    async fn until(sink: &Sink, kind: &str, n: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while sink.count(kind) < n {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("never saw {n} {kind}"));
    }

    fn reason_of(m: &SchedulerMsg) -> Option<CancelReason> {
        match &m.msg {
            Some(scheduler_msg::Msg::Cancel(c)) => CancelReason::try_from(c.reason).ok(),
            _ => None,
        }
    }

    /// Hello, a report, its Ack end to end; the client hanging up sends Closed.
    #[tokio::test]
    async fn a_session_round_trip_and_closed_on_hang_up() {
        let sink = Arc::new(Sink {
            ack: true,
            ..Default::default()
        });
        let url = serve(sink.clone(), Duration::from_secs(5)).await;
        let (tx, mut replies) = open(&url).await;
        tx.send(hello(1)).await.unwrap();
        tx.send(started(2)).await.unwrap();
        assert_eq!(replies.message().await.unwrap(), Some(ack(2)));
        drop(tx);
        until(&sink, "closed", 1).await;
        assert_eq!((sink.count("hello"), sink.count("report")), (1, 1));
    }

    /// A seq gap: a final Cancel{STREAM_ERROR}, the stream ends, Closed is sent.
    #[tokio::test]
    async fn a_seq_gap_sends_a_reason_then_closes() {
        let sink = Arc::new(Sink::default());
        let url = serve(sink.clone(), Duration::from_secs(5)).await;
        let (tx, mut replies) = open(&url).await;
        tx.send(hello(1)).await.unwrap();
        tx.send(succeeded(5)).await.unwrap();
        let m = replies.message().await.unwrap().expect("a reason");
        assert_eq!(reason_of(&m), Some(CancelReason::StreamError));
        assert!(
            matches!(replies.message().await, Ok(None) | Err(_)),
            "stream ended"
        );
        until(&sink, "closed", 1).await;
        assert_eq!(sink.count("report"), 0);
    }

    /// No Hello within the deadline: a reason, then the stream ends. Nothing was
    /// bound, so no Closed.
    #[tokio::test]
    async fn the_hello_deadline_closes_the_stream() {
        let sink = Arc::new(Sink::default());
        let url = serve(sink.clone(), Duration::from_millis(100)).await;
        let (_tx, mut replies) = open(&url).await;
        let m = replies.message().await.unwrap().expect("a reason");
        assert_eq!(reason_of(&m), Some(CancelReason::StreamError));
        assert!(matches!(replies.message().await, Ok(None) | Err(_)));
        assert_eq!(sink.count("closed"), 0);
    }

    /// A protocol mismatch tells the operator to exit, not to reconnect.
    #[tokio::test]
    async fn a_protocol_mismatch_says_so() {
        let sink = Arc::new(Sink::default());
        let url = serve(sink.clone(), Duration::from_secs(5)).await;
        let (tx, mut replies) = open(&url).await;
        let mut h = hello(1);
        if let Some(Msg::Hello(x)) = &mut h.msg {
            x.protocol = 3;
        }
        tx.send(h).await.unwrap();
        let m = replies.message().await.unwrap().expect("a reason");
        assert_eq!(reason_of(&m), Some(CancelReason::ProtocolMismatch));
    }

    /// Livia 029.2: a client that never reads its replies gets closed; the
    /// scheduler side never waits on it.
    #[tokio::test]
    async fn a_client_that_stops_reading_is_closed() {
        let sink = Arc::new(Sink {
            ack: true,
            ..Default::default()
        });
        let url = serve(sink.clone(), Duration::from_secs(5)).await;
        let (tx, _replies_never_read) = open(&url).await;
        tx.send(hello(1)).await.unwrap();
        for seq in 2..2_000u32 {
            if tx.send(started(seq)).await.is_err() {
                break;
            }
        }
        until(&sink, "closed", 1).await;
    }

    /// Livia 029.3: an oversize message is rejected: the stream ends, nothing is
    /// forwarded, Closed is sent.
    #[tokio::test]
    async fn an_oversize_message_closes_the_stream() {
        let sink = Arc::new(Sink {
            ack: true,
            ..Default::default()
        });
        let url = serve(sink.clone(), Duration::from_secs(5)).await;
        let (tx, _replies) = open(&url).await;
        tx.send(hello(1)).await.unwrap();
        let big = OperatorMsg {
            seq: 2,
            msg: Some(Msg::Succeeded(proto::Succeeded {
                outputs_json: "x".repeat(MAX_MESSAGE_BYTES + 1),
            })),
        };
        let _ = tx.send(big).await;
        until(&sink, "closed", 1).await;
        assert_eq!(sink.count("report"), 0);
    }

    /// Livia 029.1: an aborted connection task still sends Closed (the guard).
    #[tokio::test]
    async fn an_aborted_connection_still_sends_closed() {
        let sink = Arc::new(Sink::default());
        let dyn_sink: Arc<dyn SessionSink> = sink.clone();
        let task = tokio::spawn(async move {
            let _guard = ClosedGuard {
                sink: dyn_sink,
                conn: 1,
                key: Some(key()),
            };
            std::future::pending::<()>().await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        task.abort();
        until(&sink, "closed", 1).await;
    }

    /// Sibilla 030.2, the real-tonic half of supersession: a second connection
    /// replaces the first (which gets Cancel{SUPERSEDED}); the old connection's
    /// guard then fires `Closed{old conn}`, and the new session stays bound: a gone
    /// process still waits out its grace, and the new connection's Succeeded wins.
    #[tokio::test]
    async fn a_superseded_connection_s_close_leaves_the_new_one_bound() {
        use crate::dag::{DagDef, Node};
        use crate::scheduler::clock::TestClock;
        use crate::scheduler::core::{Core, Input, RunOutcome};
        use crate::scheduler::driver;
        use crate::scheduler::events::Event;
        use crate::scheduler::tables::{Caps, Handle};
        use crate::testing::{MockBehavior, MockExecutor};

        let core = Core::new(Caps {
            pipe: 8,
            dag: 8,
            run: 8,
            task: 64,
        })
        .unwrap();
        let mock = Arc::new(MockExecutor::new().with("a", MockBehavior::HangUntilCancelled));
        let h = driver::spawn(core, mock, Arc::new(TestClock::new(1_000)));
        let mut d = DagDef::new("one");
        d.nodes = vec![Node {
            id: "a".into(),
            task_ref: crate::operators::TaskRef::stub(),
            retry: Default::default(),
            timeout_secs: None,
            inputs: vec![],
            outputs: vec![],
        }];
        d.version_hash = d.compute_version_hash();
        let mut ev = h.subscribe();
        h.input(Input::Register(Arc::new(d))).await.unwrap();
        let done = h.trigger("one", RUN).await.unwrap();
        let attempt = loop {
            if let Event::TaskDispatched { attempt, .. } = ev.recv().await.unwrap() {
                break attempt;
            }
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = Service::new(Arc::new(h.clone())).into_server();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let url = format!("http://{addr}");
        let mut hello_n = hello(1);
        if let Some(Msg::Hello(x)) = &mut hello_n.msg {
            x.attempt = attempt;
        }
        let (tx1, mut replies1) = open(&url).await;
        tx1.send(hello_n.clone()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await; // bound before the second
        let (tx2, mut replies2) = open(&url).await;
        tx2.send(hello_n).await.unwrap();
        let old = replies1.message().await.unwrap().expect("a Cancel");
        assert_eq!(reason_of(&old), Some(CancelReason::Superseded));
        drop(tx1); // the old connection ends: its guard sends Closed{old conn}
        drop(replies1);
        tokio::time::sleep(Duration::from_millis(100)).await;

        // The process is gone (a fresh core's first task is row 0). If the old
        // Closed had counted, the attempt would fail at once; it must wait instead.
        h.input(Input::Released {
            task: Handle {
                idx: 0,
                generation: 0,
            },
            attempt,
        })
        .await
        .unwrap();
        let mut done = Box::pin(done);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut done)
                .await
                .is_err(),
            "the new session is still bound: grace, not a verdict"
        );
        tx2.send(succeeded(2)).await.unwrap();
        assert_eq!(replies2.message().await.unwrap(), Some(ack(2)));
        let r = tokio::time::timeout(Duration::from_secs(10), done)
            .await
            .expect("finished")
            .expect("waiter kept");
        assert_eq!(r.outcome, RunOutcome::Succeeded);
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
