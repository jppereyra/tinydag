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

/// How [`drive`] ended.
#[derive(Debug, PartialEq, Eq)]
pub enum End {
    /// The report channel closed and every report was acked.
    Done,
    /// Stop with this exit code (kill the task's group first, don't report).
    Exit { code: i32, why: String },
}

/// Frames queued per connection. Must exceed the resend cap plus `Hello`, so
/// a reconnect's resend burst always fits.
const OUT_CAP: usize = RESEND_CAP_MSGS + 16;

type Client = proto::operator_control_client::OperatorControlClient<tonic::transport::Channel>;

/// Open a stream, queue `Hello` and the resend burst.
async fn open(
    endpoint: &str,
    outbox: &mut Outbox,
    hello: &proto::Hello,
) -> Option<(
    tokio::sync::mpsc::Sender<OperatorMsg>,
    tonic::Streaming<proto::SchedulerMsg>,
)> {
    let mut client = Client::connect(endpoint.to_string()).await.ok()?;
    let (tx, rx) = tokio::sync::mpsc::channel(OUT_CAP);
    for m in outbox.connect(hello.clone()) {
        tx.try_send(m).ok()?;
    }
    let stream = client
        .session(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .ok()?
        .into_inner();
    Some((tx, stream))
}

/// The operator's v2 session: owns the stream across reconnects.
///
/// Reports come in on `reports`; closing it means "no more". A
/// `Cancel{REQUESTED}` goes out on `cancels` as its grace (the caller stops
/// the task and reports `Failed{CANCELLED}`); every other reason is handled
/// here per [`reaction`].
pub async fn drive(
    endpoint: String,
    hello: proto::Hello,
    mut reports: tokio::sync::mpsc::Receiver<Msg>,
    cancels: tokio::sync::mpsc::UnboundedSender<u32>,
    orphan_timeout: std::time::Duration,
) -> End {
    let t0 = std::time::Instant::now();
    let now = || t0.elapsed().as_millis() as i64;
    let mut outbox = Outbox::new();
    let mut rc = Reconnect::new(orphan_timeout.as_millis() as i64);
    let mut input_done = false;
    let gave_up = |why: &str| End::Exit {
        code: EXIT_GAVE_UP,
        why: why.to_string(),
    };
    loop {
        if let Some((tx, mut stream)) = open(&endpoint, &mut outbox, &hello).await {
            rc.connected();
            loop {
                tokio::select! {
                    r = reports.recv(), if !input_done => match r {
                        None => {
                            input_done = true;
                            if outbox.is_drained() {
                                return End::Done;
                            }
                        }
                        Some(m) => match outbox.push(m) {
                            Err(Full) => return gave_up("resend buffer full"),
                            Ok(Some(om)) => {
                                if tx.try_send(om).is_err() {
                                    break;
                                }
                            }
                            Ok(None) => unreachable!("connected"),
                        },
                    },
                    m = stream.message() => match m {
                        Ok(Some(proto::SchedulerMsg { msg: Some(sm) })) => match sm {
                            proto::scheduler_msg::Msg::Ack(a) => {
                                outbox.on_ack(a.seq);
                                if input_done && outbox.is_drained() {
                                    return End::Done;
                                }
                            }
                            proto::scheduler_msg::Msg::Cancel(c) => match reaction(&c) {
                                Reaction::CancelTask { grace_ms } => {
                                    let _ = cancels.send(grace_ms);
                                }
                                Reaction::Exit { code, why } => {
                                    return End::Exit { code, why: why.to_string() };
                                }
                                Reaction::Reconnect => break,
                            },
                        },
                        Ok(Some(_)) => {}
                        Ok(None) | Err(_) => break,
                    },
                }
            }
        }
        outbox.disconnect();
        match rc.next_delay_ms(now()) {
            None => return gave_up("reconnect deadline passed"),
            Some(d) => tokio::time::sleep(std::time::Duration::from_millis(d as u64)).await,
        }
    }
}

/// Which control protocol the executor asked for, from the operator's env.
#[derive(Debug, PartialEq, Eq)]
pub enum Protocol {
    /// `TINYDAG_CONTROL_PROTOCOL` unset (or `1`): today's path, unchanged.
    V1,
    V2(V2Env),
}

/// What a v2 operator needs before it can say `Hello`.
#[derive(Debug, PartialEq, Eq)]
pub struct V2Env {
    pub endpoint: String,
    pub run_id: [u8; 16],
    pub attempt: u64,
}

/// Read the protocol choice. `get` is `std::env::var(..).ok()` in production.
/// Any bad v2 value is an `Err` with a message for the operator to print
/// before it exits non-zero. It never falls back to v1 (Livia 039.2).
pub fn protocol_from_env(get: impl Fn(&str) -> Option<String>) -> Result<Protocol, String> {
    match get("TINYDAG_CONTROL_PROTOCOL").as_deref() {
        None | Some("1") => return Ok(Protocol::V1),
        Some("2") => {}
        Some(other) => {
            return Err(format!(
                "TINYDAG_CONTROL_PROTOCOL must be 1 or 2, got {other:?}"
            ));
        }
    }
    let need = |k: &str| {
        get(k)
            .filter(|v| !v.is_empty())
            .ok_or_else(|| format!("{k} is not set"))
    };
    let endpoint = need("TINYDAG_SESSION_ENDPOINT")?;
    if !(endpoint.starts_with("http://") || endpoint.starts_with("https://"))
        || endpoint.parse::<tonic::transport::Uri>().is_err()
    {
        return Err(format!(
            "TINYDAG_SESSION_ENDPOINT is not an http(s) URI: {endpoint:?}"
        ));
    }
    let hex = need("TINYDAG_RUN_ID")?;
    let run_id = parse_run_id(&hex)
        .ok_or_else(|| format!("TINYDAG_RUN_ID must be 32 hex characters, got {hex:?}"))?;
    let a = need("TINYDAG_ATTEMPT")?;
    let attempt = a
        .parse::<u64>()
        .map_err(|_| format!("TINYDAG_ATTEMPT must be an unsigned integer, got {a:?}"))?;
    Ok(Protocol::V2(V2Env {
        endpoint,
        run_id,
        attempt,
    }))
}

fn parse_run_id(hex: &str) -> Option<[u8; 16]> {
    let b = hex.as_bytes();
    if b.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    for (i, pair) in b.chunks(2).enumerate() {
        let s = std::str::from_utf8(pair).ok()?;
        out[i] = u8::from_str_radix(s, 16).ok()?;
    }
    Some(out)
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

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: std::collections::HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        move |k| m.get(k).cloned()
    }

    const GOOD: [(&str, &str); 4] = [
        ("TINYDAG_CONTROL_PROTOCOL", "2"),
        ("TINYDAG_SESSION_ENDPOINT", "http://127.0.0.1:5000"),
        ("TINYDAG_RUN_ID", "0707070707070707070707070707070a"),
        ("TINYDAG_ATTEMPT", "3"),
    ];

    fn with(k: &str, v: Option<&str>) -> Vec<(&'static str, String)> {
        GOOD.iter()
            .filter(|(g, _)| *g != k)
            .map(|(g, x)| (*g, x.to_string()))
            .chain(v.map(|v| (GOOD.iter().find(|(g, _)| *g == k).unwrap().0, v.to_string())))
            .collect()
    }

    fn parse(v: &[(&'static str, String)]) -> Result<Protocol, String> {
        let pairs: Vec<(&str, &str)> = v.iter().map(|(k, x)| (*k, x.as_str())).collect();
        protocol_from_env(env(&pairs))
    }

    /// Livia 039.3: with the variable unset, the operator stays on v1, even
    /// if stray v2 variables are around.
    #[test]
    fn unset_protocol_is_v1() {
        assert_eq!(protocol_from_env(env(&[])), Ok(Protocol::V1));
        assert_eq!(
            parse(&with("TINYDAG_CONTROL_PROTOCOL", None)),
            Ok(Protocol::V1)
        );
        assert_eq!(
            parse(&with("TINYDAG_CONTROL_PROTOCOL", Some("1"))),
            Ok(Protocol::V1)
        );
    }

    #[test]
    fn a_good_v2_env_parses() {
        let mut id = [7u8; 16];
        id[15] = 0x0a;
        assert_eq!(
            protocol_from_env(env(&GOOD)),
            Ok(Protocol::V2(V2Env {
                endpoint: "http://127.0.0.1:5000".into(),
                run_id: id,
                attempt: 3,
            }))
        );
    }

    /// Livia 039.2: every bad v2 value is an error naming the variable, never
    /// a panic, never a fallback to v1.
    #[test]
    fn bad_v2_env_is_an_error_naming_the_variable() {
        let cases: &[(&str, Option<&str>)] = &[
            ("TINYDAG_CONTROL_PROTOCOL", Some("3")),
            ("TINYDAG_SESSION_ENDPOINT", None),
            ("TINYDAG_SESSION_ENDPOINT", Some("")),
            ("TINYDAG_SESSION_ENDPOINT", Some("not a uri")),
            ("TINYDAG_SESSION_ENDPOINT", Some("127.0.0.1:5000")),
            ("TINYDAG_RUN_ID", None),
            ("TINYDAG_RUN_ID", Some("0707")),
            ("TINYDAG_RUN_ID", Some("zz07070707070707070707070707070a")),
            ("TINYDAG_RUN_ID", Some("ééé7070707070707070707070707070")),
            ("TINYDAG_ATTEMPT", None),
            ("TINYDAG_ATTEMPT", Some("-1")),
            ("TINYDAG_ATTEMPT", Some("three")),
        ];
        for (k, v) in cases {
            let err = parse(&with(k, *v)).expect_err(&format!("{k}={v:?}"));
            assert!(err.contains(k), "{k}={v:?}: {err}");
        }
    }

    mod over_tonic {
        use super::*;
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        type Out = tokio::sync::mpsc::Sender<Result<proto::SchedulerMsg, tonic::Status>>;

        #[derive(Clone, Copy)]
        enum Mode {
            /// Apply the first terminal, then drop the stream before acking it.
            DropFirstTerminal,
            /// Answer Hello with Cancel{SUPERSEDED}.
            Supersede,
        }

        struct Fake {
            mode: Mode,
            /// (connection, seq) of every terminal applied.
            applied: Arc<Mutex<Vec<(usize, u32)>>>,
            conns: Arc<Mutex<usize>>,
        }

        fn send(out: &Out, m: proto::scheduler_msg::Msg) {
            let _ = out.try_send(Ok(proto::SchedulerMsg { msg: Some(m) }));
        }

        #[tonic::async_trait]
        impl proto::operator_control_server::OperatorControl for Fake {
            type SessionStream =
                tokio_stream::wrappers::ReceiverStream<Result<proto::SchedulerMsg, tonic::Status>>;
            async fn session(
                &self,
                req: tonic::Request<tonic::Streaming<OperatorMsg>>,
            ) -> Result<tonic::Response<Self::SessionStream>, tonic::Status> {
                let (out, rx) = tokio::sync::mpsc::channel(64);
                let conn = {
                    let mut c = self.conns.lock().unwrap();
                    *c += 1;
                    *c
                };
                let (mode, applied) = (self.mode, Arc::clone(&self.applied));
                let mut inbound = req.into_inner();
                tokio::spawn(async move {
                    while let Ok(Some(m)) = inbound.message().await {
                        match (&m.msg, mode) {
                            (Some(Msg::Hello(_)), Mode::Supersede) => send(
                                &out,
                                proto::scheduler_msg::Msg::Cancel(proto::Cancel {
                                    reason: CancelReason::Superseded as i32,
                                    grace_ms: 0,
                                }),
                            ),
                            (Some(Msg::Succeeded(_) | Msg::Failed(_)), _) => {
                                applied.lock().unwrap().push((conn, m.seq));
                                if conn == 1 {
                                    return; // applied, never acked
                                }
                                send(
                                    &out,
                                    proto::scheduler_msg::Msg::Ack(proto::Ack { seq: m.seq }),
                                );
                            }
                            _ => {}
                        }
                    }
                });
                Ok(tonic::Response::new(
                    tokio_stream::wrappers::ReceiverStream::new(rx),
                ))
            }
        }

        async fn serve(mode: Mode) -> (String, Arc<Mutex<Vec<(usize, u32)>>>) {
            let applied = Arc::new(Mutex::new(Vec::new()));
            let fake = Fake {
                mode,
                applied: Arc::clone(&applied),
                conns: Arc::new(Mutex::new(0)),
            };
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(proto::operator_control_server::OperatorControlServer::new(
                        fake,
                    ))
                    .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            );
            (format!("http://{addr}"), applied)
        }

        async fn run(url: String, msgs: Vec<Msg>, orphan: Duration) -> End {
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            let (ctx, _crx) = tokio::sync::mpsc::unbounded_channel();
            let d = tokio::spawn(drive(url, hello(), rx, ctx, orphan));
            for m in msgs {
                tx.send(m).await.unwrap();
            }
            drop(tx);
            tokio::time::timeout(Duration::from_secs(10), d)
                .await
                .expect("drive finished")
                .unwrap()
        }

        /// Livia 036.4: the server applies the terminal and the stream dies
        /// before the ack, so the reconnect really resends a seq already
        /// applied. The client resends it (the core dedupes) and ends Done
        /// once the new connection acks it.
        #[tokio::test]
        async fn a_terminal_applied_but_not_acked_is_resent() {
            let (url, applied) = serve(Mode::DropFirstTerminal).await;
            let end = run(
                url,
                vec![started(), succeeded("{}")],
                Duration::from_secs(5),
            )
            .await;
            assert_eq!(end, End::Done);
            assert_eq!(*applied.lock().unwrap(), vec![(1, 3), (2, 3)]);
        }

        #[tokio::test]
        async fn superseded_exits_with_its_own_code() {
            let (url, _) = serve(Mode::Supersede).await;
            let end = run(url, vec![started()], Duration::from_secs(5)).await;
            assert!(
                matches!(
                    end,
                    End::Exit {
                        code: EXIT_SUPERSEDED,
                        ..
                    }
                ),
                "{end:?}"
            );
        }

        /// Livia 036.2: a server that never comes back ends the operator once
        /// orphan_timeout has passed in total.
        #[tokio::test]
        async fn a_server_that_never_comes_back_gives_up() {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}", l.local_addr().unwrap());
            drop(l);
            let t = std::time::Instant::now();
            let end = run(url, vec![started()], Duration::from_millis(500)).await;
            assert!(
                matches!(
                    end,
                    End::Exit {
                        code: EXIT_GAVE_UP,
                        ..
                    }
                ),
                "{end:?}"
            );
            assert!(t.elapsed() < Duration::from_secs(5));
        }
    }
}
