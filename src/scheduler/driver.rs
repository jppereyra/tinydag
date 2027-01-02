//! The driver (design/09 §The loop): one tokio task owns the [`Core`] and turns
//! commands, executor reports and due timers into `Core::handle` calls. Effects run
//! only after `handle` returns, so every effect follows a closed tick.
//!
//! **Lane order** is fixed (`biased` select): commands, then executor reports, then
//! timers. Tests may rely on it.
//!
//! **Terminals come from the executor.** The driver never invents one, with two
//! documented exceptions: a payload that can't be built (`DUPLICATE_OUTPUT`)
//! becomes a `TaskFailed` before anything is spawned, and a panicked executor
//! future is **not** reported at all. Its slot stays held (counted in
//! `panics_leaked`), because nothing proves its processes are gone.
//!
//! A run with a panicked attempt never finishes: even `Cancel` waits for a terminal
//! that won't come, and if the attempt had a deadline the row moves to TimingOut
//! and stays there. That's deliberate: there is no "forget this attempt" escape,
//! because it would free a slot without proof. The way out is a restart (and
//! Phase 7 restore); until then the run is visible as stuck.
//!
//! Late reports (for attempts the core has already written off) get `StaleTask`
//! or `Ok` back from the core; the driver ignores both and counts `StaleTask`.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use tokio::sync::{broadcast, mpsc, oneshot};

use super::clock::Clock;
use super::core::{Core, CoreError, Effect, Input, RunOutcome, error_code};
use super::events::Event;
use super::tables::Handle;
use crate::executor::{
    CancelHandle, CancelToken, Executor, ExecutorError, FailureKind, TaskOutcome,
};
use crate::session::{self, BindOutcome, Report as SessionReport, TaskKey, proto};

type Waiter = ([u8; 16], oneshot::Sender<RunResult>);

/// What a finished run hands its waiter.
#[derive(Debug)]
pub struct RunResult {
    pub outcome: RunOutcome,
    /// Every attempt that succeeded, by node id (the last one wins on retry).
    pub outputs: HashMap<String, TaskOutcome>,
    /// Node ids in the order their success was accepted (a node that ran
    /// twice, say after a retry, is listed once).
    pub succeeded: Vec<String>,
    /// The first task failure, with the executor's own error. `None` for a
    /// success, and for a run that was only cancelled.
    pub first_failure: Option<TaskFailure>,
}

#[derive(Debug)]
pub struct TaskFailure {
    pub node_id: String,
    pub cause: FailureCause,
}

#[derive(Debug)]
pub enum FailureCause {
    /// The executor reported an error for the attempt.
    Executor(ExecutorError),
    /// The payload couldn't be built (say, `DuplicateOutput`); nothing ran.
    Unbuildable(CoreError),
    /// The attempt passed its deadline (whatever it reported afterwards).
    TimedOut,
    /// The executor's future panicked (with its message); the executor promised
    /// that leaves no processes behind. Never retried.
    Panicked(String),
}

/// A report held while it's fed (see `Driver::reported`).
enum Held {
    Ok(TaskOutcome),
    Err(ExecutorError),
    Panic(String),
}

/// A run's result so far; handed over at `RunFinished`.
#[derive(Default)]
struct Partial {
    outputs: HashMap<String, TaskOutcome>,
    succeeded: Vec<String>,
    first_failure: Option<TaskFailure>,
}

enum Command {
    Input {
        input: Input,
        waiter: Option<Waiter>,
        reply: oneshot::Sender<Result<(), CoreError>>,
    },
    Quiesce(oneshot::Sender<()>),
    Shutdown(oneshot::Sender<()>),
    Drain(oneshot::Sender<()>),
    Session(SessionMsg),
}

/// How long a cancelled operator gets between SIGTERM and SIGKILL.
pub const CANCEL_GRACE_MS: u32 = 10_000;

/// What an operator connection hands the driver (protocol v2, phase 3 slice 1b).
/// Each connection has its own `conn` nonce; messages from one connection keep
/// their order because they share this one ingress.
pub enum SessionMsg {
    /// A valid `Hello`. The driver answers with a `Cancel` if the attempt is
    /// unknown, finished or being cancelled, and supersedes an older connection.
    Hello {
        key: TaskKey,
        conn: u64,
        reply: session::Reply,
    },
    /// A forwarded report. Always acked after the tick, applied or not: an ack
    /// only means "stop resending".
    Report {
        key: TaskKey,
        seq: u32,
        report: SessionReport,
        reply: session::Reply,
    },
    /// The connection ended (any way). Ignored unless it is the attempt's current one.
    Closed { key: TaskKey, conn: u64 },
}

struct Report {
    task: Handle,
    attempt: u64,
    result: Result<Result<TaskOutcome, ExecutorError>, tokio::task::JoinError>,
}

/// Counters the driver keeps outside the core.
#[derive(Debug, Default)]
pub struct DriverStats {
    /// Executor futures that panicked; each one's dispatch slot stays held.
    pub panics_leaked: AtomicU64,
    /// Reports the core answered with `StaleTask` (ignored).
    pub late_reports: AtomicU64,
    /// Runs with a result being collected (should be 0 once quiet).
    pub pending_results: AtomicU64,
}

/// A handle to a running driver. Cheap to clone. Once the driver has stopped, calls
/// return `ShuttingDown`.
#[derive(Clone)]
pub struct DriverHandle {
    tx: mpsc::UnboundedSender<Command>,
    stats: Arc<DriverStats>,
    /// Weak: only the driver task holds the strong sender, so the stream
    /// closes (`RecvError::Closed`) when the driver stops.
    events: broadcast::WeakSender<Event>,
}

impl DriverHandle {
    /// Applies one input and returns the core's answer.
    pub async fn input(&self, input: Input) -> Result<(), CoreError> {
        self.send(input, None).await
    }

    /// Triggers a manual run. The returned receiver resolves when the run finishes.
    /// The waiter is registered inside the same command that admits the run, so a
    /// run that finishes at once can't be missed (defect 8).
    pub async fn trigger(
        &self,
        dag_id: &str,
        run_id: [u8; 16],
    ) -> Result<oneshot::Receiver<RunResult>, CoreError> {
        let (tx, rx) = oneshot::channel();
        let input = Input::Trigger {
            dag_id: dag_id.to_string(),
            run_id,
        };
        self.send(input, Some((run_id, tx))).await?;
        Ok(rx)
    }

    /// Returns once nothing is in flight: no command or report queued and no
    /// executor attempt running. Armed timers don't count.
    pub async fn quiesce(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Command::Quiesce(tx)).is_ok() {
            let _ = rx.await; // a stopped driver is trivially quiet
        }
    }

    /// Abort: cancels every run, refuses new inputs (`ShuttingDown`), and returns
    /// once every in-flight attempt has reported. With `LocalExecutor` that means
    /// each attempt's process group is gone. Dropping every handle does the same
    /// in the background.
    pub async fn shutdown(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Command::Shutdown(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    /// Drain: refuses new inputs except `Cancel` (`ShuttingDown`), lets every
    /// live run finish (retries and timers included), then stops. A later
    /// `shutdown` (or dropping every handle) turns it into an abort. Once the
    /// driver has stopped, `drain` returns at once.
    pub async fn drain(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(Command::Drain(tx)).is_ok() {
            let _ = rx.await;
        }
    }

    /// Hands one operator-connection message to the driver.
    pub fn session(&self, msg: SessionMsg) {
        let _ = self.tx.send(Command::Session(msg));
    }

    /// A receiver for every event from now on. See [`super::events`]. After
    /// the driver has stopped, the receiver is already closed.
    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        match self.events.upgrade() {
            Some(tx) => tx.subscribe(),
            None => broadcast::channel(1).1, // sender dropped at once: closed
        }
    }

    /// Whether the driver task has stopped (shut down, or its runtime is gone).
    pub fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    pub fn stats(&self) -> &DriverStats {
        &self.stats
    }

    async fn send(&self, input: Input, waiter: Option<Waiter>) -> Result<(), CoreError> {
        let (reply, rx) = oneshot::channel();
        let cmd = Command::Input {
            input,
            waiter,
            reply,
        };
        if self.tx.send(cmd).is_err() {
            return Err(CoreError::ShuttingDown); // the driver has stopped
        }
        rx.await.unwrap_or(Err(CoreError::ShuttingDown))
    }
}

/// Starts the driver task. It stops when every [`DriverHandle`] is dropped.
pub fn spawn(core: Core, executor: Arc<dyn Executor>, clock: Arc<dyn Clock>) -> DriverHandle {
    let (tx, commands) = mpsc::unbounded_channel();
    let (report_tx, reports) = mpsc::unbounded_channel();
    let stats = Arc::new(DriverStats::default());
    let (events, _) = broadcast::channel(super::events::CAPACITY);
    let weak_events = events.downgrade();
    let driver = Driver {
        events, // the only strong sender: dropped when `run` returns
        core,
        executor,
        clock,
        report_tx,
        in_flight: HashMap::new(),
        waiters: HashMap::new(),
        attempts: HashMap::new(),
        by_task: HashMap::new(),
        sessions: HashMap::new(),
        results: HashMap::new(),
        reported: None,
        quiescers: Vec::new(),
        follow_ups: VecDeque::new(),
        stats: Arc::clone(&stats),
        stopping: false,
        draining: false,
        stop_replies: Vec::new(),
    };
    tokio::spawn(driver.run(commands, reports));
    DriverHandle {
        tx,
        stats,
        events: weak_events,
    }
}

/// `(row index, generation, attempt)` of a dispatched attempt.
type AttemptKey = (u32, u32, u64);

fn key(task: Handle, attempt: u64) -> AttemptKey {
    (task.idx, task.generation, attempt)
}

struct Driver {
    events: broadcast::Sender<Event>,
    core: Core,
    executor: Arc<dyn Executor>,
    clock: Arc<dyn Clock>,
    report_tx: mpsc::UnboundedSender<Report>,
    in_flight: HashMap<AttemptKey, CancelHandle>,
    waiters: HashMap<[u8; 16], oneshot::Sender<RunResult>>,
    /// `(run_id, node_id, attempt)` → attempt, for routing a session `Hello`, until
    /// the attempt's terminal is taken (session or executor).
    by_task: HashMap<([u8; 16], String, u64), AttemptKey>,
    /// The current connection of each attempt: `(conn, reply)`.
    sessions: HashMap<AttemptKey, (u64, session::Reply)>,
    /// `(run_id, node index, node_id)` of every dispatched attempt, until it reports.
    attempts: HashMap<AttemptKey, ([u8; 16], u16, String)>,
    /// One entry per run with a dispatched task, removed at `RunFinished`.
    results: HashMap<[u8; 16], Partial>,
    /// The report being fed, if any. Its data is committed only when the core
    /// accepts it (a `TaskSucceeded` / `TaskFailed` effect), so late and
    /// duplicate reports leave no trace.
    reported: Option<([u8; 16], String, Held)>,
    quiescers: Vec<oneshot::Sender<()>>,
    /// Inputs produced while applying effects, fed right after.
    follow_ups: VecDeque<Input>,
    stats: Arc<DriverStats>,
    /// Set by `Shutdown` or when every handle is dropped: no new inputs, exit once
    /// nothing is in flight.
    stopping: bool,
    /// Set by `Drain`: no new inputs but `Cancel`; exit once no run is live and
    /// nothing is in flight.
    draining: bool,
    stop_replies: Vec<oneshot::Sender<()>>,
}

impl Driver {
    async fn run(
        mut self,
        mut commands: mpsc::UnboundedReceiver<Command>,
        mut reports: mpsc::UnboundedReceiver<Report>,
    ) {
        let mut commands_open = true;
        loop {
            let due = self.core.next_due();
            let clock = Arc::clone(&self.clock);
            tokio::select! {
                biased;
                cmd = commands.recv(), if commands_open => match cmd {
                    Some(cmd) => self.command(cmd),
                    // Every handle is gone: dropped attempts must not keep running.
                    None => {
                        commands_open = false;
                        self.begin_stop();
                    }
                },
                Some(report) = reports.recv() => self.report(report),
                () = clock.sleep_until_ms(due.unwrap_or(i64::MAX)), if due.is_some() => {
                    // TODO(drain): when schedules land, a Tick that starts new runs
                    // must check `draining`, or a drain never ends.
                    let _ = self.feed(Input::Tick);
                }
            }
            self.stats
                .pending_results
                .store(self.results.len() as u64, Ordering::Relaxed);
            if self.in_flight.is_empty()
                && self.follow_ups.is_empty()
                && commands.is_empty()
                && reports.is_empty()
            {
                for q in self.quiescers.drain(..) {
                    let _ = q.send(());
                }
            }
            let drained =
                self.draining && self.follow_ups.is_empty() && self.core.live_run_ids().is_empty();
            if (self.stopping || drained) && self.in_flight.is_empty() {
                for r in self.stop_replies.drain(..) {
                    let _ = r.send(());
                }
                return;
            }
        }
    }

    /// Cancels every live run in the core (so nothing retries or starts), which
    /// fires the token of every in-flight attempt.
    fn begin_stop(&mut self) {
        if self.stopping {
            return;
        }
        for run_id in self.core.live_run_ids() {
            let _ = self.feed(Input::Cancel { run_id });
        }
        self.stopping = true;
    }

    fn command(&mut self, cmd: Command) {
        match cmd {
            // Terminals still count while stopping: they free nothing early and
            // settle verdicts the stop is waiting for.
            Command::Session(m) => self.session(m),
            Command::Quiesce(q) => self.quiescers.push(q),
            Command::Shutdown(r) => {
                self.stop_replies.push(r);
                self.begin_stop();
            }
            Command::Drain(r) => {
                self.stop_replies.push(r);
                self.draining = true;
            }
            Command::Input { reply, .. } if self.stopping => {
                let _ = reply.send(Err(CoreError::ShuttingDown));
            }
            Command::Input { input, reply, .. }
                if self.draining && !matches!(input, Input::Cancel { .. }) =>
            {
                let _ = reply.send(Err(CoreError::ShuttingDown));
            }
            Command::Input {
                input,
                waiter,
                reply,
            } => {
                // Never replace the waiter of a live run (that trigger will fail with
                // DuplicateRunId); remove ours if the input fails.
                let mut ours = None;
                if let Some((id, w)) = waiter
                    && !self.waiters.contains_key(&id)
                {
                    self.waiters.insert(id, w);
                    ours = Some(id);
                }
                let result = self.feed(input);
                if result.is_err()
                    && let Some(id) = ours
                {
                    self.waiters.remove(&id);
                }
                // The caller may have stopped waiting; the input still applied.
                let _ = reply.send(result);
            }
        }
    }

    fn report(&mut self, r: Report) {
        self.in_flight.remove(&key(r.task, r.attempt));
        let (task, attempt) = (r.task, r.attempt);
        let owner = self.attempts.remove(&key(task, attempt));
        self.sessions.remove(&key(task, attempt));
        if let Some((run_id, _, node_id)) = &owner {
            self.by_task.remove(&(*run_id, node_id.clone(), attempt));
        }
        let result = match r.result {
            Err(join) if join.is_panic() && self.executor.panics_are_contained() => {
                let message = panic_message(join.into_panic());
                tracing::error!(%message, "executor future panicked; failing the attempt");
                let input = Input::TaskFailed {
                    task,
                    attempt,
                    error: error_code::PANICKED,
                };
                self.feed_report(owner, Held::Panic(message), input);
                return;
            }
            Err(join) => {
                // No terminal: nothing proves the attempt's processes are gone.
                self.stats.panics_leaked.fetch_add(1, Ordering::Relaxed);
                tracing::error!(error = %join, "executor future panicked; its slot stays held");
                return;
            }
            Ok(result) => result,
        };
        let input = match &result {
            Ok(out) => Input::TaskSucceeded {
                task,
                attempt,
                outputs: serde_json::Value::Object(
                    out.outputs
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect(),
                ),
            },
            Err(e) => Input::TaskFailed {
                task,
                attempt,
                error: match e {
                    ExecutorError::OperatorExited { .. } => error_code::EXITED_NO_REPORT,
                    ExecutorError::TaskTimedOut { .. } => error_code::TIMED_OUT,
                    _ => error_code::FAILED,
                },
            },
        };
        let held = match result {
            Ok(out) => Held::Ok(out),
            Err(e) => Held::Err(e),
        };
        self.feed_report(owner, held, input);
        // The future resolved, so the attempt's processes are gone: free its slot.
        // Always after the terminal, never before (a stray early one would leak it).
        let _ = self.feed(Input::Released { task, attempt });
    }

    fn session(&mut self, m: SessionMsg) {
        match m {
            SessionMsg::Hello {
                key: k,
                conn,
                reply,
            } => {
                let found = self.route(&k);
                let outcome = match found {
                    None => BindOutcome::Unknown,
                    Some(ak) if self.in_flight.get(&ak).is_some_and(|h| h.is_cancelled()) => {
                        BindOutcome::Cancelling {
                            grace_ms: CANCEL_GRACE_MS,
                        }
                    }
                    Some(_) => BindOutcome::Live,
                };
                if let Some(ak) = found
                    && let Some((old, old_reply)) = self.sessions.insert(ak, (conn, reply.clone()))
                    && old != conn
                {
                    let _ = old_reply.send(proto::SchedulerMsg {
                        msg: Some(proto::scheduler_msg::Msg::Cancel(proto::Cancel {
                            reason: proto::CancelReason::Superseded as i32,
                            grace_ms: CANCEL_GRACE_MS,
                        })),
                    });
                }
                if let Some(cancel) = session::cancel_for(outcome) {
                    let _ = reply.send(cancel);
                }
                // A live attempt has an open connection again (Livia 025).
                if let Some(ak) = found {
                    let _ = self.feed(Input::SessionOpened {
                        task: Handle {
                            idx: ak.0,
                            generation: ak.1,
                        },
                        attempt: ak.2,
                    });
                }
            }
            SessionMsg::Report {
                key: k,
                seq,
                report,
                reply,
            } => {
                if !matches!(report, SessionReport::Started)
                    && let Some(ak) = self.route(&k)
                {
                    self.by_task
                        .remove(&(k.run_id, k.node_id.clone(), k.attempt));
                    // Livia 021: the session entry goes with the terminal, not
                    // with the v1 future (which v2 won't have).
                    self.sessions.remove(&ak);
                    let owner = self.attempts.remove(&ak);
                    let task = Handle {
                        idx: ak.0,
                        generation: ak.1,
                    };
                    let (held, input) = session_terminal(task, ak.2, &k.node_id, report);
                    // The slot stays held: `Released` comes when the executor's
                    // future resolves (Sibilla 008), not from the session.
                    self.feed_report(owner, held, input);
                }
                let _ = reply.send(session::ack(seq));
            }
            SessionMsg::Closed { key: k, conn } => {
                // Only the attempt's current connection counts (Sibilla 019); after
                // its terminal the attempt has no route and there's nothing to do.
                if let Some(ak) = self.route(&k)
                    && self.sessions.get(&ak).is_some_and(|(c, _)| *c == conn)
                {
                    self.sessions.remove(&ak);
                    let task = Handle {
                        idx: ak.0,
                        generation: ak.1,
                    };
                    let _ = self.feed(Input::SessionClosed {
                        task,
                        attempt: ak.2,
                    });
                }
            }
        }
    }

    /// Records `OperatorExited` as the run's first failure for an attempt the core
    /// failed with `EXITED_NO_REPORT` on its own.
    fn exited_without_report(&mut self, run_id: [u8; 16], node: u16, attempt: u64) {
        let node_id = self
            .attempts
            .iter()
            .find(|(k, (r, n, _))| *r == run_id && *n == node && k.2 == attempt)
            .map(|(_, (_, _, id))| id.clone());
        if let Some(node_id) = node_id
            && let Some(partial) = self.results.get_mut(&run_id)
            && partial.first_failure.is_none()
        {
            partial.first_failure = Some(TaskFailure {
                cause: FailureCause::Executor(ExecutorError::OperatorExited {
                    node_id: node_id.clone(),
                    status: "exited without reporting a result".into(),
                }),
                node_id,
            });
        }
    }

    fn route(&self, k: &TaskKey) -> Option<AttemptKey> {
        self.by_task
            .get(&(k.run_id, k.node_id.clone(), k.attempt))
            .copied()
    }

    /// Feeds one report's input with its data held (see `reported`): `apply`
    /// commits the data only if the core accepts the report.
    fn feed_report(&mut self, owner: Option<([u8; 16], u16, String)>, held: Held, input: Input) {
        self.reported = owner.map(|(run_id, _, node_id)| (run_id, node_id, held));
        if self.feed(input) == Err(CoreError::StaleTask) {
            self.stats.late_reports.fetch_add(1, Ordering::Relaxed);
        }
        self.reported = None;
    }

    /// One `Core::handle`, its effects, then any follow-up inputs they produced.
    fn feed(&mut self, input: Input) -> Result<(), CoreError> {
        let result = self.tick(input);
        self.reported = None; // belongs to `input` only, not to follow-ups
        while let Some(next) = self.follow_ups.pop_front() {
            let _ = self.tick(next);
        }
        result
    }

    fn tick(&mut self, input: Input) -> Result<(), CoreError> {
        let mut effects = Vec::new();
        let result = self.core.handle(input, self.clock.now_ms(), &mut effects);
        // The tick is closed: effects may run now.
        for e in effects {
            self.apply(e);
        }
        result
    }

    fn apply(&mut self, e: Effect) {
        if let Some(ev) = Event::from_effect(&e) {
            let _ = self.events.send(ev); // no subscribers is fine
        }
        match e {
            Effect::Dispatch {
                run_id,
                node,
                task,
                attempt,
            } => self.dispatch(run_id, node, task, attempt),
            Effect::Cancel { task, attempt, .. } => {
                if let Some(h) = self.in_flight.get(&key(task, attempt)) {
                    h.cancel();
                }
            }
            Effect::TaskSucceeded { run_id, .. } => {
                if let Some((r, node_id, Held::Ok(out))) = self.reported.take()
                    && r == run_id
                    && let Some(partial) = self.results.get_mut(&run_id)
                    && partial.outputs.insert(node_id.clone(), out).is_none()
                {
                    partial.succeeded.push(node_id);
                }
            }
            Effect::TaskFailed {
                run_id,
                node,
                attempt,
                error,
            } => {
                let Some((r, node_id, result)) = self.reported.take() else {
                    if error == error_code::EXITED_NO_REPORT {
                        // The core concluded it (grace expired or session closed):
                        // no report carries data. Rare, so a scan is fine.
                        self.exited_without_report(run_id, node, attempt);
                    }
                    return; // an unbuildable payload: recorded at dispatch
                };
                let cause = match result {
                    _ if error == error_code::TIMED_OUT => FailureCause::TimedOut,
                    Held::Panic(m) => FailureCause::Panicked(m),
                    Held::Err(e) => FailureCause::Executor(e),
                    Held::Ok(_) => return, // unreachable: a success fails only by deadline
                };
                if r == run_id
                    && let Some(partial) = self.results.get_mut(&run_id)
                    && partial.first_failure.is_none()
                {
                    partial.first_failure = Some(TaskFailure { node_id, cause });
                }
            }
            Effect::RunFinished { run_id, outcome } => {
                let mut partial = self.results.remove(&run_id).unwrap_or_default();
                if outcome == RunOutcome::Succeeded {
                    partial.first_failure = None; // every failure was retried away
                }
                if let Some(w) = self.waiters.remove(&run_id) {
                    let _ = w.send(RunResult {
                        outcome,
                        outputs: partial.outputs,
                        succeeded: partial.succeeded,
                        first_failure: partial.first_failure,
                    });
                }
            }
            _ => {}
        }
    }

    fn dispatch(&mut self, run_id: [u8; 16], node: u16, task: Handle, attempt: u64) {
        let payload = match self.core.payload(task) {
            Ok(p) => p,
            Err(e) => {
                let node_id = match &e {
                    CoreError::DuplicateOutput { node_id, .. } => node_id.clone(),
                    _ => String::new(),
                };
                let partial = self.results.entry(run_id).or_default();
                if partial.first_failure.is_none() {
                    partial.first_failure = Some(TaskFailure {
                        node_id,
                        cause: FailureCause::Unbuildable(e.clone()),
                    });
                }
                // The effect failed before anything ran: report it as an input.
                let error = match e {
                    CoreError::DuplicateOutput { .. } => error_code::DUPLICATE_OUTPUT,
                    _ => error_code::FAILED,
                };
                self.follow_ups.push_back(Input::TaskFailed {
                    task,
                    attempt,
                    error,
                });
                // Nothing was spawned, so the slot is free right after the verdict.
                self.follow_ups.push_back(Input::Released { task, attempt });
                return;
            }
        };
        let (handle, token) = CancelToken::pair();
        self.in_flight.insert(key(task, attempt), handle);
        self.results.entry(run_id).or_default();
        self.attempts
            .insert(key(task, attempt), (run_id, node, payload.node_id.clone()));
        self.by_task.insert(
            (run_id, payload.node_id.clone(), attempt),
            key(task, attempt),
        );
        let executor = Arc::clone(&self.executor);
        let job = tokio::spawn(async move { executor.execute(payload, token).await });
        let tx = self.report_tx.clone();
        // One report per attempt: the join result, panics included.
        tokio::spawn(async move {
            let result = job.await;
            let _ = tx.send(Report {
                task,
                attempt,
                result,
            });
        });
    }
}

/// The text of a panic payload (`&str` or `String`), or a placeholder.
fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    match payload.downcast::<String>() {
        Ok(s) => *s,
        Err(p) => p.downcast_ref::<&str>().map_or_else(
            || "non-string panic payload".to_string(),
            |s| (*s).to_string(),
        ),
    }
}

impl session::SessionSink for DriverHandle {
    fn send(&self, msg: SessionMsg) {
        self.session(msg);
    }
}

/// A session terminal as the held data and the core input, like an executor result.
fn session_terminal(
    task: Handle,
    attempt: u64,
    node_id: &str,
    report: SessionReport,
) -> (Held, Input) {
    let node_id = node_id.to_string();
    let err = match report {
        SessionReport::Succeeded { outputs_json } => {
            let json = if outputs_json.is_empty() {
                "{}"
            } else {
                &outputs_json
            };
            match serde_json::from_str::<HashMap<String, serde_json::Value>>(json) {
                Ok(outputs) => {
                    let input = Input::TaskSucceeded {
                        task,
                        attempt,
                        outputs: serde_json::Value::Object(
                            outputs
                                .iter()
                                .map(|(k, v)| (k.clone(), v.clone()))
                                .collect(),
                        ),
                    };
                    let out = TaskOutcome {
                        node_id,
                        outputs,
                        exit_code: None,
                    };
                    return (Held::Ok(out), input);
                }
                // The operator sent garbage: a runtime error, not the task's own.
                Err(e) => ExecutorError::TaskFailed {
                    node_id,
                    kind: FailureKind::RuntimeError,
                    code: 0,
                    message: format!("invalid outputs: {e}"),
                },
            }
        }
        SessionReport::Failed(f) => {
            use proto::FailedErrorType as T;
            let t = T::try_from(f.error_type).unwrap_or(T::Unspecified);
            let kind = match t {
                T::TaskFailed => FailureKind::TaskFailed,
                T::RuntimeError => FailureKind::RuntimeError,
                T::ValidationFailed => FailureKind::ValidationFailed,
                T::InvalidConfig => FailureKind::InvalidConfig,
                _ => FailureKind::Unspecified,
            };
            match t {
                T::Cancelled => ExecutorError::Cancelled { node_id },
                T::TimedOut => ExecutorError::TaskTimedOut {
                    node_id,
                    timeout_secs: 0,
                },
                _ => ExecutorError::TaskFailed {
                    node_id,
                    kind,
                    code: f.exit_code,
                    message: f.message,
                },
            }
        }
        SessionReport::Started => unreachable!("not a terminal"),
    };
    let error = match err {
        ExecutorError::TaskTimedOut { .. } => error_code::TIMED_OUT,
        _ => error_code::FAILED,
    };
    (
        Held::Err(err),
        Input::TaskFailed {
            task,
            attempt,
            error,
        },
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::time::Duration;

    use super::*;
    use crate::dag::{DagDef, Edge, Node};
    use crate::scheduler::clock::TestClock;
    use crate::scheduler::tables::Caps;
    use crate::testing::{MockBehavior, MockExecutor};

    fn dag(id: &str, nodes: &[(&str, &[&str], &[&str])], edges: &[(&str, &str)]) -> Arc<DagDef> {
        let mut d = DagDef::new(id);
        d.nodes = nodes
            .iter()
            .map(|(n, inputs, outputs)| Node {
                id: (*n).to_string(),
                task_ref: crate::operators::TaskRef::stub(),
                retry: Default::default(),
                timeout_secs: None,
                inputs: inputs.iter().map(|s| (*s).to_string()).collect(),
                outputs: outputs.iter().map(|s| (*s).to_string()).collect(),
            })
            .collect();
        d.edges = edges
            .iter()
            .map(|(f, t)| Edge {
                from: (*f).to_string(),
                to: (*t).to_string(),
            })
            .collect();
        d.version_hash = d.compute_version_hash();
        Arc::new(d)
    }

    fn diamond(id: &str) -> Arc<DagDef> {
        dag(
            id,
            &[
                ("a", &[], &[]),
                ("b", &[], &[]),
                ("c", &[], &[]),
                ("d", &[], &[]),
            ],
            &[("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")],
        )
    }

    fn start(mock: MockExecutor) -> (DriverHandle, Arc<MockExecutor>, Arc<TestClock>) {
        let core = Core::new(Caps {
            pipe: 8,
            dag: 8,
            run: 16,
            task: 64,
        })
        .unwrap();
        let mock = Arc::new(mock);
        let clock = Arc::new(TestClock::new(1_000));
        let h = spawn(core, mock.clone(), clock.clone());
        (h, mock, clock)
    }

    async fn outcome(rx: oneshot::Receiver<RunResult>) -> RunOutcome {
        tokio::time::timeout(Duration::from_secs(10), rx)
            .await
            .expect("run finished")
            .expect("waiter kept")
            .outcome
    }

    /// Slice 1b: a single hanging node `a` of DAG `one`, dispatched; returns its key.
    async fn one_dispatched(h: &DriverHandle) -> (TaskKey, oneshot::Receiver<RunResult>) {
        let mut ev = h.subscribe();
        h.input(Input::Register(dag("one", &[("a", &[], &[])], &[])))
            .await
            .unwrap();
        let done = h.trigger("one", [3; 16]).await.unwrap();
        let attempt = loop {
            if let Event::TaskDispatched { attempt, .. } = ev.recv().await.unwrap() {
                break attempt;
            }
        };
        let key = TaskKey {
            run_id: [3; 16],
            node_id: "a".into(),
            attempt,
        };
        (key, done)
    }

    fn cancel_reason(m: &proto::SchedulerMsg) -> Option<proto::CancelReason> {
        match &m.msg {
            Some(proto::scheduler_msg::Msg::Cancel(c)) => {
                proto::CancelReason::try_from(c.reason).ok()
            }
            _ => None,
        }
    }

    fn succeeded() -> SessionReport {
        SessionReport::Succeeded {
            outputs_json: "{}".into(),
        }
    }

    /// Slice 1b tests #2 and #3: the connection dies before its Ack; the operator
    /// reconnects and resends. The new Hello finds the task finished (Cancel
    /// UNKNOWN_TASK), and the duplicate terminal is dropped by the driver (the
    /// first terminal took its route) and re-acked on the new reply. The slot stays held: the session doesn't release it.
    #[tokio::test]
    async fn a_resent_terminal_after_reconnect_is_reacked_not_reapplied() {
        let mock = MockExecutor::new().with("a", MockBehavior::HangUntilCancelled);
        let (h, _, _) = start(mock);
        let (key, done) = one_dispatched(&h).await;
        let (tx1, mut rx1) = session::Reply::channel(16);
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 1,
            reply: tx1.clone(),
        });
        h.session(SessionMsg::Report {
            key: key.clone(),
            seq: 2,
            report: succeeded(),
            reply: tx1,
        });
        assert_eq!(outcome(done).await, RunOutcome::Succeeded);
        let first = rx1.recv().await.unwrap();
        assert_eq!(
            first,
            session::ack(2),
            "no Cancel for a live Hello, then the ack"
        );
        // Connection 1 is gone before the operator saw the ack.
        h.session(SessionMsg::Closed {
            key: key.clone(),
            conn: 1,
        });
        let (tx2, mut rx2) = session::Reply::channel(16);
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 2,
            reply: tx2.clone(),
        });
        h.session(SessionMsg::Report {
            key: key.clone(),
            seq: 2,
            report: succeeded(),
            reply: tx2,
        });
        let hello_answer = rx2.recv().await.unwrap();
        assert_eq!(
            cancel_reason(&hello_answer),
            Some(proto::CancelReason::UnknownTask)
        );
        assert_eq!(rx2.recv().await.unwrap(), session::ack(2), "re-acked");
        // The executor future still hangs, so its slot is still held.
        assert_eq!(h.stats().late_reports.load(Ordering::Relaxed), 0);
    }

    /// Sibilla 008 / Livia 021: the session terminal settles the verdict but the
    /// slot stays held until the v1 executor future resolves; then it's freed
    /// (the future's own result is a late report: the run's rows are gone).
    #[tokio::test]
    async fn a_session_terminal_keeps_the_slot_until_the_future_resolves() {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mock = MockExecutor::new().with("a", MockBehavior::Gate(gate.clone()));
        let (h, _, _) = start(mock);
        h.input(Input::SetBudget { slots: 1 }).await.unwrap();
        let (key, done) = one_dispatched(&h).await;
        let (tx, mut rx) = session::Reply::channel(16);
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 1,
            reply: tx.clone(),
        });
        h.session(SessionMsg::Report {
            key,
            seq: 2,
            report: succeeded(),
            reply: tx,
        });
        assert_eq!(
            outcome(done).await,
            RunOutcome::Succeeded,
            "verdict from the session"
        );
        assert_eq!(rx.recv().await.unwrap(), session::ack(2));
        // Another DAG needs the one slot: it waits while `a`'s future still runs.
        h.input(Input::Register(dag("two", &[("b", &[], &[])], &[])))
            .await
            .unwrap();
        let two = h.trigger("two", [4; 16]).await.unwrap();
        let mut two = Box::pin(two);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut two)
                .await
                .is_err(),
            "the slot is still held"
        );
        gate.add_permits(1); // `a`'s future resolves: Released
        let r = tokio::time::timeout(Duration::from_secs(10), two)
            .await
            .expect("freed")
            .expect("waiter kept");
        assert_eq!(r.outcome, RunOutcome::Succeeded);
        h.quiesce().await;
        assert_eq!(
            h.stats().late_reports.load(Ordering::Relaxed),
            1,
            "the future's result"
        );
    }

    /// #48 (Livia 017.1, Sibilla 019): a gone process plus the *current* session's
    /// close fails the attempt at once with `OperatorExited`; a close from a
    /// superseded connection doesn't short-cut the grace.
    #[tokio::test]
    async fn the_current_sessions_close_concludes_a_gone_process() {
        let mock = MockExecutor::new().with("a", MockBehavior::HangUntilCancelled);
        let (h, _, _) = start(mock);
        let (key, done) = one_dispatched(&h).await;
        // A fresh core's first run gets the first task block: node 0 is row 0.
        let task = Handle {
            idx: 0,
            generation: 0,
        };
        let (tx1, _rx1) = session::Reply::channel(16);
        let (tx2, _rx2) = session::Reply::channel(16);
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 1,
            reply: tx1,
        });
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 2,
            reply: tx2,
        });
        h.session(SessionMsg::Closed {
            key: key.clone(),
            conn: 1,
        }); // superseded
        h.input(Input::Released {
            task,
            attempt: key.attempt,
        })
        .await
        .unwrap();
        let mut done = Box::pin(done);
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut done)
                .await
                .is_err(),
            "the grace still runs: the open session may yet deliver"
        );
        h.session(SessionMsg::Closed { key, conn: 2 });
        let r = tokio::time::timeout(Duration::from_secs(10), done)
            .await
            .expect("concluded at once")
            .expect("waiter kept");
        assert_eq!(r.outcome, RunOutcome::Failed);
        let f = r.first_failure.expect("a cause");
        assert_eq!(f.node_id, "a");
        assert!(
            matches!(
                f.cause,
                FailureCause::Executor(ExecutorError::OperatorExited { .. })
            ),
            "{:?}",
            f.cause
        );
    }

    /// Slice 1b test #4: a second connection with the same Hello replaces the
    /// first; the old stream gets Cancel{SUPERSEDED}, the new one nothing.
    #[tokio::test]
    async fn a_second_hello_supersedes_the_first() {
        let mock = MockExecutor::new().with("a", MockBehavior::HangUntilCancelled);
        let (h, _, _) = start(mock);
        let (key, _done) = one_dispatched(&h).await;
        let (tx1, mut rx1) = session::Reply::channel(16);
        let (tx2, mut rx2) = session::Reply::channel(16);
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 1,
            reply: tx1,
        });
        h.session(SessionMsg::Hello {
            key: key.clone(),
            conn: 2,
            reply: tx2.clone(),
        });
        // A stale Closed from connection 1 must not drop connection 2.
        h.session(SessionMsg::Closed {
            key: key.clone(),
            conn: 1,
        });
        h.session(SessionMsg::Report {
            key: key.clone(),
            seq: 2,
            report: SessionReport::Started,
            reply: tx2,
        });
        let old = rx1.recv().await.unwrap();
        assert_eq!(cancel_reason(&old), Some(proto::CancelReason::Superseded));
        assert_eq!(
            rx2.recv().await.unwrap(),
            session::ack(2),
            "no Cancel on the new one"
        );
    }

    /// Also defect 8: the mock finishes at once, and the waiter still sees it.
    #[tokio::test]
    async fn diamond_runs_to_completion() {
        let (h, mock, _) = start(MockExecutor::new());
        h.input(Input::Register(diamond("d"))).await.unwrap();
        let done = h.trigger("d", [1; 16]).await.unwrap();
        assert_eq!(outcome(done).await, RunOutcome::Succeeded);
        let order = mock.dispatch_order();
        assert_eq!(order.first().map(String::as_str), Some("a"));
        assert_eq!(order.last().map(String::as_str), Some("d"));
    }

    /// Pin 1 and fail-fast with a long sibling: the sibling is cancelled through its
    /// token and its own `Cancelled` is the one terminal the core sees.
    #[tokio::test]
    async fn fail_fast_cancels_the_long_sibling() {
        let mock = MockExecutor::new()
            .with("b", MockBehavior::Fail { code: 1 })
            .with("c", MockBehavior::HangUntilCancelled);
        let (h, mock, _) = start(mock);
        h.input(Input::Register(diamond("d"))).await.unwrap();
        let done = h.trigger("d", [1; 16]).await.unwrap();
        assert_eq!(outcome(done).await, RunOutcome::Failed);
        assert!(
            !mock.dispatch_order().iter().any(|n| n == "d"),
            "d was skipped"
        );
        h.quiesce().await;
        assert_eq!(h.stats().late_reports.load(Ordering::Relaxed), 0);
    }

    /// Pin 2 (per 053): with an executor that doesn't contain panics, a panic is
    /// counted, its slot stays held, the driver keeps going.
    #[tokio::test]
    async fn a_panicking_executor_leaks_its_slot_and_the_driver_survives() {
        let mock = MockExecutor::new()
            .with("boom", MockBehavior::Panic)
            .with_leaky_panics();
        let (h, _, _) = start(mock);
        h.input(Input::Register(dag("p", &[("boom", &[], &[])], &[])))
            .await
            .unwrap();
        h.input(Input::Register(dag("q", &[("fine", &[], &[])], &[])))
            .await
            .unwrap();
        let _stuck = h.trigger("p", [1; 16]).await.unwrap();
        h.quiesce().await;
        assert_eq!(h.stats().panics_leaked.load(Ordering::Relaxed), 1);
        let done = h.trigger("q", [2; 16]).await.unwrap();
        assert_eq!(outcome(done).await, RunOutcome::Succeeded);
    }

    /// Livia 064: a trigger that SKIP turns away is an error, so no waiter is left
    /// behind to hang.
    #[tokio::test]
    async fn a_skipped_trigger_errors_and_leaves_no_waiter() {
        use crate::scheduler::core::Limits;
        use crate::scheduler::region::Overlap;

        let mock = MockExecutor::new().with("s", MockBehavior::HangUntilCancelled);
        let (h, _, _) = start(mock);
        h.input(Input::Register(dag("s", &[("s", &[], &[])], &[])))
            .await
            .unwrap();
        h.input(Input::SetLimits {
            dag_id: "s".into(),
            limits: Limits {
                max_active: 1,
                max_queued: 1,
                overlap: Overlap::SKIP,
            },
        })
        .await
        .unwrap();
        let first = h.trigger("s", [1; 16]).await.unwrap();
        let second = h.trigger("s", [2; 16]).await;
        assert_eq!(second.unwrap_err(), CoreError::Overlap("s".into()));
        h.input(Input::Cancel { run_id: [1; 16] }).await.unwrap();
        assert_eq!(outcome(first).await, RunOutcome::Cancelled);
    }

    /// Pin 4: a caller that drops its reply doesn't hurt the driver, and the input
    /// still applies.
    #[tokio::test]
    async fn a_dropped_reply_still_applies() {
        let (h, _, _) = start(MockExecutor::new());
        let (reply, rx) = oneshot::channel();
        drop(rx);
        h.tx.send(Command::Input {
            input: Input::Register(diamond("d")),
            waiter: None,
            reply,
        })
        .unwrap();
        h.quiesce().await;
        let done = h.trigger("d", [1; 16]).await.unwrap();
        assert_eq!(outcome(done).await, RunOutcome::Succeeded);
    }

    /// Pin 5 and Livia 058: a payload that can't be built fails the attempt as an
    /// input, without a retry and without reaching the executor.
    #[tokio::test]
    async fn an_unbuildable_payload_fails_the_run_without_retry() {
        let y: HashMap<String, serde_json::Value> =
            [("y".to_string(), serde_json::json!(1))].into();
        let mock = MockExecutor::new()
            .with("b", MockBehavior::Succeed(y.clone()))
            .with("c", MockBehavior::Succeed(y));
        let (h, mock, _) = start(mock);
        let mut d = (*dag(
            "d",
            &[
                ("a", &[], &[]),
                ("b", &[], &["y"]),
                ("c", &[], &["y"]),
                ("d", &["y"], &[]),
            ],
            &[("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")],
        ))
        .clone();
        d.nodes[3].retry.max_attempts = 3;
        d.version_hash = d.compute_version_hash();
        h.input(Input::Register(Arc::new(d))).await.unwrap();
        let done = h.trigger("d", [1; 16]).await.unwrap();
        assert_eq!(outcome(done).await, RunOutcome::Failed);
        assert!(!mock.dispatch_order().iter().any(|n| n == "d"));
    }

    /// Pin 7: an armed far-future timer doesn't block quiesce; moving the clock
    /// fires it and the retry runs.
    #[tokio::test]
    async fn quiesce_ignores_armed_timers_and_the_clock_fires_them() {
        let mock = MockExecutor::new().with("r", MockBehavior::Fail { code: 1 });
        let (h, mock, clock) = start(mock);
        let mut d = (*dag("r", &[("r", &[], &[])], &[])).clone();
        d.nodes[0].retry.max_attempts = 2;
        d.nodes[0].retry.delay_secs = 3_600;
        d.version_hash = d.compute_version_hash();
        h.input(Input::Register(Arc::new(d))).await.unwrap();
        let done = h.trigger("r", [1; 16]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), h.quiesce())
            .await
            .expect("quiesce returned with a timer armed");
        assert_eq!(mock.dispatch_order().len(), 1, "the retry waits");
        clock.advance(3_600_000);
        assert_eq!(outcome(done).await, RunOutcome::Failed);
        assert_eq!(mock.dispatch_order().len(), 2, "one retry ran");
    }

    /// Livia 104: every kind of panic payload gives a message.
    #[test]
    fn panic_message_reads_every_payload_kind() {
        let catch = |f: fn()| std::panic::catch_unwind(f).unwrap_err();
        let formatted = catch(|| panic!("{}", 1));
        let literal = catch(|| panic!("lit"));
        let other = catch(|| std::panic::panic_any(5));
        assert_eq!(super::panic_message(formatted), "1");
        assert_eq!(super::panic_message(literal), "lit");
        assert_eq!(super::panic_message(other), "non-string panic payload");
    }
}
