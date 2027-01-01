//! The public face of the new scheduler (design/09 §Public API), first slice:
//! build one, register DAGs, trigger runs and wait for them, cancel, quiesce, and
//! read counters, shut down. The event stream comes next.
//!
//! ```ignore
//! let s = SchedulerBuilder::new(executor).build().await?;
//! s.register(dag).await?;
//! let run = s.trigger("etl").await?;
//! let outcome = run.wait().await;
//! ```

use std::io;
use std::sync::Arc;

use tokio::sync::oneshot;

use super::clock::{Clock, SystemClock};
use super::core::{Core, CoreError, Input, Limits};
use super::driver::{self, DriverHandle};
use super::tables::Caps;
use crate::dag::DagDef;
use crate::executor::Executor;

/// Configures and starts a [`Scheduler`].
pub struct SchedulerBuilder {
    executor: Arc<dyn Executor>,
    clock: Arc<dyn Clock>,
    caps: Caps,
    max_dispatched: Option<u32>,
}

impl SchedulerBuilder {
    /// Wall-clock time, room for 64 pipelines, 256 live runs and 8192 task rows,
    /// and no cap on concurrently dispatched tasks.
    pub fn new(executor: Arc<dyn Executor>) -> Self {
        Self {
            executor,
            clock: Arc::new(SystemClock),
            caps: Caps {
                pipe: 64,
                dag: 64,
                run: 256,
                task: 8192,
            },
            max_dispatched: None,
        }
    }

    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Table sizes (fixed for the scheduler's life).
    pub fn caps(mut self, caps: Caps) -> Self {
        self.caps = caps;
        self
    }

    /// At most `n` tasks dispatched at once, across all runs.
    pub fn max_dispatched(mut self, n: u32) -> Self {
        self.max_dispatched = Some(n);
        self
    }

    /// Starts the scheduler's driver task. Needs a tokio runtime.
    pub async fn build(self) -> io::Result<Scheduler> {
        let core = Core::new(self.caps)?;
        let driver = driver::spawn(core, self.executor, self.clock);
        if let Some(slots) = self.max_dispatched {
            driver
                .input(Input::SetBudget { slots })
                .await
                .expect("SetBudget never fails");
        }
        Ok(Scheduler { driver })
    }
}

/// A running scheduler. Cheap to clone; it stops when the last clone is dropped.
///
/// **Call [`Scheduler::shutdown`] and await it before the tokio runtime exits.**
/// Dropping is only a safety net: it cancels in the background, so if the runtime
/// is shutting down too (say, at the end of `#[tokio::main]`), the executor's
/// supervisor tasks are killed partway through stopping their process groups,
/// and those groups are orphaned.
#[derive(Clone)]
pub struct Scheduler {
    driver: DriverHandle,
}

/// Counters for things that need a human's attention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Stats {
    /// Attempts whose executor panicked. Each holds its dispatch slot, and its run
    /// stays unfinished until a restart: nothing proves its processes are gone.
    pub stuck_attempts: u64,
    /// Process groups that took longer than the kill limit to disappear.
    pub cancel_overruns: u64,
    /// Executor reports for attempts the core had already written off.
    pub late_reports: u64,
}

impl Scheduler {
    pub async fn register(&self, dag: DagDef) -> Result<(), CoreError> {
        self.driver.input(Input::Register(Arc::new(dag))).await
    }

    pub async fn set_limits(&self, dag_id: &str, limits: Limits) -> Result<(), CoreError> {
        self.driver
            .input(Input::SetLimits {
                dag_id: dag_id.to_string(),
                limits,
            })
            .await
    }

    /// Starts (or queues) a manual run of `dag_id`.
    pub async fn trigger(&self, dag_id: &str) -> Result<RunHandle, CoreError> {
        let run_id = RunId(*uuid::Uuid::new_v4().as_bytes());
        let done = self.driver.trigger(dag_id, run_id.0).await?;
        Ok(RunHandle { run_id, done })
    }

    /// Stops a queued or running run. It finishes as `Cancelled` once its
    /// in-flight tasks have stopped.
    pub async fn cancel(&self, run_id: RunId) -> Result<(), CoreError> {
        self.driver.input(Input::Cancel { run_id: run_id.0 }).await
    }

    /// Returns once nothing is queued or running (armed timers don't count).
    pub async fn quiesce(&self) {
        self.driver.quiesce().await;
    }

    /// Abort: cancels every run, refuses new calls (`ShuttingDown`), and returns
    /// once every in-flight attempt has stopped (with `LocalExecutor`, once each
    /// attempt's process group is gone). Runs finish as `Cancelled`. Dropping the
    /// last `Scheduler` clone does the same in the background, but only while the
    /// runtime is still running, so await this before the runtime exits.
    pub async fn shutdown(&self) {
        self.driver.shutdown().await;
    }

    /// Drain: refuses new calls except `cancel` (`ShuttingDown`), lets every
    /// queued and running run finish, retries included, then stops. Never
    /// returns while an attempt is stuck (see [`Stats::stuck_attempts`]); call
    /// `shutdown` to turn a drain into an abort. After the scheduler has
    /// stopped, `drain` returns at once.
    pub async fn drain(&self) {
        self.driver.drain().await;
    }

    /// Run and task events from now on. The channel is bounded; a subscriber
    /// that falls behind gets `RecvError::Lagged(n)` and loses the oldest
    /// events, and the scheduler never waits for it. Once the scheduler has
    /// stopped (`shutdown`, `drain`, or the last clone dropped), `recv` returns
    /// `RecvError::Closed`, so `while let Ok(e) = rx.recv().await` ends.
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Event> {
        self.driver.subscribe()
    }

    /// Whether the scheduler has stopped: shut down, drained, or its tokio
    /// runtime is gone. A stopped scheduler refuses every call.
    pub fn is_stopped(&self) -> bool {
        self.driver.is_closed()
    }

    pub fn stats(&self) -> Stats {
        use std::sync::atomic::Ordering::Relaxed;
        let d = self.driver.stats();
        Stats {
            stuck_attempts: d.panics_leaked.load(Relaxed),
            cancel_overruns: crate::executor::cancel_overruns(),
            late_reports: d.late_reports.load(Relaxed),
        }
    }
}

pub use super::core::RunOutcome;
pub use super::driver::{FailureCause, RunResult, TaskFailure};
pub use super::events::{Event, RunId};

/// One triggered run.
pub struct RunHandle {
    run_id: RunId,
    done: oneshot::Receiver<RunResult>,
}

impl RunHandle {
    pub fn run_id(&self) -> RunId {
        self.run_id
    }

    /// Waits for the run to finish. `None` if the scheduler stopped first. A run
    /// with a stuck attempt (see [`Stats::stuck_attempts`]) never finishes.
    pub async fn wait(self) -> Option<RunResult> {
        self.done.await.ok()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::dag::{Edge, Node};
    use crate::scheduler::clock::TestClock;
    use crate::testing::{MockBehavior, MockExecutor};

    fn dag(id: &str, nodes: &[&str], edges: &[(&str, &str)]) -> DagDef {
        let mut d = DagDef::new(id);
        d.nodes = nodes
            .iter()
            .map(|n| Node {
                id: (*n).to_string(),
                task_ref: crate::operators::TaskRef::stub(),
                retry: Default::default(),
                timeout_secs: None,
                inputs: vec![],
                outputs: vec![],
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
        d
    }

    async fn scheduler(mock: MockExecutor) -> Scheduler {
        SchedulerBuilder::new(Arc::new(mock))
            .clock(Arc::new(TestClock::new(1_000)))
            .max_dispatched(4)
            .build()
            .await
            .unwrap()
    }

    async fn wait(run: RunHandle) -> Option<RunOutcome> {
        full(run).await.map(|r| r.outcome)
    }

    async fn full(run: RunHandle) -> Option<RunResult> {
        tokio::time::timeout(Duration::from_secs(10), run.wait())
            .await
            .expect("run finished in time")
    }

    #[tokio::test]
    async fn trigger_and_wait() {
        let s = scheduler(MockExecutor::new()).await;
        s.register(dag("d", &["a", "b"], &[("a", "b")]))
            .await
            .unwrap();
        let run = s.trigger("d").await.unwrap();
        let id = run.run_id().to_string();
        assert_eq!(id.len(), 32);
        assert!(
            id.bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_eq!(wait(run).await, Some(RunOutcome::Succeeded));
        assert_eq!(
            s.stats(),
            Stats {
                cancel_overruns: s.stats().cancel_overruns,
                ..Stats::default()
            }
        );
    }

    #[tokio::test]
    async fn unknown_dag_is_an_error() {
        let s = scheduler(MockExecutor::new()).await;
        assert_eq!(
            s.trigger("nope").await.err(),
            Some(CoreError::UnknownDag("nope".into()))
        );
    }

    #[tokio::test]
    async fn cancel_stops_a_running_run() {
        let s = scheduler(MockExecutor::new().with("h", MockBehavior::HangUntilCancelled)).await;
        s.register(dag("d", &["h"], &[])).await.unwrap();
        let run = s.trigger("d").await.unwrap();
        s.cancel(run.run_id()).await.unwrap();
        assert_eq!(wait(run).await, Some(RunOutcome::Cancelled));
    }

    #[tokio::test]
    async fn a_stuck_attempt_shows_in_stats() {
        let mock = MockExecutor::new().with("p", MockBehavior::Panic);
        let s = scheduler(mock.with_leaky_panics()).await;
        s.register(dag("d", &["p"], &[])).await.unwrap();
        let _run = s.trigger("d").await.unwrap();
        s.quiesce().await;
        assert_eq!(s.stats().stuck_attempts, 1);
    }

    async fn hanging() -> (Scheduler, Arc<MockExecutor>) {
        let mock = Arc::new(MockExecutor::new().with("h", MockBehavior::HangUntilCancelled));
        let s = SchedulerBuilder::new(mock.clone())
            .clock(Arc::new(TestClock::new(1_000)))
            .build()
            .await
            .unwrap();
        s.register(dag("d", &["h"], &[])).await.unwrap();
        (s, mock)
    }

    /// Waits until the hanging attempt has reached the executor. (Not `quiesce`: it
    /// waits for in-flight attempts, and this one only ends when cancelled.)
    async fn started(mock: &MockExecutor) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while mock.dispatch_order().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the attempt was dispatched");
    }

    #[tokio::test]
    async fn shutdown_cancels_runs_and_waits_for_attempts() {
        let (s, mock) = hanging().await;
        let run = s.trigger("d").await.unwrap();
        started(&mock).await;
        // An attempt is running. Shutdown fires its token and waits for its report.
        tokio::time::timeout(Duration::from_secs(10), s.shutdown())
            .await
            .expect("shutdown returned");
        assert_eq!(mock.cancelled(), 1);
        assert_eq!(wait(run).await, Some(RunOutcome::Cancelled));
        assert_eq!(s.trigger("d").await.err(), Some(CoreError::ShuttingDown));
        s.quiesce().await; // a stopped scheduler is trivially quiet
    }

    /// Livia 067: dropping the scheduler must not leave attempts running.
    #[tokio::test]
    async fn dropping_the_scheduler_cancels_running_attempts() {
        let (s, mock) = hanging().await;
        let run = s.trigger("d").await.unwrap();
        started(&mock).await;
        drop(s);
        assert_eq!(wait(run).await, Some(RunOutcome::Cancelled));
        assert_eq!(mock.cancelled(), 1, "the token fired");
    }

    #[tokio::test]
    async fn drain_lets_runs_finish_and_refuses_new_ones() {
        let s = scheduler(MockExecutor::new()).await;
        s.register(dag("d", &["a", "b"], &[("a", "b")]))
            .await
            .unwrap();
        let run = s.trigger("d").await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), s.drain())
            .await
            .expect("drain returned");
        assert_eq!(wait(run).await, Some(RunOutcome::Succeeded));
        assert_eq!(s.trigger("d").await.err(), Some(CoreError::ShuttingDown));
    }

    #[tokio::test]
    async fn cancel_still_works_while_draining_and_shutdown_aborts_a_drain() {
        let (s, mock) = hanging().await;
        let run = s.trigger("d").await.unwrap();
        started(&mock).await;
        let drainer = s.clone();
        let drain = tokio::spawn(async move { drainer.drain().await });
        // The hanging attempt keeps the drain open.
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!drain.is_finished());
        assert_eq!(s.trigger("d").await.err(), Some(CoreError::ShuttingDown));
        s.cancel(run.run_id()).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .expect("drain returned after cancel")
            .unwrap();
        assert_eq!(wait(run).await, Some(RunOutcome::Cancelled));

        let (s, mock) = hanging().await;
        let run = s.trigger("d").await.unwrap();
        started(&mock).await;
        let drainer = s.clone();
        let drain = tokio::spawn(async move { drainer.drain().await });
        tokio::time::timeout(Duration::from_secs(10), s.shutdown())
            .await
            .expect("shutdown returned");
        drain.await.unwrap();
        assert_eq!(wait(run).await, Some(RunOutcome::Cancelled));
    }

    /// Livia 072: a drain waits through retry backoff, and the retry runs.
    #[tokio::test]
    async fn drain_waits_through_a_retry_backoff() {
        let mock =
            Arc::new(MockExecutor::new().with("r", MockBehavior::FailFirst { times: 1, code: 1 }));
        let clock = Arc::new(TestClock::new(1_000));
        let s = SchedulerBuilder::new(mock.clone())
            .clock(clock.clone())
            .build()
            .await
            .unwrap();
        let mut d = dag("d", &["r"], &[]);
        d.nodes[0].retry.max_attempts = 2;
        d.nodes[0].retry.delay_secs = 60;
        d.version_hash = d.compute_version_hash();
        s.register(d).await.unwrap();
        let run = s.trigger("d").await.unwrap();
        s.quiesce().await; // first attempt failed, retry timer armed
        assert_eq!(mock.dispatch_order().len(), 1);
        let drainer = s.clone();
        let drain = tokio::spawn(async move { drainer.drain().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!drain.is_finished(), "the drain waits for the retry");
        clock.advance(60_000);
        tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .expect("drain returned after the retry")
            .unwrap();
        assert_eq!(wait(run).await, Some(RunOutcome::Succeeded));
        assert_eq!(mock.dispatch_order().len(), 2);
        s.drain().await; // already stopped: returns at once
    }

    /// 5c: a subscriber sees the run's transitions in order, and (Livia 078)
    /// the id the executor gets is the id the handle prints.
    #[tokio::test]
    async fn events_follow_a_run() {
        let mock = Arc::new(MockExecutor::new());
        let s = SchedulerBuilder::new(mock.clone())
            .clock(Arc::new(TestClock::new(1_000)))
            .build()
            .await
            .unwrap();
        s.register(dag("d", &["a", "b"], &[("a", "b")]))
            .await
            .unwrap();
        let mut events = s.subscribe();
        let run = s.trigger("d").await.unwrap();
        let run_id = run.run_id();
        assert_eq!(wait(run).await, Some(RunOutcome::Succeeded));
        let mut seen = Vec::new();
        while let Ok(e) = events.try_recv() {
            seen.push(e);
        }
        // Capacity is free, so the run starts at once: no RunQueued.
        assert_eq!(seen.first(), Some(&Event::RunStarted { run_id }));
        assert!(!seen.contains(&Event::RunQueued { run_id }));
        let dispatched: Vec<u16> = seen
            .iter()
            .filter_map(|e| match e {
                Event::TaskDispatched {
                    node, run_id: r, ..
                } if *r == run_id => Some(*node),
                _ => None,
            })
            .collect();
        assert_eq!(dispatched, vec![0, 1]);
        assert_eq!(
            seen.last(),
            Some(&Event::RunFinished {
                run_id,
                outcome: RunOutcome::Succeeded
            })
        );
        for p in mock.dispatched() {
            assert_eq!(p.ctx.run_id, run_id.to_string());
        }
    }

    #[tokio::test]
    async fn a_slow_subscriber_lags_and_the_scheduler_does_not_wait() {
        let s = scheduler(MockExecutor::new()).await;
        s.register(dag("d", &["a"], &[])).await.unwrap();
        let mut events = s.subscribe();
        // A one-node run emits 3 events (started, dispatched, finished), so
        // CAPACITY runs overflow the buffer whatever the exact count.
        let runs = crate::scheduler::events::CAPACITY;
        for _ in 0..runs {
            let run = s.trigger("d").await.unwrap();
            assert_eq!(wait(run).await, Some(RunOutcome::Succeeded));
        }
        assert!(matches!(
            events.try_recv(),
            Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
        ));
    }

    /// Livia 081: the stream closes when the scheduler stops, so a
    /// `while let Ok(e) = rx.recv().await` loop ends.
    async fn closed(mut rx: tokio::sync::broadcast::Receiver<Event>) {
        use tokio::sync::broadcast::error::RecvError;
        let end = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match rx.recv().await {
                    Ok(_) => continue, // drain what's buffered
                    Err(RecvError::Lagged(_)) => continue,
                    Err(RecvError::Closed) => break,
                }
            }
        })
        .await;
        assert!(end.is_ok(), "the event stream closed");
    }

    #[tokio::test]
    async fn the_event_stream_closes_after_shutdown() {
        let s = scheduler(MockExecutor::new()).await;
        s.register(dag("d", &["a"], &[])).await.unwrap();
        let rx = s.subscribe();
        let run = s.trigger("d").await.unwrap();
        assert_eq!(wait(run).await, Some(RunOutcome::Succeeded));
        s.shutdown().await;
        closed(rx).await;
        closed(s.subscribe()).await; // subscribing after the stop: already closed
    }

    #[tokio::test]
    async fn the_event_stream_closes_after_drain() {
        let s = scheduler(MockExecutor::new()).await;
        s.register(dag("d", &["a"], &[])).await.unwrap();
        let rx = s.subscribe();
        let _run = s.trigger("d").await.unwrap();
        s.drain().await;
        closed(rx).await;
        closed(s.subscribe()).await;
    }

    /// 6a: the result carries each node's outputs.
    #[tokio::test]
    async fn the_result_has_outputs_by_node() {
        let out = std::collections::HashMap::from([("n".to_string(), serde_json::json!(7))]);
        let s = scheduler(MockExecutor::new().with("a", MockBehavior::Succeed(out))).await;
        s.register(dag("d", &["a", "b"], &[("a", "b")]))
            .await
            .unwrap();
        let r = full(s.trigger("d").await.unwrap()).await.unwrap();
        assert_eq!(r.outcome, RunOutcome::Succeeded);
        assert!(r.first_failure.is_none());
        assert_eq!(r.outputs["a"].outputs["n"], serde_json::json!(7));
        assert!(r.outputs.contains_key("b"));
    }

    /// 6a + Livia 089: the first failure keeps the executor's own error, and
    /// nothing is left behind once runs finish.
    #[tokio::test]
    async fn the_first_failure_keeps_the_executor_error_and_nothing_leaks() {
        let s = scheduler(MockExecutor::new().with("a", MockBehavior::Fail { code: 3 })).await;
        s.register(dag("d", &["a", "b"], &[("a", "b")]))
            .await
            .unwrap();
        for _ in 0..5 {
            let r = full(s.trigger("d").await.unwrap()).await.unwrap();
            assert_eq!(r.outcome, RunOutcome::Failed);
            let f = r.first_failure.expect("a failure");
            assert_eq!(f.node_id, "a");
            assert!(matches!(
                f.cause,
                FailureCause::Executor(crate::executor::ExecutorError::TaskFailed { code: 3, .. })
            ));
            assert!(!r.outputs.contains_key("b"));
        }
        s.quiesce().await;
        let pending = || {
            s.driver
                .stats()
                .pending_results
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        assert_eq!(pending(), 0);
        // A cancelled run's partial result goes too.
        let (h, mock) = hanging().await;
        let run = h.trigger("d").await.unwrap();
        started(&mock).await;
        h.cancel(run.run_id()).await.unwrap();
        let r = full(run).await.unwrap();
        assert_eq!(r.outcome, RunOutcome::Cancelled);
        assert!(r.first_failure.is_none(), "a stop is not a failure");
        h.quiesce().await;
        assert_eq!(
            h.driver
                .stats()
                .pending_results
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    /// Livia 094: a success that arrives after the deadline is a timeout. No
    /// TaskSucceeded event, no outputs, and the cause says TimedOut.
    #[tokio::test]
    async fn a_late_success_after_the_deadline_is_a_timeout() {
        let mock = Arc::new(MockExecutor::new().with("t", MockBehavior::SucceedWhenCancelled));
        let clock = Arc::new(TestClock::new(1_000));
        let s = SchedulerBuilder::new(mock.clone())
            .clock(clock.clone())
            .build()
            .await
            .unwrap();
        let mut d = dag("d", &["t"], &[]);
        d.nodes[0].timeout_secs = Some(1);
        d.version_hash = d.compute_version_hash();
        s.register(d).await.unwrap();
        let mut events = s.subscribe();
        let run = s.trigger("d").await.unwrap();
        started(&mock).await;
        clock.advance(2_000);
        let r = full(run).await.unwrap();
        assert_eq!(r.outcome, RunOutcome::Failed);
        assert!(r.outputs.is_empty(), "the late success is not an output");
        let f = r.first_failure.expect("a cause");
        assert_eq!(f.node_id, "t");
        assert!(matches!(f.cause, FailureCause::TimedOut));
        let mut seen = Vec::new();
        while let Ok(e) = events.try_recv() {
            seen.push(e);
        }
        assert!(
            !seen
                .iter()
                .any(|e| matches!(e, Event::TaskSucceeded { .. }))
        );
        assert!(seen.iter().any(|e| matches!(
            e,
            Event::TaskFailed { code, .. } if *code == crate::scheduler::core::error_code::TIMED_OUT
        )));
    }

    /// Livia 094: a run that succeeds after a retry has no first_failure.
    #[tokio::test]
    async fn success_after_a_retry_has_no_first_failure() {
        let s =
            scheduler(MockExecutor::new().with("r", MockBehavior::FailFirst { times: 1, code: 1 }))
                .await;
        let mut d = dag("d", &["r"], &[]);
        d.nodes[0].retry.max_attempts = 2;
        d.version_hash = d.compute_version_hash();
        s.register(d).await.unwrap();
        let r = full(s.trigger("d").await.unwrap()).await.unwrap();
        assert_eq!(r.outcome, RunOutcome::Succeeded);
        assert!(r.first_failure.is_none());
        assert!(r.outputs.contains_key("r"));
    }

    /// Livia 089 point 2: two concurrent `register`s of one dag_id; exactly one
    /// wins. The core checks and inserts in one tick, so no wrapper lock is
    /// needed for the old `Scheduler`'s duplicate rejection.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_registers_of_one_id_admit_exactly_one() {
        let s = scheduler(MockExecutor::new()).await;
        for round in 0..20 {
            let id = format!("d{round}");
            let tasks: Vec<_> = (0..8)
                .map(|_| {
                    let (s, id) = (s.clone(), id.clone());
                    tokio::spawn(async move { s.register(dag(&id, &["a"], &[])).await })
                })
                .collect();
            let mut wins = 0;
            for t in tasks {
                match t.await.unwrap() {
                    Ok(()) => wins += 1,
                    Err(e) => assert_eq!(e, CoreError::DuplicateDagId(id.clone())),
                }
            }
            assert_eq!(wins, 1, "round {round}");
        }
    }

    /// Sibilla 090 + 102: with an executor that contains panics, a panic fails
    /// the run as Panicked, once, whatever the retry policy says.
    #[tokio::test]
    async fn a_contained_panic_fails_the_run_once_and_is_not_retried() {
        let mock = Arc::new(MockExecutor::new().with("p", MockBehavior::Panic));
        let s = SchedulerBuilder::new(mock.clone())
            .clock(Arc::new(TestClock::new(1_000)))
            .build()
            .await
            .unwrap();
        let mut d = dag("d", &["p", "after"], &[("p", "after")]);
        d.nodes[0].retry.max_attempts = 3;
        d.version_hash = d.compute_version_hash();
        s.register(d).await.unwrap();
        let r = full(s.trigger("d").await.unwrap()).await.unwrap();
        assert_eq!(r.outcome, RunOutcome::Failed);
        let f = r.first_failure.expect("a cause");
        assert_eq!(f.node_id, "p");
        assert!(
            matches!(&f.cause, FailureCause::Panicked(m) if m.contains("mock executor panicked")),
            "{:?}",
            f.cause
        );
        assert_eq!(
            mock.dispatch_order(),
            vec!["p".to_string()],
            "no retry, no successor"
        );
        assert_eq!(s.stats().stuck_attempts, 0);
    }
}
