//! v0.1 manual-trigger scheduler.
//!
//! Holds a registry of compiled DAGs and dispatches on-demand runs via
//! `trigger()`. Each triggered run executes as an independent tokio task.

pub mod alloc;
pub mod api;
pub mod blocks;
pub mod clock;
pub mod core;
pub mod driver;
pub mod events;
pub mod region;
pub mod tables;
pub mod timers;

use std::sync::Arc;

use dashmap::DashMap;
use tokio::sync::Mutex;

use self::tables::Caps;

use crate::dag::DagDef;
use crate::executor::{Executor, ExecutorError};
use crate::runner::{RunError, RunOutcome};

/// The v0.1 API over the new core ([`api::Scheduler`]). `new` and `register` stay
/// sync and need no runtime: the registry here is the old API's (it rejects a
/// taken `dag_id`, as before, and refuses more DAGs than the core has slots),
/// and the core is built and fed on the first `trigger`, inside the runtime.
/// If that runtime goes away, the core's driver stops with it; the next
/// `trigger` builds a new core on its own runtime. A DAG is registered in the core by the first
/// run that needs it; since a taken id is refused here, the core never sees two
/// versions of one id.
pub struct Scheduler {
    dags: DashMap<String, Arc<DagDef>>,
    executor: Arc<dyn Executor>,
    core: Arc<Mutex<Option<api::Scheduler>>>,
}

/// The wrapper's core. One pipeline and one DAG slot per registered DAG, so
/// `batch` can register a large directory; `register` refuses past this.
const CAPS: Caps = Caps {
    pipe: 1024,
    dag: 1024,
    run: 256,
    task: 8192,
};

// A run's task rows come in one block of at most MAX_NODES_PER_RUN rows, and
// the core refuses bigger DAGs (`TooManyNodes`) at register. So any DAG the
// core accepts fits in an empty task table: `TaskCapacity` always clears once
// other runs finish, and the wait in `run_on` can't hang on one huge DAG.
const _: () = assert!(self::region::MAX_NODES_PER_RUN as u32 <= CAPS.task);

#[derive(Debug, thiserror::Error)]
pub enum RegisterError {
    #[error("DAG '{0}' is already registered with the scheduler")]
    DuplicateDagId(String),
    /// Best-effort under concurrent `register`s: two threads racing at the
    /// limit can both get in, and the extra DAG then fails at `trigger`.
    #[error("scheduler is full: no free pipeline or DAG slot for '{0}' (limit {limit})", limit = CAPS.dag)]
    Full(String),
}

#[derive(Debug, thiserror::Error)]
pub enum TriggerError {
    #[error("DAG '{0}' is not registered with the scheduler")]
    UnknownDag(String),
}

impl Scheduler {
    pub fn new(executor: Arc<dyn Executor>) -> Self {
        Self {
            dags: DashMap::new(),
            executor,
            core: Arc::new(Mutex::new(None)),
        }
    }

    /// Registers a DAG under its `dag_id`, which must not already be taken.
    pub fn register(&self, dag: DagDef) -> Result<(), RegisterError> {
        let full = self.dags.len() >= CAPS.dag as usize;
        match self.dags.entry(dag.dag_id().to_string()) {
            dashmap::Entry::Occupied(e) => Err(RegisterError::DuplicateDagId(e.key().clone())),
            dashmap::Entry::Vacant(e) if full => Err(RegisterError::Full(e.key().clone())),
            dashmap::Entry::Vacant(e) => {
                e.insert(Arc::new(dag));
                Ok(())
            }
        }
    }

    /// Spawn a run task for `dag_id` and return a handle the caller can await.
    /// Needs a tokio runtime. A run keeps going if the `Scheduler` is dropped.
    pub fn trigger(
        &self,
        dag_id: &str,
    ) -> Result<tokio::task::JoinHandle<Result<RunOutcome, RunError>>, TriggerError> {
        let dag = self
            .dags
            .get(dag_id)
            .ok_or_else(|| TriggerError::UnknownDag(dag_id.to_string()))?
            .clone();
        let (core, executor) = (Arc::clone(&self.core), Arc::clone(&self.executor));
        Ok(tokio::task::spawn(async move {
            let core = {
                let mut slot = core.lock().await;
                match slot.as_ref() {
                    Some(c) if !c.is_stopped() => c.clone(),
                    // First trigger, or the runtime that ran the old core is gone.
                    _ => {
                        let c = api::SchedulerBuilder::new(executor)
                            .caps(CAPS)
                            .build()
                            .await
                            .map_err(|e| rejected(&e))?;
                        *slot = Some(c.clone());
                        c
                    }
                }
            }; // the run holds the core: it outlives a dropped Scheduler
            run_on(&core, &dag).await
        }))
    }
}

fn rejected(e: &dyn std::fmt::Display) -> RunError {
    RunError::Rejected {
        message: e.to_string(),
    }
}

/// `runner::run`: one run of `dag` on a core of its own, then the core is shut
/// down (so nothing outlives the call).
pub(crate) async fn run_once(
    dag: Arc<DagDef>,
    executor: Arc<dyn Executor>,
) -> Result<RunOutcome, RunError> {
    let core = api::SchedulerBuilder::new(executor)
        .caps(CAPS)
        .build()
        .await
        .map_err(|e| rejected(&e))?;
    // If the caller drops this future mid-run, `shutdown` below never runs, but
    // `core` is the last `api::Scheduler` clone, and dropping it cancels every
    // run in the background (see `api::Scheduler::shutdown`), so nothing leaks
    // while the runtime lives.
    let result = run_on(&core, &dag).await;
    core.shutdown().await;
    result
}

/// One run of `dag` on the new core, mapped back to the v0.1 result types.
async fn run_on(core: &api::Scheduler, dag: &DagDef) -> Result<RunOutcome, RunError> {
    use self::core::CoreError;
    match core.register(dag.clone()).await {
        Ok(()) | Err(CoreError::DuplicateDagId(_)) => {} // or by an earlier run
        Err(e) => return Err(rejected(&e)),
    }
    // The v0.1 API runs any number of a DAG's runs at once. Set on every run
    // (it's idempotent), so a failed set on one run can't leave the rest
    // retrying Overlap forever.
    let unlimited = self::core::Limits {
        max_active: u32::MAX,
        max_queued: 0,
        overlap: self::region::Overlap::ALLOW,
    };
    core.set_limits(dag.dag_id(), unlimited)
        .await
        .map_err(|e| rejected(&e))?;
    // The core has finite run and task rows; the v0.1 API had no limit. When
    // they're full, wait for a run to finish (or a short tick) and try again,
    // so `batch --run-now` over many files runs them all, some later. Not FIFO:
    // under steady load one waiter can lose every race; a batch still drains.
    let mut finished = core.subscribe();
    let handle = loop {
        match core.trigger(dag.dag_id()).await {
            Ok(h) => break h,
            // Overlap: this run's own set_limits already landed, so only a run
            // that raced the very first register can see it, once.
            Err(CoreError::RunCapacity | CoreError::TaskCapacity | CoreError::Overlap(_)) => {
                let wait_for_a_finish = async {
                    while let Ok(e) = finished.recv().await {
                        if matches!(e, api::Event::RunFinished { .. }) {
                            return;
                        }
                    }
                };
                let tick = std::time::Duration::from_millis(50);
                let _ = tokio::time::timeout(tick, wait_for_a_finish).await;
            }
            Err(e) => return Err(rejected(&e)),
        }
    };
    let run_id = handle.run_id().to_string();
    let result = handle
        .wait()
        .await
        .ok_or_else(|| rejected(&"the scheduler stopped"))?;
    let failure = match (result.outcome, result.first_failure) {
        (api::RunOutcome::Succeeded, _) => {
            // Completion order, as the old runner listed it.
            let succeeded = result.succeeded;
            return Ok(RunOutcome {
                run_id,
                dag_id: dag.dag_id().to_string(),
                task_outcomes: result.outputs,
                succeeded,
            });
        }
        (_, Some(f)) => f,
        // Not expected: nothing here cancels a run. A Cancelled run (a shutdown
        // from outside) would land here.
        (outcome, None) => return Err(rejected(&format!("run ended {outcome:?} without a cause"))),
    };
    let node_id = failure.node_id;
    Err(match failure.cause {
        api::FailureCause::Executor(source) => RunError::TaskFailed { node_id, source },
        api::FailureCause::TimedOut => {
            let timeout_secs = dag
                .nodes()
                .iter()
                .find(|n| n.id == node_id)
                .and_then(|n| n.timeout_secs)
                .unwrap_or(0);
            RunError::TaskFailed {
                source: ExecutorError::TaskTimedOut {
                    node_id: node_id.clone(),
                    timeout_secs,
                },
                node_id,
            }
        }
        api::FailureCause::Panicked(message) => RunError::TaskPanicked { node_id, message },
        api::FailureCause::Unbuildable(CoreError::DuplicateOutput {
            node_id,
            output_name,
        }) => RunError::DuplicateOutput {
            node_id,
            output_name,
        },
        api::FailureCause::Unbuildable(e) => rejected(&e),
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::DagDef;
    use crate::executor::LocalExecutor;

    async fn bash_executor() -> Arc<dyn Executor> {
        let test_bin = std::env::current_exe().expect("can't locate test binary");
        let binary = test_bin
            .parent()
            .unwrap() // …/deps
            .parent()
            .unwrap() // …/debug
            .join("tinydag-op-bash");
        Arc::new(
            LocalExecutor::new()
                .await
                .with_op_binary("bash", binary.to_string_lossy()),
        )
    }

    fn compile_dag(src: &str) -> DagDef {
        crate::compiler::compile("test.star", src, None).unwrap()
    }

    #[tokio::test]
    async fn trigger_known_dag_succeeds() {
        let executor = bash_executor().await;
        let scheduler = Scheduler::new(executor);
        let dag = compile_dag(
            r#"
cfg = config(name="test")
a = bash_operator("a", cmd="printf '{\"outputs\":{}}'  ", inputs=[], outputs=[])
build(cfg, a)
"#,
        );
        scheduler.register(dag).unwrap();
        let handle = scheduler.trigger("test").unwrap();
        let outcome = handle.await.unwrap().unwrap();
        assert_eq!(outcome.succeeded, vec!["a"]);
    }

    #[tokio::test]
    async fn registering_a_taken_dag_id_is_an_error() {
        let scheduler = Scheduler::new(bash_executor().await);
        let src = r#"
cfg = config(name="test")
a = bash_operator("a", cmd="true", inputs=[], outputs=[])
build(cfg, a)
"#;
        scheduler.register(compile_dag(src)).unwrap();
        let err = scheduler.register(compile_dag(src)).unwrap_err();
        assert!(matches!(err, RegisterError::DuplicateDagId(ref id) if id == "test"));
    }

    #[tokio::test]
    async fn trigger_unknown_dag_returns_error() {
        let executor = bash_executor().await;
        let scheduler = Scheduler::new(executor);
        let err = scheduler.trigger("nonexistent").unwrap_err();
        assert!(matches!(err, TriggerError::UnknownDag(ref id) if id == "nonexistent"));
    }

    #[tokio::test]
    async fn trigger_failing_task_propagates_error() {
        let executor = bash_executor().await;
        let scheduler = Scheduler::new(executor);
        let dag = compile_dag(
            r#"
cfg = config(name="test")
a = bash_operator("a", cmd="exit 1", inputs=[], outputs=[])
build(cfg, a)
"#,
        );
        scheduler.register(dag).unwrap();
        let handle = scheduler.trigger("test").unwrap();
        let err = handle.await.unwrap().unwrap_err();
        assert!(matches!(err, RunError::TaskFailed { ref node_id, .. } if node_id == "a"));
    }

    /// Livia 089: the sync calls work with no runtime around; the run itself
    /// happens inside one.
    #[test]
    fn new_and_register_need_no_runtime() {
        let executor: Arc<dyn Executor> = Arc::new(crate::testing::MockExecutor::new());
        let scheduler = Scheduler::new(executor);
        scheduler
            .register(compile_dag(
                r#"
cfg = config(name="plain")
a = bash_operator("a", cmd="true", inputs=[], outputs=[])
build(cfg, a)
"#,
            ))
            .unwrap();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let outcome = rt
            .block_on(async { scheduler.trigger("plain").unwrap().await.unwrap() })
            .unwrap();
        assert_eq!(outcome.succeeded, vec!["a"]);
        assert_eq!(outcome.run_id.len(), 32);
    }

    /// Livia 130: a node that fails, retries and succeeds is listed once.
    #[tokio::test]
    async fn a_retried_node_is_listed_once_in_succeeded() {
        use crate::dag::{Edge, Node};
        use crate::testing::{MockBehavior, MockExecutor};
        let node = |id: &str| Node {
            id: id.to_string(),
            task_ref: crate::operators::TaskRef::stub(),
            retry: Default::default(),
            timeout_secs: None,
            inputs: vec![],
            outputs: vec![],
        };
        let mut d = DagDef::new("retry");
        d.nodes = vec![node("r"), node("b")];
        d.nodes[0].retry.max_attempts = 2;
        d.edges = vec![Edge {
            from: "r".to_string(),
            to: "b".to_string(),
        }];
        d.version_hash = d.compute_version_hash();
        let mock =
            Arc::new(MockExecutor::new().with("r", MockBehavior::FailFirst { times: 1, code: 1 }));
        let outcome = run_once(Arc::new(d), mock.clone()).await.unwrap();
        assert_eq!(mock.dispatch_order(), vec!["r", "r", "b"], "r was retried");
        assert_eq!(outcome.succeeded.len(), 2);
        assert_eq!(outcome.succeeded, vec!["r", "b"]);
    }

    /// Two runs of one DAG: the second finds it already in the core.
    #[tokio::test]
    async fn a_dag_runs_twice() {
        let scheduler = Scheduler::new(Arc::new(crate::testing::MockExecutor::new()));
        scheduler
            .register(compile_dag(
                r#"
cfg = config(name="twice")
a = bash_operator("a", cmd="true", inputs=[], outputs=[])
build(cfg, a)
"#,
            ))
            .unwrap();
        for _ in 0..2 {
            let outcome = scheduler.trigger("twice").unwrap().await.unwrap().unwrap();
            assert_eq!(outcome.succeeded, vec!["a"]);
        }
    }

    fn one_node(name: &str) -> DagDef {
        compile_dag(&format!(
            "cfg = config(name=\"{name}\")\na = bash_operator(\"a\", cmd=\"true\", inputs=[], outputs=[])\nbuild(cfg, a)\n"
        ))
    }

    /// Livia 108 (1): a core whose runtime is gone is rebuilt on the next one.
    #[test]
    fn a_new_runtime_gets_a_new_core() {
        let scheduler = Scheduler::new(Arc::new(crate::testing::MockExecutor::new()));
        scheduler.register(one_node("rt")).unwrap();
        for _ in 0..2 {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let outcome = rt
                .block_on(async { scheduler.trigger("rt").unwrap().await.unwrap() })
                .expect("runs on every runtime");
            assert_eq!(outcome.succeeded, vec!["a"]);
            drop(rt); // stops the core's driver
        }
    }

    /// Livia 108 (2): past the core's slots, `register` refuses up front.
    #[test]
    fn register_refuses_more_dags_than_the_core_holds() {
        let scheduler = Scheduler::new(Arc::new(crate::testing::MockExecutor::new()));
        let dag = one_node("x");
        for i in 0..CAPS.dag {
            let mut d = dag.clone();
            d.dag_id = format!("d{i}");
            scheduler.register(d).unwrap();
        }
        let mut last = dag;
        last.dag_id = "one-too-many".into();
        let err = scheduler.register(last).unwrap_err();
        assert!(matches!(err, RegisterError::Full(ref id) if id == "one-too-many"));
    }

    /// Sibilla 114 / Livia 115 (3): a LocalExecutor panic after spawn clears the
    /// whole group, grandchild included, *before* the scheduler sees the verdict;
    /// the attempt fails PANICKED once, nothing is stuck.
    #[tokio::test]
    async fn a_local_panic_clears_the_group_before_the_verdict() {
        use crate::executor::test_hooks::PANIC_AFTER_SPAWN;
        use crate::scheduler::core::error_code;
        let dir = std::env::temp_dir().join(format!("tinydag-unwind-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let pgid_file = dir.join("pgid");
        let _ = std::fs::remove_file(&pgid_file);
        let dag = compile_dag(&format!(
            r#"
cfg = config(name="unwind")
a = bash_operator("{PANIC_AFTER_SPAWN}", cmd="cut -d' ' -f5 /proc/$$/stat > {f}; sleep 300 & sleep 300", inputs=[], outputs=[])
build(cfg, a)
"#,
            f = pgid_file.display()
        ));
        let core = api::SchedulerBuilder::new(bash_executor().await)
            .build()
            .await
            .unwrap();
        core.register(dag).await.unwrap();
        let mut events = core.subscribe();
        let run = core.trigger("unwind").await.unwrap();
        let mut dispatched = 0;
        let probed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                match events.recv().await.expect("event") {
                    api::Event::TaskDispatched { .. } => dispatched += 1,
                    api::Event::TaskFailed { code, .. } if code == error_code::PANICKED => {
                        // Right at the verdict: the group must already be gone.
                        let pgid: i32 = std::fs::read_to_string(&pgid_file)
                            .expect("the operator wrote its pgid")
                            .trim()
                            .parse()
                            .unwrap();
                        let alive = unsafe { libc::killpg(pgid, 0) } == 0;
                        let esrch =
                            std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
                        return (alive, esrch);
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("a PANICKED verdict");
        assert_eq!(probed, (false, true), "the group (grandchild too) is gone");
        let r = run.wait().await.unwrap();
        assert_eq!(r.outcome, api::RunOutcome::Failed);
        assert!(matches!(
            r.first_failure.unwrap().cause,
            api::FailureCause::Panicked(_)
        ));
        assert_eq!(dispatched, 1, "never retried");
        assert_eq!(core.stats().stuck_attempts, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Sibilla 114: a panic before the spawn is contained too (no processes).
    #[tokio::test]
    async fn a_local_panic_before_spawn_fails_the_run() {
        use crate::executor::test_hooks::PANIC_BEFORE_SPAWN;
        let dag = compile_dag(&format!(
            r#"
cfg = config(name="early")
a = bash_operator("{PANIC_BEFORE_SPAWN}", cmd="true", inputs=[], outputs=[])
build(cfg, a)
"#
        ));
        let scheduler = Scheduler::new(bash_executor().await);
        scheduler.register(dag).unwrap();
        let err = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            scheduler.trigger("early").unwrap(),
        )
        .await
        .expect("no hang")
        .unwrap()
        .unwrap_err();
        assert!(
            matches!(err, RunError::TaskPanicked { ref node_id, .. } if node_id == PANIC_BEFORE_SPAWN),
            "{err:?}"
        );
    }

    /// Livia 110 + 124: with every run held, the core fills to its run rows;
    /// the extras wait (not fail), and once released, all of them finish.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn runs_past_the_run_rows_wait_then_all_finish() {
        let cap = CAPS.run as usize;
        let n = cap + 44;
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mock = Arc::new(
            crate::testing::MockExecutor::new()
                .with("a", crate::testing::MockBehavior::Gate(Arc::clone(&gate))),
        );
        let scheduler = Scheduler::new(mock.clone());
        scheduler.register(one_node("many")).unwrap();
        let handles: Vec<_> = (0..n).map(|_| scheduler.trigger("many").unwrap()).collect();
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            while mock.dispatch_order().len() < cap {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the core fills up");
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            mock.dispatch_order().len(),
            cap,
            "no run past the rows started"
        );
        assert!(
            handles.iter().all(|h| !h.is_finished()),
            "the extras wait, not fail"
        );
        gate.add_permits(n);
        let ok = tokio::time::timeout(std::time::Duration::from_secs(60), async {
            let mut ok = 0;
            for h in handles {
                if h.await.unwrap().is_ok() {
                    ok += 1;
                }
            }
            ok
        })
        .await
        .expect("all runs finish");
        assert_eq!(ok, n);
        assert_eq!(mock.dispatch_order().len(), n);
    }
}
