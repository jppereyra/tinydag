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

use crate::dag::DagDef;
use crate::executor::Executor;
use crate::runner::{RunConfig, RunError, RunOutcome, run};

pub struct Scheduler {
    dags: DashMap<String, Arc<DagDef>>,
    executor: Arc<dyn Executor>,
}

#[derive(Debug, thiserror::Error)]
pub enum RegisterError {
    #[error("DAG '{0}' is already registered with the scheduler")]
    DuplicateDagId(String),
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
        }
    }

    /// Registers a DAG under its `dag_id`, which must not already be taken.
    pub fn register(&self, dag: DagDef) -> Result<(), RegisterError> {
        match self.dags.entry(dag.dag_id().to_string()) {
            dashmap::Entry::Occupied(e) => Err(RegisterError::DuplicateDagId(e.key().clone())),
            dashmap::Entry::Vacant(e) => {
                e.insert(Arc::new(dag));
                Ok(())
            }
        }
    }

    /// Spawn a run task for `dag_id` and return a handle the caller can await.
    pub fn trigger(
        &self,
        dag_id: &str,
    ) -> Result<tokio::task::JoinHandle<Result<RunOutcome, RunError>>, TriggerError> {
        let dag = self
            .dags
            .get(dag_id)
            .ok_or_else(|| TriggerError::UnknownDag(dag_id.to_string()))?
            .clone();
        let config = RunConfig {
            dag,
            executor: Arc::clone(&self.executor),
        };
        Ok(tokio::task::spawn(run(config)))
    }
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
}
