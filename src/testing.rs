//! Test doubles shared across unit tests.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::Value;

use crate::dag::NodeId;
use crate::executor::{DispatchPayload, Executor, ExecutorError, FailureKind, TaskOutcome};

/// How [`MockExecutor`] answers a dispatch of one node.
#[derive(Clone, Debug)]
pub(crate) enum MockBehavior {
    Succeed(HashMap<String, Value>),
    Fail {
        code: i32,
    },
    Panic,
    /// Runs until cancelled, then reports `Cancelled`.
    HangUntilCancelled,
    /// Fails with `code` on the first `times` dispatches of the node, then succeeds.
    FailFirst {
        times: usize,
        code: i32,
    },
    /// Waits for its token, then reports *success* (a late success after a
    /// deadline or cancel).
    SucceedWhenCancelled,
    /// Waits for one permit from the gate, then succeeds.
    Gate(std::sync::Arc<tokio::sync::Semaphore>),
}

/// An in-memory [`Executor`] that records every dispatch and answers from a
/// per-node script. Nodes without a script succeed with no outputs.
#[derive(Default)]
pub(crate) struct MockExecutor {
    behaviors: HashMap<NodeId, MockBehavior>,
    dispatched: Mutex<Vec<DispatchPayload>>,
    cancelled: std::sync::atomic::AtomicUsize,
    /// Claim panics are *not* contained, to exercise the stuck-slot path.
    leaky_panics: bool,
}

impl MockExecutor {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn with(mut self, node_id: &str, behavior: MockBehavior) -> Self {
        self.behaviors.insert(node_id.to_string(), behavior);
        self
    }

    /// Pretend a panic may leave processes behind (`panics_are_contained` = false).
    pub(crate) fn with_leaky_panics(mut self) -> Self {
        self.leaky_panics = true;
        self
    }

    /// How many `HangUntilCancelled` attempts saw their token fire.
    pub(crate) fn cancelled(&self) -> usize {
        self.cancelled.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Every payload received, in dispatch order.
    pub(crate) fn dispatched(&self) -> Vec<DispatchPayload> {
        self.dispatched.lock().unwrap().clone()
    }

    pub(crate) fn dispatch_order(&self) -> Vec<NodeId> {
        self.dispatched().into_iter().map(|p| p.node_id).collect()
    }
}

#[async_trait]
impl Executor for MockExecutor {
    /// The mock starts no processes, so a panic leaves nothing running.
    fn panics_are_contained(&self) -> bool {
        !self.leaky_panics
    }

    async fn execute(
        &self,
        payload: DispatchPayload,
        cancel: crate::executor::CancelToken,
    ) -> Result<TaskOutcome, ExecutorError> {
        let node_id = payload.node_id.clone();
        let behavior = self
            .behaviors
            .get(&node_id)
            .cloned()
            .unwrap_or_else(|| MockBehavior::Succeed(HashMap::new()));
        let earlier = {
            let mut d = self.dispatched.lock().unwrap();
            let n = d.iter().filter(|p| p.node_id == node_id).count();
            d.push(payload);
            n
        };
        match behavior {
            MockBehavior::Succeed(outputs) => Ok(TaskOutcome {
                node_id,
                outputs,
                exit_code: Some(0),
            }),
            MockBehavior::HangUntilCancelled => {
                let mut cancel = cancel;
                cancel.cancelled().await;
                self.cancelled
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Err(ExecutorError::Cancelled { node_id })
            }
            MockBehavior::FailFirst { times, code } if earlier < times => {
                Err(ExecutorError::TaskFailed {
                    node_id,
                    kind: FailureKind::TaskFailed,
                    code,
                    message: format!("mock failure (exit {code})"),
                })
            }
            MockBehavior::FailFirst { .. } => Ok(TaskOutcome {
                node_id,
                outputs: HashMap::new(),
                exit_code: Some(0),
            }),
            MockBehavior::Gate(gate) => {
                gate.acquire().await.expect("gate open").forget();
                Ok(TaskOutcome {
                    node_id,
                    outputs: HashMap::new(),
                    exit_code: Some(0),
                })
            }
            MockBehavior::SucceedWhenCancelled => {
                let mut cancel = cancel;
                cancel.cancelled().await;
                Ok(TaskOutcome {
                    node_id,
                    outputs: HashMap::from([("late".to_string(), Value::from(true))]),
                    exit_code: Some(0),
                })
            }
            MockBehavior::Panic => panic!("mock executor panicked dispatching '{node_id}'"),
            MockBehavior::Fail { code } => Err(ExecutorError::TaskFailed {
                node_id,
                kind: FailureKind::TaskFailed,
                code,
                message: format!("mock failure (exit {code})"),
            }),
        }
    }
}

/// Whether `pid` is a live (non-zombie) process.
#[cfg(target_os = "linux")]
pub(crate) fn process_alive(pid: i32) -> bool {
    match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
        // Field 3, after the parenthesised command name, is the state.
        Ok(stat) => stat
            .rsplit_once(") ")
            .is_some_and(|(_, rest)| !rest.starts_with('Z')),
        Err(_) => false,
    }
}
