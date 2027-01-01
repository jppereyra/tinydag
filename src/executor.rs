//! Task dispatch
//!
//! The executor owns a tasks and it associated processes, it dispatches tasks
//! to operator binaries and receives outcomes back.

use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use opentelemetry::{KeyValue, global};
use serde::Serialize;
use serde_json::Value;
use thiserror::Error;
use tokio::io::AsyncWriteExt as _;
use tokio::process::Command;

use crate::dag::{Node, NodeId, TaskRef};
use crate::operators::Operator;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Run-level metadata shared across every task in a single DAG execution.
#[derive(Debug, Clone, Serialize)]
pub struct RunContext {
    pub run_id: String,
    pub dag_id: String,
    pub pipeline_id: String,
    pub dag_version: String,
    pub team: String,
    pub user: String,
    pub trigger_type: String,
}

/// Everything an executor needs to dispatch a single task.
/// Serialized as JSON and written to the operator binary's stdin.
#[derive(Debug, Clone, Serialize)]
pub struct DispatchPayload {
    pub ctx: RunContext,
    pub node_id: String,
    pub task_ref: TaskRef,
    pub inputs: HashMap<String, Value>,
    pub dag_params: HashMap<String, Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u64>,
}

impl DispatchPayload {
    pub fn from_node(
        node: &Node,
        ctx: RunContext,
        inputs: HashMap<String, Value>,
        dag_params: HashMap<String, Value>,
    ) -> Self {
        DispatchPayload {
            ctx,
            node_id: node.id.clone(),
            task_ref: node.task_ref.clone(),
            inputs,
            dag_params,
            timeout_secs: node.timeout_secs,
        }
    }
}

/// The result of a successful task execution.
#[derive(Debug, Clone)]
pub struct TaskOutcome {
    pub node_id: NodeId,
    pub outputs: HashMap<String, Value>,
    pub exit_code: Option<i32>,
}

/// Why an operator reported failure. Mirrors the protocol's `FailedErrorType`
/// (except invalid outputs, which surface as [`ExecutorError::OutputParseFailed`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// The task's script ran and exited non-zero.
    TaskFailed,
    /// The operator couldn't set up the task (spawn or I/O error). May be transient.
    RuntimeError,
    /// The operator's own checks failed before it started work.
    ValidationFailed,
    /// The dispatch payload was malformed. Retrying won't help.
    InvalidConfig,
    Unspecified,
}

impl From<crate::control_server::proto::FailedErrorType> for FailureKind {
    fn from(t: crate::control_server::proto::FailedErrorType) -> Self {
        use crate::control_server::proto::FailedErrorType as T;
        match t {
            T::TaskFailed => FailureKind::TaskFailed,
            T::RuntimeError => FailureKind::RuntimeError,
            T::ValidationFailed => FailureKind::ValidationFailed,
            T::InvalidConfig => FailureKind::InvalidConfig,
            T::Unspecified | T::InvalidOutput => FailureKind::Unspecified,
        }
    }
}

#[derive(Debug, Error)]
pub enum ExecutorError {
    #[error("node '{node_id}': task failed (exit {code}): {message}")]
    TaskFailed {
        node_id: NodeId,
        kind: FailureKind,
        code: i32,
        message: String,
    },

    #[error("node '{node_id}': operator exited without reporting a result ({status})")]
    OperatorExited { node_id: NodeId, status: String },

    #[error("node '{node_id}': task timed out after {timeout_secs}s")]
    TaskTimedOut { node_id: NodeId, timeout_secs: u64 },

    #[error("node '{node_id}': cancelled")]
    Cancelled { node_id: NodeId },

    #[error("node '{node_id}': failed to spawn operator binary '{binary}': {source}")]
    SpawnFailed {
        node_id: NodeId,
        binary: String,
        #[source]
        source: std::io::Error,
    },

    #[error("node '{node_id}': failed to write dispatch payload to operator stdin: {source}")]
    StdinFailed {
        node_id: NodeId,
        #[source]
        source: std::io::Error,
    },

    #[error("node '{node_id}': failed to parse operator stdout as JSON: {reason}")]
    OutputParseFailed { node_id: NodeId, reason: String },

    #[error(
        "node '{node_id}': operator '{operator}' not configured — set TINYDAG_OP_{operator_upper}"
    )]
    OperatorBinaryNotFound {
        node_id: NodeId,
        operator: String,
        operator_upper: String,
    },
}

/// A backend that can dispatch individual tasks.
///
/// Each call to `dispatch` resolves when the task completes (or times out).
/// Parallelism across tasks is the caller's responsibility.
// async_trait marks the boxed future it returns `#[must_use]`, which newer
// clippy flags as redundant.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Executor: Send + Sync + 'static {
    /// Runs one attempt until it finishes or `cancel` fires.
    ///
    /// **Cancellation contract.** Once `cancel` fires, the executor stops the attempt
    /// and returns [`ExecutorError::Cancelled`] only after every process it started
    /// for the attempt (its whole process group) has exited. The scheduler frees the
    /// attempt's dispatch slot on that return, so returning early would let two
    /// copies of a task run at once. Known limit until cgroups: a task that leaves
    /// the group (e.g. calls `setsid`) is not tracked.
    ///
    /// The token is a required argument so no implementation can forget that
    /// cancellation exists.
    async fn execute(
        &self,
        payload: DispatchPayload,
        cancel: CancelToken,
    ) -> Result<TaskOutcome, ExecutorError>;

    /// True if a panic of [`Executor::execute`] proves the attempt's processes
    /// are gone, on every unwind path (none were started, or the implementation
    /// reaps them before the panic propagates). The scheduler then fails the
    /// attempt as panicked; otherwise it keeps the attempt's slot held, since
    /// nothing proves two copies can't run. Default: `false`.
    fn panics_are_contained(&self) -> bool {
        false
    }

    /// [`Executor::execute`] for callers that never cancel.
    async fn dispatch(&self, payload: DispatchPayload) -> Result<TaskOutcome, ExecutorError> {
        self.execute(payload, CancelToken::never()).await
    }
}

/// Asks one attempt to stop. Fires once; cheap to clone.
#[derive(Clone, Debug)]
pub struct CancelToken(tokio::sync::watch::Receiver<bool>);

/// The sending side of a [`CancelToken`].
#[derive(Debug)]
pub struct CancelHandle(tokio::sync::watch::Sender<bool>);

impl CancelHandle {
    pub fn cancel(&self) {
        self.0.send_replace(true);
    }

    /// Whether `cancel` has been called.
    pub fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }
}

impl CancelToken {
    /// A connected handle and token.
    pub fn pair() -> (CancelHandle, CancelToken) {
        let (tx, rx) = tokio::sync::watch::channel(false);
        (CancelHandle(tx), CancelToken(rx))
    }

    /// A token that never fires (its handle is already gone).
    pub fn never() -> Self {
        Self::pair().1
    }

    pub fn is_cancelled(&self) -> bool {
        *self.0.borrow()
    }

    /// Resolves once the token fires; never, if its handle is dropped unfired.
    pub async fn cancelled(&mut self) {
        loop {
            if *self.0.borrow_and_update() {
                return;
            }
            if self.0.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}

/// Fires its handle when dropped: a dropped `execute` future cancels its attempt.
struct CancelOnDrop(CancelHandle);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

// ---------------------------------------------------------------------------
// LocalExecutor
// ---------------------------------------------------------------------------

/// Upper bound on file descriptors one running task holds in this process
/// (stdin pipe + gRPC connection, rounded up for headroom).
const FDS_PER_TASK: usize = 4;

/// File descriptors kept free for everything else (control server listener,
/// telemetry exporters, pipeline and script files read during compilation).
const RESERVED_FDS: usize = 64;

/// Concurrency cap used when the open-file limit can't be read.
const FALLBACK_MAX_CONCURRENT_TASKS: usize = 32;

/// Default cap on simultaneously-running operator subprocesses.
///
/// The cap exists only to keep running tasks from exhausting the open-file
/// limit, so it is derived from that limit. `TINYDAG_MAX_CONCURRENT_TASKS`
/// overrides it.
pub fn default_max_concurrent_tasks() -> usize {
    if let Some(n) = std::env::var("TINYDAG_MAX_CONCURRENT_TASKS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
    {
        return n;
    }
    open_file_soft_limit().map_or(FALLBACK_MAX_CONCURRENT_TASKS, max_tasks_for_fd_limit)
}

fn max_tasks_for_fd_limit(fd_limit: usize) -> usize {
    (fd_limit.saturating_sub(RESERVED_FDS) / FDS_PER_TASK).max(1)
}

/// The process's current soft `RLIMIT_NOFILE`, if it can be read.
pub fn open_file_soft_limit() -> Option<usize> {
    #[cfg(unix)]
    {
        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `rl` is a valid, writable `rlimit` that outlives the call.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } == 0 {
            return Some(usize::try_from(rl.rlim_cur).unwrap_or(usize::MAX));
        }
    }
    None
}

/// Runs tasks by spawning operator binaries as child processes on the local machine.
///
/// The binary for operator type `X` is resolved first from the in-process map
/// (set via [`LocalExecutor::with_op_binary`]), then from the `TINYDAG_OP_<X>`
/// environment variable (e.g. `TINYDAG_OP_BASH=/usr/local/bin/tinydag-op-bash`).
pub struct LocalExecutor {
    /// How long to wait between heartbeats before declaring a task stuck.
    pub heartbeat_timeout_secs: u64,
    control_server: std::sync::Arc<crate::control_server::ControlServer>,
    op_binaries: HashMap<String, String>,
    dispatch_semaphore: Arc<tokio::sync::Semaphore>,
}

impl LocalExecutor {
    pub async fn new() -> Self {
        let control_server = std::sync::Arc::new(
            crate::control_server::ControlServer::start()
                .await
                .expect("failed to start gRPC control server"),
        );
        LocalExecutor {
            heartbeat_timeout_secs: 90,
            control_server,
            op_binaries: HashMap::new(),
            dispatch_semaphore: Arc::new(tokio::sync::Semaphore::new(
                default_max_concurrent_tasks(),
            )),
        }
    }

    /// Override how many operator subprocesses may run at once (minimum 1).
    /// Defaults to [`default_max_concurrent_tasks`].
    pub fn with_max_concurrent_tasks(mut self, n: usize) -> Self {
        self.dispatch_semaphore = Arc::new(tokio::sync::Semaphore::new(n.max(1)));
        self
    }

    /// Override the binary path for an operator type (e.g. `"bash"`).
    /// Takes precedence over the `TINYDAG_OP_<X>` environment variable.
    pub fn with_op_binary(mut self, operator: &str, path: impl Into<String>) -> Self {
        self.op_binaries
            .insert(operator.to_ascii_uppercase(), path.into());
        self
    }
}

#[async_trait]
impl Executor for LocalExecutor {
    /// `supervise` catches a panic in its body, clears the attempt's whole
    /// process group (SIGKILL, then probe to ESRCH, waiting as long as it takes)
    /// and only then resumes the panic. Outside `supervise`, `execute` panics
    /// either before the spawn (no processes) or after the group is cleared.
    /// Assumes `panic = "unwind"` (the default; not overridden in Cargo.toml).
    fn panics_are_contained(&self) -> bool {
        true
    }

    #[tracing::instrument(
        skip(self, payload, cancel),
        fields(
            run.id        = %payload.ctx.run_id,
            dag.id        = %payload.ctx.dag_id,
            node.id       = %payload.node_id,
            operator.type = %payload.task_ref.type_name(),
        )
    )]
    async fn execute(
        &self,
        payload: DispatchPayload,
        cancel: CancelToken,
    ) -> Result<TaskOutcome, ExecutorError> {
        let operator = payload.task_ref.type_name();

        let op_upper = operator.to_ascii_uppercase();
        let binary = self
            .op_binaries
            .get(&op_upper)
            .cloned()
            .or_else(|| std::env::var(format!("TINYDAG_OP_{op_upper}")).ok())
            .ok_or_else(|| ExecutorError::OperatorBinaryNotFound {
                node_id: payload.node_id.clone(),
                operator: operator.to_string(),
                operator_upper: op_upper,
            })?;

        let queued = Instant::now();
        let mut waiting = cancel.clone();
        let _permit = tokio::select! {
            biased;
            () = waiting.cancelled() => {
                return Err(ExecutorError::Cancelled {
                    node_id: payload.node_id.clone(),
                });
            }
            permit = self.dispatch_semaphore.acquire() => permit.expect("semaphore closed"),
        };
        global::meter("tinydag")
            .f64_histogram("tinydag.task.queue_wait")
            .with_unit("s")
            .with_description("Time a task waited for a free operator slot before spawning")
            .build()
            .record(
                queued.elapsed().as_secs_f64(),
                &[KeyValue::new("operator.type", operator)],
            );

        let start = Instant::now();
        // The operator lives in a supervisor task the executor owns: if this future
        // is dropped or its caller panics, the supervisor still kills and reaps the
        // whole group (dropping this future fires `on_drop`).
        let (drop_handle, dropped) = CancelToken::pair();
        let _on_drop = CancelOnDrop(drop_handle);
        let supervisor = tokio::spawn(supervise(
            self.control_server.clone(),
            self.heartbeat_timeout_secs,
            binary,
            payload.clone(),
            cancel,
            dropped,
        ));
        let result = match supervisor.await {
            Ok(r) => r,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(e) => Err(ExecutorError::SpawnFailed {
                node_id: payload.node_id.clone(),
                binary: String::new(),
                source: std::io::Error::other(e.to_string()),
            }),
        };

        global::meter("tinydag")
            .f64_histogram("tinydag.task.duration")
            .with_unit("s")
            .with_description(
                "Duration of a single task's operator subprocess, excluding queue wait",
            )
            .build()
            .record(
                start.elapsed().as_secs_f64(),
                &[
                    KeyValue::new("operator.type", operator),
                    KeyValue::new("result", if result.is_ok() { "success" } else { "failure" }),
                ],
            );

        result
    }
}

/// How long a timed-out operator gets between SIGTERM and SIGKILL. SIGTERM
/// lets it kill its task's process group before exiting.
const TERMINATE_GRACE: Duration = Duration::from_secs(5);

/// How long a killed group may take to disappear before it counts as an overrun.
const GROUP_EXIT_LIMIT: Duration = Duration::from_secs(5);

static CANCEL_OVERRUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many killed process groups outlived [`GROUP_EXIT_LIMIT`]. Each one held its
/// attempt (and its dispatch slot) until the group was really gone.
pub fn cancel_overruns() -> u64 {
    CANCEL_OVERRUNS.load(std::sync::atomic::Ordering::Relaxed)
}

/// Stops an attempt's whole process group and returns only once it is gone:
/// SIGTERM (the operator's handler stops its task), SIGKILL after
/// [`TERMINATE_GRACE`], reap the leader, then wait until no process is left in the
/// group. Past [`GROUP_EXIT_LIMIT`] it counts an overrun and keeps waiting: an early
/// return would free the slot while part of the task still runs.
async fn kill_group_and_wait(child: &mut tokio::process::Child, pgid: i32) {
    #[cfg(unix)]
    {
        // SAFETY: plain syscall on the group we created for this attempt; its
        // leader is not reaped yet, so the id is still ours.
        unsafe { libc::killpg(pgid, libc::SIGTERM) };
        if tokio::time::timeout(TERMINATE_GRACE, child.wait())
            .await
            .is_err()
        {
            // SAFETY: as above, the leader is still unreaped.
            unsafe { libc::killpg(pgid, libc::SIGKILL) };
        }
        let _ = child.wait().await;
        clear_group(pgid).await;
    }
    #[cfg(not(unix))]
    {
        let _ = pgid;
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
}

/// Polls a future, turning a panic inside it into `Err(payload)`. The unwind
/// runs the body's `Drop`s inside the catch, so the failed future holds no live
/// state afterwards. A `Drop` that panics *during* that unwind aborts the
/// process; keep attempt-scoped guards non-panicking.
struct CatchUnwind<F>(std::pin::Pin<Box<F>>);

impl<F: std::future::Future> std::future::Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn std::any::Any + Send>>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let inner = self.0.as_mut();
        // AssertUnwindSafe: after a panic the body's state is never touched again
        // (only `group`, a plain i32 set before any await that can panic).
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(std::task::Poll::Pending) => std::task::Poll::Pending,
            Ok(std::task::Poll::Ready(v)) => std::task::Poll::Ready(Ok(v)),
            Err(panic) => std::task::Poll::Ready(Err(panic)),
        }
    }
}

#[cfg(test)]
pub(crate) mod test_hooks {
    /// A node with this id makes `supervise` panic before spawning.
    pub const PANIC_BEFORE_SPAWN: &str = "panic_before_spawn";
    /// A node with this id makes `supervise` panic 1.5s after spawning.
    pub const PANIC_AFTER_SPAWN: &str = "panic_after_spawn";
}

/// Waits until no process is left in group `pgid`, SIGKILLing what remains. It
/// probes before every signal, so if the group is already gone it sends nothing
/// (the id may have been reused). Residual risk: if the leader was the last member,
/// its group id is free from the moment it is reaped, and another group could take
/// it in the microseconds before the first probe. Probe-first keeps it to that
/// window; closing it fully needs a pidfd or a cgroup. Past [`GROUP_EXIT_LIMIT`] it counts an overrun
/// and keeps waiting.
/// Must not panic: it runs on the panic path of `supervise`.
async fn clear_group(pgid: i32) {
    #[cfg(unix)]
    {
        let limit = Instant::now() + GROUP_EXIT_LIMIT;
        let mut overrun = false;
        loop {
            // Probe before every signal. After the first ESRCH the id may be reused
            // by an unrelated group, so it is never touched again.
            // SAFETY: signal 0 only checks that the group exists.
            if unsafe { libc::killpg(pgid, 0) } != 0
                && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            {
                return;
            }
            if !overrun && Instant::now() >= limit {
                overrun = true;
                CANCEL_OVERRUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                tracing::warn!(pgid, "process group outlived its kill; holding the attempt");
            }
            // SAFETY: the probe just saw the group alive.
            unsafe { libc::killpg(pgid, libc::SIGKILL) };
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    #[cfg(not(unix))]
    let _ = pgid;
}

/// An operator process that is sent SIGTERM if its dispatch is dropped while
/// it is still running (e.g. its run was cancelled), so it stops its task.
/// SIGTERM rather than tokio's `kill_on_drop` (SIGKILL), which would skip the
/// operator's handler and leave the task running.
struct TerminateOnDrop(tokio::process::Child);

impl std::ops::Deref for TerminateOnDrop {
    type Target = tokio::process::Child;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for TerminateOnDrop {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

impl Drop for TerminateOnDrop {
    fn drop(&mut self) {
        // try_wait reaps an exited child, so a pid we signal is still ours.
        #[cfg(unix)]
        if let Ok(None) = self.0.try_wait()
            && let Some(pid) = self.0.id()
        {
            // SAFETY: the unreaped child leads its own group, so the id is ours.
            unsafe { libc::killpg(pid as libc::pid_t, libc::SIGTERM) };
        }
    }
}

/// A result the operator reported before exiting, if any. Reports are acked
/// only once queued, so an operator that reported and then exited has its
/// result waiting here even if its exit was noticed first.
fn queued_terminal_event(
    events: &mut tokio::sync::mpsc::Receiver<crate::control_server::ControlEvent>,
) -> Option<crate::control_server::ControlEvent> {
    use crate::control_server::ControlEvent;
    while let Ok(event) = events.try_recv() {
        if matches!(
            event,
            ControlEvent::Succeeded { .. } | ControlEvent::Failed { .. }
        ) {
            return Some(event);
        }
    }
    None
}

/// Runs one operator to its end inside the executor's own task (see `execute`).
#[allow(clippy::too_many_lines)]
async fn supervise(
    control_server: Arc<crate::control_server::ControlServer>,
    heartbeat_timeout_secs: u64,
    binary: String,
    payload: DispatchPayload,
    mut cancel: CancelToken,
    mut dropped: CancelToken,
) -> Result<TaskOutcome, ExecutorError> {
    let binary = binary.as_str();
    let payload = &payload;
    // Set once the operator is spawned; its group is cleared after every terminal.
    let mut group: Option<i32> = None;
    let body = async {
        use crate::control_server::ControlEvent;

        #[cfg(test)]
        if payload.node_id == test_hooks::PANIC_BEFORE_SPAWN {
            panic!("injected panic before spawn");
        }

        let stdin_json =
            serde_json::to_string(payload).expect("DispatchPayload serialization should not fail");

        // Register before spawning
        let (mut event_rx, _task_guard) =
            control_server.register(payload.ctx.run_id.clone(), payload.node_id.clone());

        let mut child = TerminateOnDrop(
            Command::new(binary)
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .env("TINYDAG_CONTROL_ENDPOINT", control_server.endpoint())
                .process_group(0)
                .spawn()
                .map_err(|e| ExecutorError::SpawnFailed {
                    node_id: payload.node_id.clone(),
                    binary: binary.to_string(),
                    source: e,
                })?,
        );

        // The operator leads its own group; cancel and timeouts kill all of it.
        // No panic may happen between the spawn and `group = Some(..)`: the catch
        // path below only clears a group it knows. `id()` is Some for a child
        // that hasn't been waited on.
        let pgid = child.id().expect("just spawned") as i32;
        group = Some(pgid);
        // Forward stderr through a pipe: a background group writing to a terminal
        // could be stopped by SIGTTOU.
        if let Some(mut err) = child.stderr.take() {
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut err, &mut tokio::io::stderr()).await;
            });
        }

        {
            let mut stdin = child.stdin.take().unwrap();
            stdin.write_all(stdin_json.as_bytes()).await.map_err(|e| {
                ExecutorError::StdinFailed {
                    node_id: payload.node_id.clone(),
                    source: e,
                }
            })?;
        }

        #[cfg(test)]
        if payload.node_id == test_hooks::PANIC_AFTER_SPAWN {
            // After the payload is delivered, so the operator runs and forks.
            tokio::time::sleep(Duration::from_millis(1500)).await;
            panic!("injected panic after spawn");
        }

        let start = Instant::now();
        let heartbeat_timeout = Duration::from_secs(heartbeat_timeout_secs);

        loop {
            // Enforce task-level timeout on top of heartbeat timeout.
            let wait_dur = match payload.timeout_secs {
                Some(t) => {
                    let remaining = Duration::from_secs(t).saturating_sub(start.elapsed());
                    remaining.min(heartbeat_timeout)
                }
                None => heartbeat_timeout,
            };

            let event = tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    kill_group_and_wait(&mut child, pgid).await;
                    return Err(ExecutorError::Cancelled { node_id: payload.node_id.clone() });
                }
                () = dropped.cancelled() => {
                    kill_group_and_wait(&mut child, pgid).await;
                    return Err(ExecutorError::Cancelled { node_id: payload.node_id.clone() });
                }
                event = tokio::time::timeout(wait_dur, event_rx.recv()) => event,
                status = child.wait() => match queued_terminal_event(&mut event_rx) {
                    Some(event) => Ok(Some(event)),
                    None => {
                        return Err(ExecutorError::OperatorExited {
                            node_id: payload.node_id.clone(),
                            status: status.map_or_else(|e| e.to_string(), |s| s.to_string()),
                        });
                    }
                },
            };

            match event {
                Ok(Some(ControlEvent::Started)) => {
                    tracing::debug!(node.id = %payload.node_id, "operator reported started");
                }

                Ok(Some(ControlEvent::Heartbeat)) => {
                    tracing::debug!(node.id = %payload.node_id, "operator heartbeat");
                }

                Ok(Some(ControlEvent::Succeeded { outputs_json })) => {
                    let _ = child.wait().await;

                    let outputs: HashMap<String, Value> = if outputs_json.is_empty() {
                        HashMap::new()
                    } else {
                        serde_json::from_str(&outputs_json).map_err(|e| {
                            ExecutorError::OutputParseFailed {
                                node_id: payload.node_id.clone(),
                                reason: format!("invalid outputs JSON in SucceededEvent: {e}"),
                            }
                        })?
                    };

                    return Ok(TaskOutcome {
                        node_id: payload.node_id.clone(),
                        outputs,
                        exit_code: Some(0),
                    });
                }

                Ok(Some(ControlEvent::Failed {
                    error_type,
                    message,
                    exit_code,
                })) => {
                    use crate::control_server::proto::FailedErrorType;
                    let _ = child.wait().await;

                    if error_type == FailedErrorType::InvalidOutput {
                        return Err(ExecutorError::OutputParseFailed {
                            node_id: payload.node_id.clone(),
                            reason: message,
                        });
                    }
                    return Err(ExecutorError::TaskFailed {
                        node_id: payload.node_id.clone(),
                        kind: error_type.into(),
                        code: exit_code,
                        message,
                    });
                }

                Err(_elapsed) => {
                    kill_group_and_wait(&mut child, pgid).await;
                    let timeout_secs = payload.timeout_secs.unwrap_or(heartbeat_timeout_secs);
                    return Err(ExecutorError::TaskTimedOut {
                        node_id: payload.node_id.clone(),
                        timeout_secs,
                    });
                }

                Ok(None) => {
                    let _ = child.wait().await;
                    return Err(ExecutorError::SpawnFailed {
                        node_id: payload.node_id.clone(),
                        binary: binary.to_string(),
                        source: std::io::Error::other("control server channel unexpectedly closed"),
                    });
                }
            }

            // If the task-level timeout has elapsed (even with ongoing heartbeats), abort.
            if let Some(t) = payload.timeout_secs
                && start.elapsed() >= Duration::from_secs(t)
            {
                kill_group_and_wait(&mut child, pgid).await;
                return Err(ExecutorError::TaskTimedOut {
                    node_id: payload.node_id.clone(),
                    timeout_secs: t,
                });
            }
        }
    };
    let caught = CatchUnwind(Box::pin(body)).await; // drops the body: `group` is free
    let result: Result<TaskOutcome, ExecutorError> = match caught {
        Ok(r) => r,
        Err(panic) => {
            // The body panicked. Dropping its `Child` sent one SIGTERM; a panicked
            // attempt gets no grace beyond that. Clear the group (SIGKILL, then
            // ESRCH) *before* the panic leaves this task: the scheduler frees the
            // slot when it sees the panic (`panics_are_contained`).
            // Must not panic: `clear_group` has no unwrap/expect/indexing.
            if let Some(pgid) = group {
                clear_group(pgid).await;
            }
            std::panic::resume_unwind(panic);
        }
    };
    // Whatever the outcome, nothing from the attempt may outlive its terminal: a
    // task can exit normally and leave a background process in the group.
    // On an early return (`?`) with the leader still unreaped, `TerminateOnDrop`
    // signals it and drops the `Child`; until tokio's orphan reaper collects that
    // zombie, the probe still sees the group, so this waits a little longer. Safe.
    if let Some(pgid) = group {
        clear_group(pgid).await;
    }
    result
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns a LocalExecutor backed by the real tinydag-op-bash binary.
    ///
    /// Using the real binary avoids creating temp executable files, which
    /// causes ETXTBSY races on Linux when concurrent tests write and exec
    /// the same inode. cargo test builds all bin targets before running
    /// tests, so the binary is always present in target/{profile}/.
    async fn bash_executor() -> LocalExecutor {
        let test_bin = std::env::current_exe().expect("can't locate test binary");
        // test binary  → target/debug/deps/<name>
        // op binary    → target/debug/tinydag-op-bash
        let binary = test_bin
            .parent()
            .unwrap() // …/deps
            .parent()
            .unwrap() // …/debug
            .join("tinydag-op-bash");
        LocalExecutor::new()
            .await
            .with_op_binary("bash", binary.to_string_lossy())
    }

    fn test_run_context() -> RunContext {
        RunContext {
            run_id: "run-1".to_string(),
            dag_id: "test-dag".to_string(),
            pipeline_id: "test-pipeline".to_string(),
            dag_version: "abc123".to_string(),
            team: "test-team".to_string(),
            user: "test-user".to_string(),
            trigger_type: "manual".to_string(),
        }
    }

    /// Build a bash dispatch payload whose cmd drives the operator's behaviour.
    fn bash_payload(id: &str, cmd: &str, timeout: Option<u64>) -> DispatchPayload {
        let src = format!(
            "cfg = config(name=\"test\")\nn = bash_operator({id:?}, cmd={cmd:?}, inputs=[], outputs=[])\nbuild(cfg, n)\n"
        );
        let dag = crate::compiler::compile("test.star", &src, None).unwrap();
        let node = dag.nodes().iter().find(|n| n.id == id).unwrap().clone();
        let mut payload =
            DispatchPayload::from_node(&node, test_run_context(), HashMap::new(), HashMap::new());
        payload.timeout_secs = timeout;
        payload
    }

    #[test]
    fn concurrency_cap_scales_with_fd_limit() {
        assert_eq!(max_tasks_for_fd_limit(256), 48);
        assert_eq!(max_tasks_for_fd_limit(1024), 240);
        // Never zero, even when the limit is below the reserve.
        assert_eq!(max_tasks_for_fd_limit(10), 1);
    }

    #[tokio::test]
    async fn concurrency_cap_serializes_tasks() {
        let ex = Arc::new(bash_executor().await.with_max_concurrent_tasks(1));
        let start = Instant::now();
        let a = tokio::spawn({
            let ex = Arc::clone(&ex);
            async move { ex.dispatch(bash_payload("a", "sleep 0.3", None)).await }
        });
        let b = tokio::spawn({
            let ex = Arc::clone(&ex);
            async move { ex.dispatch(bash_payload("b", "sleep 0.3", None)).await }
        });
        a.await.unwrap().unwrap();
        b.await.unwrap().unwrap();
        assert!(start.elapsed() >= Duration::from_millis(600));
    }

    #[tokio::test]
    async fn successful_operator_returns_outputs() {
        let ex = bash_executor().await;
        let outcome = ex
            .dispatch(bash_payload(
                "node-1",
                r#"printf '{"outputs":{"x":42}}' > tinydag_outputs.json"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(outcome.node_id, "node-1");
        assert_eq!(outcome.exit_code, Some(0));
        assert_eq!(outcome.outputs["x"], serde_json::json!(42));
    }

    #[tokio::test]
    async fn empty_stdout_is_valid() {
        let ex = bash_executor().await;
        let outcome = ex
            .dispatch(bash_payload("node-1", ":", None))
            .await
            .unwrap();
        assert!(outcome.outputs.is_empty());
    }

    #[tokio::test]
    async fn non_zero_exit_returns_task_failed() {
        let ex = bash_executor().await;
        let err = ex
            .dispatch(bash_payload("node-1", "exit 42", None))
            .await
            .unwrap_err();
        assert!(
            matches!(
                &err,
                ExecutorError::TaskFailed { kind: FailureKind::TaskFailed, code: 42, message, .. }
                    if message == "bash exited 42"
            ),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn timeout_returns_timed_out() {
        let ex = bash_executor().await;
        let err = ex
            .dispatch(bash_payload("node-1", "sleep 60", Some(1)))
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            ExecutorError::TaskTimedOut {
                timeout_secs: 1,
                ..
            }
        ));
    }

    #[test]
    fn dispatch_payload_serializes_task_ref() {
        let payload = bash_payload("n1", "echo hi", None);
        let json = serde_json::to_string(&payload).unwrap();
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(v["task_ref"]["operator_type"], "bash");
        assert_eq!(v["node_id"], "n1");
    }

    #[tokio::test]
    async fn invalid_outputs_file_returns_parse_error() {
        let ex = bash_executor().await;
        let err = ex
            .dispatch(bash_payload(
                "node-1",
                "echo not-json > tinydag_outputs.json",
                None,
            ))
            .await
            .unwrap_err();
        assert!(matches!(err, ExecutorError::OutputParseFailed { .. }));
    }

    // -----------------------------------------------------------------------
    // gRPC protocol tests
    // -----------------------------------------------------------------------

    /// Round-trip: outputs from a successful task flow back to the caller.
    #[tokio::test]
    async fn grpc_successful_task_outputs_flow_back() {
        let ex = bash_executor().await;
        let outcome = ex
            .dispatch(bash_payload(
                "grpc-ok",
                r#"printf '{"outputs":{"result":"hello","n":7}}' > tinydag_outputs.json"#,
                None,
            ))
            .await
            .unwrap();
        assert_eq!(outcome.outputs["result"], serde_json::json!("hello"));
        assert_eq!(outcome.outputs["n"], serde_json::json!(7));
    }

    /// Round-trip: a failing task returns TaskFailed via gRPC.
    #[tokio::test]
    async fn grpc_failed_task_returns_task_failed() {
        let ex = bash_executor().await;
        let err = ex
            .dispatch(bash_payload("grpc-fail", "exit 7", None))
            .await
            .unwrap_err();
        assert!(matches!(err, ExecutorError::TaskFailed { code: 7, .. }));
    }

    /// Heartbeat timeout: a task that never reports back is killed once the
    /// heartbeat window expires. We set a very short timeout via the task's
    /// `timeout_secs` field so the test doesn't take 30 s.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn timeout_kills_the_task_process_group() {
        use crate::testing::process_alive;

        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("sleep.pid");
        let cmd = format!("sleep 60 & echo $! > {}; wait", pidfile.display());

        let ex = bash_executor().await;
        let err = ex
            .dispatch(bash_payload("orphan", &cmd, Some(1)))
            .await
            .unwrap_err();
        assert!(matches!(err, ExecutorError::TaskTimedOut { .. }));

        let pid: i32 = std::fs::read_to_string(&pidfile)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while process_alive(pid) {
            assert!(
                Instant::now() < deadline,
                "task process {pid} outlived the timeout"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Livia 046 pin 3: after `Cancelled` comes back, nothing from the attempt's
    /// group is alive, including a grandchild the task forked. Checked once, with no
    /// grace: the contract says the terminal comes after the group is gone.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancel_returns_only_after_the_whole_group_is_gone() {
        use crate::testing::process_alive;

        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("sleep.pid");
        let cmd = format!("sleep 60 & echo $! > {}; wait", pidfile.display());
        let ex = bash_executor().await;
        let (handle, token) = CancelToken::pair();
        let run = tokio::spawn(async move {
            ex.execute(bash_payload("cancel-me", &cmd, None), token)
                .await
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        while !std::fs::read_to_string(&pidfile).is_ok_and(|s| !s.trim().is_empty()) {
            assert!(Instant::now() < deadline, "the task never started");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let pid: i32 = std::fs::read_to_string(&pidfile)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        handle.cancel();
        let result = run.await.unwrap();
        assert!(
            matches!(result, Err(ExecutorError::Cancelled { .. })),
            "unexpected result: {result:?}"
        );
        assert!(
            !process_alive(pid),
            "grandchild {pid} outlived the terminal"
        );
    }

    /// Livia 053: a task that exits on its own (here with a failure) must not leave a
    /// background process behind either, or a retry would run next to it.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn normal_exit_clears_the_group_too() {
        use crate::testing::process_alive;

        let dir = tempfile::tempdir().unwrap();
        let pidfile = dir.path().join("sleep.pid");
        let cmd = format!("sleep 600 & echo $! > {}; exit 1", pidfile.display());
        let ex = bash_executor().await;
        let result = ex.dispatch(bash_payload("leaver", &cmd, Some(30))).await;
        assert!(
            matches!(result, Err(ExecutorError::TaskFailed { .. })),
            "unexpected result: {result:?}"
        );
        let pid: i32 = std::fs::read_to_string(&pidfile)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(
            !process_alive(pid),
            "background {pid} outlived the terminal"
        );
    }

    /// Livia 051: tasks get `/dev/null` as stdin, so a read sees EOF instead of
    /// stopping on SIGTTIN.
    #[tokio::test]
    async fn task_stdin_is_empty() {
        let ex = bash_executor().await;
        let result = ex
            .dispatch(bash_payload(
                "stdin",
                "if read -r line; then exit 3; fi",
                Some(10),
            ))
            .await;
        assert!(result.is_ok(), "unexpected result: {result:?}");
    }

    #[tokio::test]
    async fn a_never_token_never_fires() {
        let mut t = CancelToken::never();
        assert!(!t.is_cancelled());
        let waited = tokio::time::timeout(Duration::from_millis(50), t.cancelled()).await;
        assert!(waited.is_err());
        let (h, mut t) = CancelToken::pair();
        h.cancel();
        t.cancelled().await;
        assert!(t.is_cancelled());
    }

    #[tokio::test]
    async fn operator_crash_is_reported_promptly() {
        // The task's parent is the operator; kill it without letting it report.
        let ex = bash_executor().await;
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            ex.dispatch(bash_payload("crash", "kill -9 $PPID; sleep 30", None)),
        )
        .await
        .expect("a crashed operator must not wait out the heartbeat timeout");
        assert!(
            matches!(result, Err(ExecutorError::OperatorExited { .. })),
            "unexpected result: {result:?}"
        );
    }

    #[tokio::test]
    async fn grpc_heartbeat_timeout_kills_stuck_task() {
        let ex = bash_executor().await;
        let err = ex
            .dispatch(bash_payload("grpc-stuck", "sleep 60", Some(2)))
            .await
            .unwrap_err();
        assert!(matches!(err, ExecutorError::TaskTimedOut { .. }));
    }

    /// When TINYDAG_CONTROL_ENDPOINT is absent op-bash must exit non-zero.
    #[tokio::test]
    async fn missing_endpoint_exits_with_error() {
        use std::process::Command;

        let test_bin = std::env::current_exe().expect("can't locate test binary");
        let binary = test_bin
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("tinydag-op-bash");

        let payload = bash_payload("node-1", "echo hi", None);
        let stdin_json = serde_json::to_string(&payload).unwrap();

        let output = Command::new(&binary)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .env_remove("TINYDAG_CONTROL_ENDPOINT")
            .spawn()
            .and_then(|mut child| {
                use std::io::Write;
                child
                    .stdin
                    .take()
                    .unwrap()
                    .write_all(stdin_json.as_bytes())
                    .unwrap();
                child.wait_with_output()
            })
            .unwrap();

        assert!(
            !output.status.success(),
            "should exit non-zero without endpoint"
        );
    }
}
