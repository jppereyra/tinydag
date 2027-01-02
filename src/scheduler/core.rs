//! The pure scheduler core (design/09 §Shape): `Core::handle(input, now_ms, &mut effects)`.
//!
//! No tokio, no clock, no I/O. Every call opens a tick, applies one input to the region,
//! closes the tick, and appends what the outside world must do to `effects`. The driver
//! (slice 5) runs those effects only after the tick is closed.
//!
//! Properties pinned by the tests below:
//! - **Deterministic:** the same inputs with the same `now_ms` give the same effects and
//!   the same region bytes. Nothing on an effect path iterates a `HashMap`.
//! - **`handle` owns the tick:** it is closed on every path, errors included.
//! - **Errors write nothing:** after an error the region is byte-identical except
//!   `LoopLine.seq` and `LoopLine.now_ms`, which every tick writes.
//! - **Time never goes back:** a `now_ms` below the last one is clamped to it and counted.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;

use crate::dag::DagDef;
use crate::plan::Plan;

use super::blocks::{BlockError, class_of};
use super::region::{
    Lifecycle, NONE_U32, Overlap, RunRow, RunState, TaskRow, TaskState, Trigger as RowTrigger,
    task_flags,
};
use super::tables::{Caps, Handle, Table, Tables};
use super::timers::{HeapTimers, Timer, TimerKind, Timers};

/// One thing that happened to the scheduler.
#[derive(Debug, Clone)]
pub enum Input {
    Register(Arc<DagDef>),
    /// Sets a registered pipeline's admission limits.
    SetLimits {
        dag_id: String,
        limits: Limits,
    },
    /// A manual run request. `run_id` comes from the caller, so the core stays
    /// deterministic.
    Trigger {
        dag_id: String,
        run_id: [u8; 16],
    },
    /// How many tasks may be dispatched at once (default: unlimited).
    SetBudget {
        slots: u32,
    },
    /// The current attempt of a dispatched task succeeded.
    TaskSucceeded {
        task: Handle,
        attempt: u64,
        outputs: serde_json::Value,
    },
    /// The current attempt of a dispatched task failed. `error` is an [`error_code`].
    TaskFailed {
        task: Handle,
        attempt: u64,
        error: u8,
    },
    /// Stops a run. A queued run leaves the queue; a running one is stopped like
    /// fail-fast and finishes once its in-flight tasks report.
    Cancel {
        run_id: [u8; 16],
    },
    /// The attempt's process is gone (v1: its executor future resolved; slice 3:
    /// `Exited`), so its dispatch slot is free. An accepted terminal settles the
    /// verdict but keeps the slot until this arrives. Idempotent: a second or
    /// stray one is counted ([`Core::stray_releases`]) and changes nothing.
    /// Commutes with the terminal (Sibilla 016): one for a still-live attempt
    /// frees the slot at once (the process is gone) and the terminal, when it
    /// comes, holds nothing. Any order of {terminal, Released} ends the same.
    Released {
        task: Handle,
        attempt: u64,
    },
    /// The attempt's current operator connection ended (Sibilla 019: the driver
    /// sends it only for the current connection, after everything that connection
    /// forwarded). Every terminal it sent is applied by now, so an attempt whose
    /// process is also gone failed without a report: concluded at once, no grace.
    SessionClosed {
        task: Handle,
        attempt: u64,
    },
    /// A new connection bound the attempt (Livia 025): an earlier `SessionClosed`
    /// no longer holds, so a gone process waits out the grace again.
    SessionOpened {
        task: Handle,
        attempt: u64,
    },
    /// Nothing but time passing: fires due timers (every input does that first).
    Tick,
}

/// Why a task attempt failed (`TaskRow.error`). Both fail the run the same way.
pub mod error_code {
    /// The task reported a failure.
    pub const FAILED: u8 = 1;
    /// The process exited without reporting a result.
    pub const EXITED_NO_REPORT: u8 = 2;
    /// The attempt ran past its node's `timeout_secs`.
    pub const TIMED_OUT: u8 = 3;
    /// Two predecessors produced the same declared input (`Core::payload`). The same
    /// inputs would conflict again, so this is never retried.
    pub const DUPLICATE_OUTPUT: u8 = 4;
    /// The executor's future panicked and the executor promised that proves the
    /// attempt's processes are gone (`Executor::panics_are_contained`). A panic
    /// is a bug, usually deterministic, so this is never retried.
    pub const PANICKED: u8 = 5;

    /// Whether a failure with this code may use the node's remaining attempts.
    /// A new code for a permanent failure (one that retrying can't fix) must be
    /// listed here, or it will burn the node's attempts.
    pub fn is_retryable(code: u8) -> bool {
        code != DUPLICATE_OUTPUT && code != PANICKED
    }
}

/// Why the core asks for an attempt to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelReason {
    /// The run is stopping (fail-fast or `Cancel`).
    Stop,
    /// The attempt passed its deadline; a retry, if any, is a new attempt.
    TimedOut,
}

/// How a run ended. Fixed by the event that started the stop (first cause wins).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOutcome {
    Succeeded,
    Failed,
    Cancelled,
}

/// Per-pipeline admission limits (design/09 D1). Default: one active, one queued, queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_active: u32,
    pub max_queued: u32,
    pub overlap: Overlap,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_active: 1,
            max_queued: 1,
            overlap: Overlap::QUEUE,
        }
    }
}

/// What the outside world must do (or learn) after the tick closes. Plain data, so tests
/// assert exact sequences.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    Registered {
        dag_id: String,
        pipeline: Handle,
        dag: Handle,
    },
    RunQueued {
        run_id: [u8; 16],
        run: Handle,
    },
    RunStarted {
        run_id: [u8; 16],
        run: Handle,
    },
    RunFinished {
        run_id: [u8; 16],
        outcome: RunOutcome,
    },
    /// Stop attempt `attempt` of node `node`. Either way its terminal report still
    /// comes back, and only then is its dispatch slot released.
    Cancel {
        run_id: [u8; 16],
        node: u16,
        task: Handle,
        attempt: u64,
        reason: CancelReason,
    },
    /// The core accepted a success for this attempt (not a late or duplicate one).
    TaskSucceeded {
        run_id: [u8; 16],
        node: u16,
        attempt: u64,
    },
    /// The core accepted this attempt as failed with `error` (a retry may follow).
    /// A late success after the deadline arrives here as `TIMED_OUT`.
    TaskFailed {
        run_id: [u8; 16],
        node: u16,
        attempt: u64,
        error: u8,
    },
    /// Start attempt `attempt` of node `node` of the run.
    Dispatch {
        run_id: [u8; 16],
        node: u16,
        task: Handle,
        attempt: u64,
    },
}

/// Task outputs, in memory until Phase 7 writes them to disk. Keyed by `(run_id, node)`
/// with the disk store's API in mind: callers never hold a borrow into the map.
#[derive(Debug, Default)]
pub struct Outputs {
    map: BTreeMap<([u8; 16], u16), serde_json::Value>,
}

impl Outputs {
    pub fn put(&mut self, run_id: [u8; 16], node: u16, v: serde_json::Value) {
        self.map.insert((run_id, node), v);
    }

    pub fn get(&self, run_id: [u8; 16], node: u16) -> Option<serde_json::Value> {
        self.map.get(&(run_id, node)).cloned()
    }

    /// Drops every output of a run (when the run is freed).
    pub fn remove_run(&mut self, run_id: [u8; 16]) {
        self.map.retain(|(r, _), _| *r != run_id);
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CoreError {
    #[error("DAG '{0}' is already registered")]
    DuplicateDagId(String),
    #[error("version hash of '{0}' is not 64 hex digits")]
    InvalidVersionHash(String),
    #[error("DAG '{0}' has no nodes")]
    EmptyDag(String),
    #[error("DAG '{dag_id}' has {nodes} nodes; the limit is 4096")]
    TooManyNodes { dag_id: String, nodes: usize },
    #[error("scheduler is full: no free pipeline or DAG slot")]
    Capacity,
    #[error("no DAG '{0}' is registered")]
    UnknownDag(String),
    #[error("DAG '{0}' is at its limits (overlap)")]
    Overlap(String),
    #[error("scheduler is full: no free run slot")]
    RunCapacity,
    #[error("run handle is stale")]
    StaleRun,
    #[error("a live run already has this run_id")]
    DuplicateRunId,
    #[error("no room in the task table for this run")]
    TaskCapacity,
    #[error("task handle or attempt is stale")]
    StaleTask,
    /// Two predecessors produced the same output name that the node declares as an
    /// input, so its inputs are ambiguous.
    #[error("node '{node_id}': input '{output_name}' is produced by more than one upstream node")]
    DuplicateOutput {
        node_id: String,
        output_name: String,
    },
    /// The scheduler is shutting down and takes no new inputs.
    #[error("the scheduler is shutting down")]
    ShuttingDown,
    /// `Cancel` for a run_id that is not queued or running.
    #[error("no queued or running run with this run_id")]
    UnknownRun,
}

/// How long a released (process gone) attempt may still deliver its terminal over
/// an open session before it fails `EXITED_NO_REPORT` (Sibilla 016).
pub const EXIT_GRACE_MS: i64 = 1_000;

/// The scheduler's state. Everything mutable is in the region (`tables`), except this
/// **cold state**, which Phase 7 must persist or rebuild on its own:
/// - `plans`: the compiled `Plan` of each live DAG slot, by slot index (rebuilt from the
///   stored DAG definitions);
/// - `by_name`: `dag_id` → pipeline handle (rebuilt);
/// - `runs`: `run_id` → handle of each live run (rebuilt from `RunRow.run_id`);
/// - `ring`: the ready ring of tasks to dispatch (loop memory, rebuilt from Ready rows;
///   `task_flags::IN_RING` in the row keeps it free of duplicates);
/// - `outputs`: task outputs (Phase 7 writes them to disk);
/// - `timers`: retry and deadline wake-ups (hints; rebuilt from `deadline_ms`);
/// - `budget` / `in_use`: dispatch slots (in_use rebuilt from Dispatched rows);
/// - `releasing`: attempts whose terminal was accepted but whose slot is still held
///   until `Released` (counted in `in_use`). Keyed by `(idx, gen, attempt)`, not a
///   row flag: a retry reuses the row and a finished run frees it, both possibly
///   before `Released`. Restore starts it empty and doesn't count it (phase 3);
///   phase 8 gives restored holds a grace, then releases them (plan 09);
/// - `last_now` / `clock_steps_back`: clock bookkeeping (not persisted).
///
/// Anything not listed here must live in the region.
pub struct Core {
    tables: Tables,
    plans: Vec<Option<Arc<Plan>>>,
    by_name: BTreeMap<String, Handle>,
    runs: BTreeMap<[u8; 16], Handle>,
    ring: VecDeque<Handle>,
    timers: HeapTimers,
    outputs: Outputs,
    budget: u32,
    in_use: u32,
    releasing: std::collections::BTreeSet<(u32, u32, u64)>,
    /// Live attempts whose `Released` came before their terminal: slot already
    /// freed, the terminal then holds nothing (and removes the entry).
    released_early: std::collections::BTreeSet<(u32, u32, u64)>,
    /// Live attempts whose current session has closed (cleared at the terminal).
    session_closed: std::collections::BTreeSet<(u32, u32, u64)>,
    stray_releases: u64,
    last_now: i64,
    clock_steps_back: u64,
}

impl Core {
    pub fn new(caps: Caps) -> io::Result<Self> {
        Ok(Self {
            tables: Tables::new(caps)?,
            plans: Vec::new(),
            by_name: BTreeMap::new(),
            runs: BTreeMap::new(),
            ring: VecDeque::new(),
            timers: HeapTimers::new(),
            outputs: Outputs::default(),
            budget: u32::MAX,
            in_use: 0,
            releasing: std::collections::BTreeSet::new(),
            released_early: std::collections::BTreeSet::new(),
            session_closed: std::collections::BTreeSet::new(),
            stray_releases: 0,
            last_now: 0,
            clock_steps_back: 0,
        })
    }

    pub fn tables(&self) -> &Tables {
        &self.tables
    }

    /// How many times `handle` was given a `now_ms` earlier than the one before (or
    /// below zero).
    pub fn clock_steps_back(&self) -> u64 {
        self.clock_steps_back
    }

    /// Applies one input inside its own tick.
    pub fn handle(
        &mut self,
        input: Input,
        now_ms: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        // Same type as `Clock::now_ms`. `last_now` starts at 0, so a negative time is
        // clamped and counted like any other step back.
        if now_ms < self.last_now {
            self.clock_steps_back += 1;
        }
        let now = now_ms.max(self.last_now);
        self.last_now = now;
        // Every `now as u64` below relies on this: the clamp starts at 0.
        debug_assert!(now >= 0);
        self.tables.tick_begin(now as u64);
        // Due timers fire first, before the input (design/09 §The loop).
        let mut due = Vec::new();
        self.timers.drain_due(now, 4096, &mut due);
        for tm in due {
            self.fire(tm, now, effects);
        }
        let result = match input {
            Input::Tick => Ok(()),
            Input::Register(dag) => self.register(dag, effects),
            Input::SetLimits { dag_id, limits } => self.set_limits(&dag_id, limits, now, effects),
            Input::Trigger { dag_id, run_id } => self.trigger(&dag_id, run_id, now, effects),
            Input::SetBudget { slots } => {
                self.budget = slots;
                Ok(())
            }
            Input::TaskSucceeded {
                task,
                attempt,
                outputs,
            } => self.task_succeeded(task, attempt, outputs, now, effects),
            Input::TaskFailed {
                task,
                attempt,
                error,
            } => self.task_failed(task, attempt, error, now, effects),
            Input::Cancel { run_id } => self.cancel(run_id, now, effects),
            Input::Released { task, attempt } => {
                let k = (task.idx, task.generation, attempt);
                let live = matches!(self.in_flight(task, attempt), Ok(Some(_)));
                if self.releasing.remove(&k) {
                    self.in_use -= 1;
                    Ok(())
                } else if live && self.released_early.insert(k) {
                    self.in_use -= 1;
                    if self.session_closed.contains(&k) {
                        // Nothing more can arrive: fail now (kill -9 meets <100 ms).
                        self.task_failed(task, attempt, error_code::EXITED_NO_REPORT, now, effects)
                    } else {
                        self.timers.schedule(Timer {
                            due_ms: now + EXIT_GRACE_MS,
                            kind: TimerKind::ExitGrace,
                            idx: task.idx,
                            generation: task.generation,
                            attempt,
                        });
                        Ok(())
                    }
                } else {
                    self.stray_releases += 1;
                    Ok(())
                }
            }
            Input::SessionOpened { task, attempt } => {
                self.session_closed
                    .remove(&(task.idx, task.generation, attempt));
                Ok(())
            }
            Input::SessionClosed { task, attempt } => {
                let k = (task.idx, task.generation, attempt);
                if !matches!(self.in_flight(task, attempt), Ok(Some(_))) {
                    Ok(()) // its terminal came first: nothing to conclude
                } else if self.released_early.contains(&k) {
                    self.task_failed(task, attempt, error_code::EXITED_NO_REPORT, now, effects)
                } else {
                    self.session_closed.insert(k);
                    Ok(())
                }
            }
        };
        // The pump runs inside the tick, after the input, on every path.
        self.pump(now, effects);
        self.tables.tick_end();
        result
    }

    /// Checks everything first, then writes: an error leaves the region untouched.
    fn register(&mut self, dag: Arc<DagDef>, effects: &mut Vec<Effect>) -> Result<(), CoreError> {
        let dag_id = dag.dag_id().to_string();
        if self.by_name.contains_key(&dag_id) {
            return Err(CoreError::DuplicateDagId(dag_id));
        }
        let hash = hex32(dag.version_hash())
            .ok_or_else(|| CoreError::InvalidVersionHash(dag_id.clone()))?;
        let n_nodes = dag.nodes().len();
        // Class 0 is a real class (1 row), so a bad node count must fail, not default.
        let class = match class_of(n_nodes) {
            Ok(c) => c as u8,
            Err(BlockError::Empty) => return Err(CoreError::EmptyDag(dag_id)),
            Err(BlockError::TooBig { .. }) => {
                return Err(CoreError::TooManyNodes {
                    dag_id,
                    nodes: n_nodes,
                });
            }
            Err(e) => unreachable!("class_of only fails with Empty or TooBig: {e}"),
        };
        if !self.tables.can_alloc(Table::Pipe) || !self.tables.can_alloc(Table::Dag) {
            return Err(CoreError::Capacity);
        }
        let plan = Arc::new(Plan::new(dag));
        let p = self.tables.alloc(Table::Pipe).expect("checked can_alloc");
        let d = self.tables.alloc(Table::Dag).expect("checked can_alloc");
        let slot = self.tables.dag_mut(d).expect("just allocated");
        slot.hash = hash;
        slot.refs = 1;
        slot.pipeline = p.idx;
        slot.n_nodes = n_nodes as u32;
        slot.class = class;
        let pipe = self.tables.pipe_mut(p).expect("just allocated");
        pipe.dag = d.idx;
        pipe.q_head = NONE_U32;
        pipe.q_tail = NONE_U32;
        pipe.next = NONE_U32;
        let l = Limits::default();
        pipe.max_active = l.max_active;
        pipe.max_queued = l.max_queued;
        pipe.overlap = l.overlap;
        pipe.trigger = RowTrigger::MANUAL;
        pipe.lifecycle = Lifecycle::ACTIVE;
        let i = d.idx as usize;
        if self.plans.len() <= i {
            self.plans.resize(i + 1, None);
        }
        self.plans[i] = Some(plan);
        self.by_name.insert(dag_id.clone(), p);
        effects.push(Effect::Registered {
            dag_id,
            pipeline: p,
            dag: d,
        });
        Ok(())
    }
}

impl Core {
    fn pipeline(&self, dag_id: &str) -> Result<Handle, CoreError> {
        self.by_name
            .get(dag_id)
            .copied()
            .ok_or_else(|| CoreError::UnknownDag(dag_id.to_string()))
    }

    /// Raising `max_active` admits queued runs right away, so a pipeline set to 0 and
    /// back can't leave its queue stuck.
    fn set_limits(
        &mut self,
        dag_id: &str,
        l: Limits,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let p = self.pipeline(dag_id)?;
        let pipe = self.tables.pipe_mut(p).expect("by_name holds live handles");
        pipe.max_active = l.max_active;
        pipe.max_queued = l.max_queued;
        pipe.overlap = l.overlap;
        self.admit_from_queue(p, now, effects);
        Ok(())
    }

    /// Starts queued runs from the FIFO head while the pipeline has room.
    fn admit_from_queue(&mut self, p: Handle, now: i64, effects: &mut Vec<Effect>) {
        loop {
            let pipe = *self.tables.pipe(p).expect("live");
            if pipe.q_head == NONE_U32 || pipe.active >= pipe.max_active {
                return;
            }
            if !self.tables.can_start_tasks(self.n_nodes(pipe.dag)) {
                return; // stays queued until task rows free up
            }
            let h = self
                .tables
                .handle_at(Table::Run, pipe.q_head)
                .expect("queued run is live");
            let next = self.tables.run(h).expect("live").next;
            let pipe = self.tables.pipe_mut(p).expect("live");
            pipe.q_head = next;
            if next == NONE_U32 {
                pipe.q_tail = NONE_U32;
            }
            pipe.queued -= 1;
            self.tables.run_mut(h).expect("live").next = NONE_U32;
            self.start_run(p, h, now, effects);
        }
    }

    /// Admission (design/09 §The loop): start if under `max_active` (or overlap Allow),
    /// else queue if under `max_queued` (and overlap is not Skip), else `Overlap`.
    /// All checks run before the first write.
    fn trigger(
        &mut self,
        dag_id: &str,
        run_id: [u8; 16],
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let p = self.pipeline(dag_id)?;
        let pipe = *self.tables.pipe(p).expect("by_name holds live handles");
        let room = pipe.active < pipe.max_active || pipe.overlap == Overlap::ALLOW;
        let fits = self.tables.can_start_tasks(self.n_nodes(pipe.dag));
        let start = room && fits;
        let queue = !start && pipe.overlap == Overlap::QUEUE && pipe.queued < pipe.max_queued;
        if !start && !queue {
            return Err(if room {
                CoreError::TaskCapacity
            } else {
                CoreError::Overlap(dag_id.to_string())
            });
        }
        if self.runs.contains_key(&run_id) {
            return Err(CoreError::DuplicateRunId);
        }
        if !self.tables.can_alloc(Table::Run) {
            return Err(CoreError::RunCapacity);
        }
        let d = self
            .tables
            .handle_at(Table::Dag, pipe.dag)
            .expect("a pipeline's dag slot is live");
        let run = self.tables.alloc(Table::Run).expect("checked can_alloc");
        let r = self.tables.run_mut(run).expect("just allocated");
        r.run_id = run_id;
        r.queued_ms = now as u64;
        r.pipeline = p.idx;
        r.dag = d.idx;
        r.next = NONE_U32;
        r.trigger = RowTrigger::MANUAL;
        self.tables
            .ctx_mut(run)
            .expect("follows the run")
            .scheduled_ms = now as u64;
        self.tables.dag_mut(d).expect("live").refs += 1;
        self.runs.insert(run_id, run);
        if start {
            self.start_run(p, run, now, effects);
        } else {
            self.tables.run_mut(run).expect("live").state = RunState::QUEUED;
            let pipe = self.tables.pipe_mut(p).expect("live");
            pipe.queued += 1;
            let tail = pipe.q_tail;
            pipe.q_tail = run.idx;
            if tail == NONE_U32 {
                pipe.q_head = run.idx;
            } else {
                let t = self
                    .tables
                    .handle_at(Table::Run, tail)
                    .expect("queued run is live");
                self.tables.run_mut(t).expect("live").next = run.idx;
            }
            effects.push(Effect::RunQueued { run_id, run });
        }
        Ok(())
    }

    fn start_run(&mut self, p: Handle, run: Handle, now: i64, effects: &mut Vec<Effect>) {
        let r = self.tables.run_mut(run).expect("live");
        r.state = RunState::RUNNING;
        r.started_ms = now as u64;
        let run_id = r.run_id;
        let dag = r.dag;
        self.tables.pipe_mut(p).expect("live").active += 1;
        effects.push(Effect::RunStarted { run_id, run });
        let plan = self.plans[dag as usize]
            .clone()
            .expect("live dag has a plan");
        let n = plan.dag().nodes.len();
        self.tables
            .start_tasks(run, n)
            .expect("admission checked task space");
        self.tables.run_mut(run).expect("live").remaining = n as u16;
        for (i, &deps) in plan.in_degree().iter().enumerate() {
            let t = self
                .tables
                .task_handle(run, i as u16)
                .expect("just started");
            let row = self.tables.task_mut(t).expect("live");
            row.deps_left = deps as u16;
            row.state = TaskState::PENDING;
        }
        for &root in plan.roots() {
            let t = self
                .tables
                .task_handle(run, root as u16)
                .expect("just started");
            self.make_ready(t);
        }
    }

    fn n_nodes(&self, dag_idx: u32) -> usize {
        let d = self
            .tables
            .handle_at(Table::Dag, dag_idx)
            .expect("live dag");
        self.tables.dag(d).expect("live").n_nodes as usize
    }

    /// Pending → Ready, onto the ring unless it is already there.
    fn make_ready(&mut self, t: Handle) {
        let row = self.tables.task_mut(t).expect("live");
        row.state = TaskState::READY;
        if row.flags & task_flags::IN_RING == 0 {
            row.flags |= task_flags::IN_RING;
            self.ring.push_back(t);
        }
    }

    /// Dispatches Ready tasks from the ring while dispatch slots are free. Stale entries
    /// (freed rows, or rows no longer Ready) are dropped.
    fn pump(&mut self, now: i64, effects: &mut Vec<Effect>) {
        while self.in_use < self.budget {
            let Some(t) = self.ring.pop_front() else {
                return;
            };
            let Some(row) = self.tables.task_mut(t) else {
                continue; // the run went away
            };
            row.flags &= !task_flags::IN_RING;
            if row.state != TaskState::READY {
                continue;
            }
            row.state = TaskState::DISPATCHED;
            row.attempt += 1;
            row.dispatched_ms = now as u64;
            let (attempt, node, run_idx) = (row.attempt, row.node, row.run);
            let run = self
                .tables
                .handle_at(Table::Run, run_idx)
                .expect("task's run is live");
            let r = *self.tables.run(run).expect("live");
            let run_id = r.run_id;
            let (_, _, timeout) = self.policy(r.dag, node);
            let deadline = timeout.map_or(0, |s| now + s.max(1));
            self.tables.task_mut(t).expect("live").deadline_ms = deadline as u64;
            if deadline != 0 {
                self.arm(TimerKind::Deadline, t, attempt, deadline);
            }
            self.in_use += 1;
            effects.push(Effect::Dispatch {
                run_id,
                node,
                task: t,
                attempt,
            });
        }
    }

    /// First success of the current attempt: store outputs, release the slot, wake
    /// successors whose last dependency this was, and finish the run after its last
    /// task. Checks run before any write.
    fn task_succeeded(
        &mut self,
        t: Handle,
        attempt: u64,
        outputs: serde_json::Value,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let Some(row) = self.in_flight(t, attempt)? else {
            return Ok(()); // duplicate terminal: re-acked, nothing written
        };
        if row.state == TaskState::CANCELLING {
            return self.task_cancelled(t, now, effects);
        }
        if row.state == TaskState::TIMING_OUT {
            // The deadline came first: a late success still counts as timed out.
            self.hold_slot(t);
            return self.attempt_failed(t, error_code::TIMED_OUT, now, effects);
        }
        let run = self
            .tables
            .handle_at(Table::Run, row.run)
            .expect("task's run is live");
        let r = *self.tables.run(run).expect("live");
        self.hold_slot(t);
        self.tables.task_mut(t).expect("live").state = TaskState::DONE;
        self.outputs.put(r.run_id, row.node, outputs);
        effects.push(Effect::TaskSucceeded {
            run_id: r.run_id,
            node: row.node,
            attempt: row.attempt,
        });
        let plan = self.plans[r.dag as usize]
            .clone()
            .expect("live dag has a plan");
        for &succ in plan.successors(u32::from(row.node)) {
            let s = self
                .tables
                .task_handle(run, succ as u16)
                .expect("same block");
            let srow = self.tables.task_mut(s).expect("live");
            srow.deps_left -= 1;
            if srow.deps_left == 0 && srow.state == TaskState::PENDING {
                self.make_ready(s);
            }
        }
        let rr = self.tables.run_mut(run).expect("live");
        rr.remaining -= 1;
        if rr.remaining == 0 {
            self.finish(run, now, effects)?;
        }
        Ok(())
    }

    /// The task row if `(t, attempt)` is in flight; `None` for a duplicate terminal of
    /// that attempt (re-acked, writes nothing); `StaleTask` for anything else.
    /// A *different* second terminal for the same attempt (a failure after a success,
    /// say) is a duplicate too: the first terminal wins at task level.
    /// An accepted terminal: the verdict is settled, the slot stays held until
    /// `Released` for this attempt (read before the row moves on to a retry).
    fn hold_slot(&mut self, t: Handle) {
        let attempt = self.tables.task(t).expect("live").attempt;
        self.session_closed.remove(&(t.idx, t.generation, attempt));
        if self.released_early.remove(&(t.idx, t.generation, attempt)) {
            return; // the process was gone first: its slot is already free
        }
        let fresh = self.releasing.insert((t.idx, t.generation, attempt));
        debug_assert!(fresh, "one terminal per attempt");
    }

    fn in_flight(&self, t: Handle, attempt: u64) -> Result<Option<TaskRow>, CoreError> {
        let row = *self.tables.task(t).ok_or(CoreError::StaleTask)?;
        if row.attempt != attempt {
            return Err(CoreError::StaleTask);
        }
        match row.state {
            TaskState::DISPATCHED
            | TaskState::RUNNING
            | TaskState::CANCELLING
            | TaskState::TIMING_OUT => Ok(Some(row)),
            // RetryWait/Ready/Pending with this attempt: it already failed (or timed out)
            // and a retry is coming, so a late report for it is a duplicate too.
            TaskState::DONE | TaskState::FAILED | TaskState::CANCELLED => Ok(None),
            TaskState::RETRY_WAIT | TaskState::READY | TaskState::PENDING if row.attempt > 0 => {
                Ok(None)
            }
            _ => Err(CoreError::StaleTask),
        }
    }

    /// The current attempt failed: the task is Failed and the run stops (fail-fast) with
    /// outcome Failed, unless it was already stopping. A failure while Cancelling is
    /// cancellation debris and does not change the outcome.
    fn task_failed(
        &mut self,
        t: Handle,
        attempt: u64,
        error: u8,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let Some(row) = self.in_flight(t, attempt)? else {
            return Ok(());
        };
        if row.state == TaskState::CANCELLING {
            self.tables.task_mut(t).expect("live").error = error;
            return self.task_cancelled(t, now, effects);
        }
        self.hold_slot(t);
        let error = if row.state == TaskState::TIMING_OUT {
            error_code::TIMED_OUT // the deadline came first
        } else {
            error
        };
        self.attempt_failed(t, error, now, effects)
    }

    /// The current attempt is over and failed (its slot is already released): retry
    /// if the node has attempts left, otherwise the task is Failed and the run stops.
    fn attempt_failed(
        &mut self,
        t: Handle,
        error: u8,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let row = *self.tables.task(t).expect("live");
        let run = self
            .tables
            .handle_at(Table::Run, row.run)
            .expect("task's run is live");
        let (dag, run_id) = {
            let r = self.tables.run(run).expect("live");
            (r.dag, r.run_id)
        };
        effects.push(Effect::TaskFailed {
            run_id,
            node: row.node,
            attempt: row.attempt,
            error,
        });
        let (max_attempts, delay, _) = self.policy(dag, row.node);
        let tr = self.tables.task_mut(t).expect("live");
        tr.error = error;
        if error_code::is_retryable(error)
            && u32::from(tr.retries_used) + 1 < max_attempts
            && tr.retries_used < u8::MAX
        {
            tr.retries_used += 1;
            tr.deadline_ms = 0;
            if delay == 0 {
                self.make_ready(t);
            } else {
                let tr = self.tables.task_mut(t).expect("live");
                tr.state = TaskState::RETRY_WAIT;
                tr.deadline_ms = (now + delay) as u64;
                self.arm(TimerKind::Retry, t, row.attempt, now + delay);
            }
            return Ok(());
        }
        tr.state = TaskState::FAILED;
        let rr = self.tables.run_mut(run).expect("live");
        rr.remaining -= 1;
        rr.failed_node = row.node;
        self.stop_run(run, RunState::FAILING, effects);
        self.finish_if_drained(run, now, effects)
    }

    /// A Cancelling task reported (any terminal): Cancelled, slot released.
    fn task_cancelled(
        &mut self,
        t: Handle,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.hold_slot(t);
        let row = self.tables.task_mut(t).expect("checked");
        row.state = TaskState::CANCELLED;
        let run_idx = row.run;
        let run = self
            .tables
            .handle_at(Table::Run, run_idx)
            .expect("task's run is live");
        self.tables.run_mut(run).expect("live").remaining -= 1;
        self.finish_if_drained(run, now, effects)
    }

    /// Starts the stopping walk once (first cause wins: the outcome is written here, not
    /// when the run drains). Pending/Ready → Skipped; Dispatched/Running → Cancelling
    /// plus a `Cancel` effect. A run already stopping is left as it is.
    fn stop_run(&mut self, run: Handle, cause: RunState, effects: &mut Vec<Effect>) {
        let r = *self.tables.run(run).expect("live");
        if r.state != RunState::RUNNING {
            return;
        }
        self.tables.run_mut(run).expect("live").state = cause;
        let mut skipped = 0u16;
        for i in 0..self.n_nodes(r.dag) {
            let t = self
                .tables
                .task_handle(run, i as u16)
                .expect("running run has its block");
            let gone = {
                let row = self.tables.task(t).expect("live");
                self.released_early
                    .contains(&(t.idx, t.generation, row.attempt))
            };
            let row = self.tables.task_mut(t).expect("live");
            match row.state {
                TaskState::PENDING | TaskState::READY | TaskState::RETRY_WAIT => {
                    row.state = TaskState::SKIPPED;
                    skipped += 1;
                }
                // Its process is already gone (Livia 017.3 test 7): no terminal will
                // come, so it is Cancelled now, like `task_cancelled`; the grace
                // timer finds no entry and does nothing.
                TaskState::DISPATCHED | TaskState::RUNNING | TaskState::TIMING_OUT if gone => {
                    row.state = TaskState::CANCELLED;
                    skipped += 1;
                    self.hold_slot(t); // removes the entry, holds nothing
                }
                TaskState::DISPATCHED | TaskState::RUNNING => {
                    row.state = TaskState::CANCELLING;
                    effects.push(Effect::Cancel {
                        run_id: r.run_id,
                        node: row.node,
                        task: t,
                        attempt: row.attempt,
                        reason: CancelReason::Stop,
                    });
                }
                // Already asked to stop (TimedOut): now it just drains with the run.
                TaskState::TIMING_OUT => row.state = TaskState::CANCELLING,
                _ => {}
            }
        }
        self.tables.run_mut(run).expect("live").remaining -= skipped;
    }

    fn finish_if_drained(
        &mut self,
        run: Handle,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if self.tables.run(run).expect("live").remaining == 0 {
            self.finish(run, now, effects)?;
        }
        Ok(())
    }

    /// `Cancel`: a queued run is unlinked and freed (it held no slot and no tasks); a
    /// running one starts the stopping walk; a stopping one is unchanged (first cause
    /// wins). Unknown and finished run_ids are `UnknownRun` and write nothing.
    fn cancel(
        &mut self,
        run_id: [u8; 16],
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let run = *self.runs.get(&run_id).ok_or(CoreError::UnknownRun)?;
        let r = *self.tables.run(run).expect("runs holds live handles");
        match r.state {
            RunState::QUEUED => {
                self.unqueue(run, &r);
                self.release_dag(r.dag);
                self.tables.free(Table::Run, run).expect("current");
                self.runs.remove(&run_id);
                effects.push(Effect::RunFinished {
                    run_id,
                    outcome: RunOutcome::Cancelled,
                });
                Ok(())
            }
            RunState::RUNNING => {
                self.stop_run(run, RunState::CANCELLING, effects);
                self.finish_if_drained(run, now, effects)
            }
            _ => Ok(()),
        }
    }

    /// A node's `(max_attempts, delay_ms, timeout_ms)`. `max_attempts` counts the
    /// first attempt; 0 is treated as 1, and more than 256 as 256 (`retries_used` is
    /// a `u8`). A timeout of 0 is armed as 1 ms, since `deadline_ms == 0` means none.
    fn policy(&self, dag: u32, node: u16) -> (u32, i64, Option<i64>) {
        let plan = self.plans[dag as usize]
            .as_ref()
            .expect("live dag has a plan");
        let n = plan.node(u32::from(node));
        let ms = |s: u64| i64::try_from(s.saturating_mul(1000)).unwrap_or(i64::MAX / 2);
        (
            n.retry.max_attempts.clamp(1, 256),
            ms(n.retry.delay_secs),
            n.timeout_secs.map(ms),
        )
    }

    fn arm(&mut self, kind: TimerKind, t: Handle, attempt: u64, due_ms: i64) {
        self.timers.schedule(Timer {
            due_ms,
            kind,
            idx: t.idx,
            generation: t.generation,
            attempt,
        });
    }

    /// Applies one fired timer if the row still agrees (the `Timers` contract):
    /// same generation and attempt, a state that matches the kind, and
    /// `deadline_ms == due_ms`. Anything else is a stale hint and is dropped.
    fn fire(&mut self, tm: Timer, now: i64, effects: &mut Vec<Effect>) {
        let t = Handle {
            idx: tm.idx,
            generation: tm.generation,
        };
        if tm.kind == TimerKind::ExitGrace {
            // Valid only while the attempt is still waiting for its terminal.
            if self
                .released_early
                .contains(&(tm.idx, tm.generation, tm.attempt))
            {
                let _ = self.task_failed(t, tm.attempt, error_code::EXITED_NO_REPORT, now, effects);
            }
            return;
        }
        let Some(row) = self.tables.task(t).copied() else {
            return;
        };
        if row.attempt != tm.attempt || row.deadline_ms != tm.due_ms as u64 {
            return;
        }
        match (tm.kind, row.state) {
            (TimerKind::Retry, TaskState::RETRY_WAIT) => {
                self.tables.task_mut(t).expect("live").deadline_ms = 0;
                self.make_ready(t);
            }
            (TimerKind::Deadline, TaskState::DISPATCHED | TaskState::RUNNING) => {
                let run = self
                    .tables
                    .handle_at(Table::Run, row.run)
                    .expect("task's run is live");
                let run_id = self.tables.run(run).expect("live").run_id;
                effects.push(Effect::Cancel {
                    run_id,
                    node: row.node,
                    task: t,
                    attempt: row.attempt,
                    reason: CancelReason::TimedOut,
                });
                // Like Stop, Cancel is only a request: the attempt keeps its slot
                // until it reports, so a hung task never gets a live twin.
                self.tables.task_mut(t).expect("live").state = TaskState::TIMING_OUT;
            }
            _ => {}
        }
    }

    /// Drops a run's reference to its DAG slot. The one place runs release a DAG, so
    /// retiring (freeing a slot at refs 0, later phases) hooks in here.
    fn release_dag(&mut self, dag_idx: u32) {
        let d = self.tables.handle_at(Table::Dag, dag_idx).expect("live");
        self.tables.dag_mut(d).expect("live").refs -= 1;
    }

    /// Unlinks a queued run from its pipeline's FIFO (O(queue length)).
    fn unqueue(&mut self, run: Handle, r: &RunRow) {
        let p = self
            .tables
            .handle_at(Table::Pipe, r.pipeline)
            .expect("a run's pipeline is live");
        let pipe = *self.tables.pipe(p).expect("live");
        let (mut prev, mut cur) = (NONE_U32, pipe.q_head);
        while cur != run.idx {
            prev = cur;
            let h = self
                .tables
                .handle_at(Table::Run, cur)
                .expect("queued run is live");
            cur = self.tables.run(h).expect("live").next;
        }
        if prev == NONE_U32 {
            self.tables.pipe_mut(p).expect("live").q_head = r.next;
        } else {
            let h = self.tables.handle_at(Table::Run, prev).expect("live");
            self.tables.run_mut(h).expect("live").next = r.next;
        }
        let pm = self.tables.pipe_mut(p).expect("live");
        if pm.q_tail == run.idx {
            pm.q_tail = prev;
        }
        pm.queued -= 1;
    }

    /// What the executor needs for the current attempt of a dispatched task: the run
    /// context and the node's declared inputs, taken from its predecessors'
    /// outputs (same rules as `runner::run`: undeclared outputs are not forwarded,
    /// and a declared name produced twice is `DuplicateOutput`). Read-only.
    pub fn payload(&self, t: Handle) -> Result<crate::executor::DispatchPayload, CoreError> {
        let row = *self.tables.task(t).ok_or(CoreError::StaleTask)?;
        if !matches!(row.state, TaskState::DISPATCHED | TaskState::RUNNING) {
            return Err(CoreError::StaleTask); // only a live attempt has a payload
        }
        let run = self
            .tables
            .handle_at(Table::Run, row.run)
            .ok_or(CoreError::StaleTask)?;
        let r = *self.tables.run(run).ok_or(CoreError::StaleTask)?;
        let plan = self.plans[r.dag as usize]
            .as_ref()
            .expect("live dag has a plan");
        let dag = plan.dag();
        let node = plan.node(u32::from(row.node));
        // A HashMap, like the payload's field. If payloads ever join the determinism
        // log, switch to a BTreeMap so their order is fixed.
        let mut inputs = std::collections::HashMap::new();
        for &pred in plan.predecessors(u32::from(row.node)) {
            let Some(out) = self.outputs.get(r.run_id, pred as u16) else {
                continue;
            };
            // The driver stores executor outputs (a `HashMap`) as a JSON object, so
            // this always matches, like `runner::run` which only sees maps.
            debug_assert!(out.is_object(), "outputs are stored as objects");
            let Some(out) = out.as_object() else {
                continue;
            };
            for (name, value) in out {
                if !node.inputs.iter().any(|s| s == name) {
                    continue;
                }
                if inputs.insert(name.clone(), value.clone()).is_some() {
                    return Err(CoreError::DuplicateOutput {
                        node_id: node.id.clone(),
                        output_name: name.clone(),
                    });
                }
            }
        }
        let ctx = crate::executor::RunContext {
            run_id: r.run_id.iter().map(|b| format!("{b:02x}")).collect(),
            dag_id: dag.dag_id.clone(),
            pipeline_id: dag.pipeline_id.clone(),
            dag_version: dag.version_hash.clone(),
            team: dag.team.clone(),
            user: dag.user.clone(),
            trigger_type: crate::runner::trigger_type_str(&dag.trigger).to_string(),
        };
        Ok(crate::executor::DispatchPayload::from_node(
            node,
            ctx,
            inputs,
            dag.params.clone(),
        ))
    }

    /// The earliest armed timer, for the driver's sleep (may be stale: an early
    /// wake that fires nothing is expected).
    pub fn next_due(&self) -> Option<i64> {
        self.timers.next_due()
    }

    /// Every queued or running run, in run_id order.
    pub fn live_run_ids(&self) -> Vec<[u8; 16]> {
        self.runs.keys().copied().collect()
    }

    /// Dispatch slots held right now (attempts dispatched and not yet terminal).
    pub fn in_use(&self) -> u32 {
        self.in_use
    }

    /// Attempts whose terminal was accepted but whose slot isn't released yet.
    pub fn releasing(&self) -> usize {
        self.releasing.len()
    }

    /// `Released` inputs that matched no held slot (duplicates and strays).
    /// Live attempts released before their terminal.
    pub fn released_early(&self) -> usize {
        self.released_early.len()
    }

    pub fn stray_releases(&self) -> u64 {
        self.stray_releases
    }

    /// Output of `node` in a live run (outputs are dropped when the run is freed).
    pub fn output(&self, run_id: [u8; 16], node: u16) -> Option<serde_json::Value> {
        self.outputs.get(run_id, node)
    }

    /// Frees the run, releases its pipeline slot, then admits the queue head (O(1)).
    fn finish(
        &mut self,
        run: Handle,
        now: i64,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let r = *self.tables.run(run).ok_or(CoreError::StaleRun)?;
        let outcome = match r.state {
            RunState::RUNNING => RunOutcome::Succeeded,
            RunState::FAILING => RunOutcome::Failed,
            RunState::CANCELLING => RunOutcome::Cancelled,
            _ => return Err(CoreError::StaleRun), // only admitted runs finish
        };
        let p = self
            .tables
            .handle_at(Table::Pipe, r.pipeline)
            .expect("a run's pipeline is live");
        self.release_dag(r.dag);
        self.tables.free(Table::Run, run).expect("current");
        // Livia 025: an attempt whose terminal never came (e.g. freed while
        // Cancelling) must not leave entries behind. Its rows are stale now.
        let tables = &self.tables;
        let live = |k: &(u32, u32, u64)| {
            tables.is_current(
                Table::Task,
                Handle {
                    idx: k.0,
                    generation: k.1,
                },
            )
        };
        self.session_closed.retain(live);
        self.released_early.retain(live);
        self.runs.remove(&r.run_id);
        self.outputs.remove_run(r.run_id);
        effects.push(Effect::RunFinished {
            run_id: r.run_id,
            outcome,
        });
        self.tables.pipe_mut(p).expect("live").active -= 1;
        // Freed task rows may unblock any pipeline's queue, not just this one: try
        // them all in `by_name` order (deterministic). Slice 5's global admission list
        // replaces this scan.
        let pipes: Vec<Handle> = self.by_name.values().copied().collect();
        for q in pipes {
            self.admit_from_queue(q, now, effects);
        }
        Ok(())
    }
}

/// Parses 64 hex digits into 32 bytes.
fn hex32(s: &str) -> Option<[u8; 32]> {
    let b = s.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let mut out = [0u8; 32];
    for (i, o) in out.iter_mut().enumerate() {
        *o = digit(b[2 * i])? << 4 | digit(b[2 * i + 1])?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn caps(n: u32) -> Caps {
        Caps {
            pipe: n,
            dag: n,
            run: n,
            task: n,
        }
    }

    fn dag(id: &str) -> Arc<DagDef> {
        dag_n(id, 1)
    }

    fn dag_n(id: &str, nodes: usize) -> Arc<DagDef> {
        let mut d = DagDef::new(id);
        d.nodes = (0..nodes)
            .map(|i| crate::dag::Node {
                id: format!("n{i}"),
                task_ref: crate::operators::TaskRef::stub(),
                retry: Default::default(),
                timeout_secs: None,
                inputs: vec![],
                outputs: vec![],
            })
            .collect();
        d.version_hash = d.compute_version_hash();
        Arc::new(d)
    }

    /// The region with the loop line (written by every tick) blanked out.
    fn region_minus_loop_line(c: &Core) -> Vec<u8> {
        let mut b = c.tables().region_bytes().to_vec();
        let start = std::mem::offset_of!(super::super::region::Chunk0, loop_line);
        b[start..start + 64].fill(0);
        b
    }

    #[test]
    fn register_writes_rows_and_reports() {
        let mut c = Core::new(caps(4)).unwrap();
        let mut fx = Vec::new();
        c.handle(Input::Register(dag("a")), 10, &mut fx).unwrap();
        let [
            Effect::Registered {
                dag_id,
                pipeline,
                dag: d,
            },
        ] = fx.as_slice()
        else {
            panic!("expected one Registered, got {fx:?}");
        };
        assert_eq!(dag_id, "a");
        let t = c.tables();
        assert_eq!(t.pipe(*pipeline).unwrap().dag, d.idx);
        assert_eq!(t.dag(*d).unwrap().pipeline, pipeline.idx);
        assert!(t.seq().is_multiple_of(2), "tick closed");
    }

    #[test]
    fn duplicate_closes_the_tick_and_writes_nothing() {
        let mut c = Core::new(caps(4)).unwrap();
        c.handle(Input::Register(dag("a")), 10, &mut Vec::new())
            .unwrap();
        let before = region_minus_loop_line(&c);
        let mut fx = Vec::new();
        let r = c.handle(Input::Register(dag("a")), 20, &mut fx);
        assert_eq!(r, Err(CoreError::DuplicateDagId("a".into())));
        assert!(fx.is_empty());
        assert!(
            c.tables().seq().is_multiple_of(2),
            "tick closed after an error"
        );
        assert!(
            region_minus_loop_line(&c) == before,
            "error wrote to the region"
        );
    }

    #[test]
    fn capacity_error_writes_nothing() {
        let mut c = Core::new(caps(1)).unwrap();
        c.handle(Input::Register(dag("a")), 10, &mut Vec::new())
            .unwrap();
        let before = region_minus_loop_line(&c);
        let r = c.handle(Input::Register(dag("b")), 20, &mut Vec::new());
        assert_eq!(r, Err(CoreError::Capacity));
        assert!(c.tables().seq().is_multiple_of(2));
        assert!(region_minus_loop_line(&c) == before);
    }

    #[test]
    fn bad_node_counts_fail_and_write_nothing() {
        let mut c = Core::new(caps(4)).unwrap();
        let before = region_minus_loop_line(&c);
        let r = c.handle(Input::Register(dag_n("empty", 0)), 10, &mut Vec::new());
        assert_eq!(r, Err(CoreError::EmptyDag("empty".into())));
        let r = c.handle(Input::Register(dag_n("big", 4097)), 20, &mut Vec::new());
        let e = CoreError::TooManyNodes {
            dag_id: "big".into(),
            nodes: 4097,
        };
        assert_eq!(r, Err(e));
        assert!(region_minus_loop_line(&c) == before, "bad node count wrote");
        c.handle(Input::Register(dag_n("max", 4096)), 30, &mut Vec::new())
            .unwrap();
    }

    #[test]
    fn negative_time_is_clamped_and_counted() {
        let mut c = Core::new(caps(4)).unwrap();
        c.handle(Input::Register(dag("a")), -5, &mut Vec::new())
            .unwrap();
        assert_eq!(c.tables().hdr().loop_line.now_ms, 0);
        assert_eq!(c.clock_steps_back(), 1);
    }

    #[test]
    fn clock_stepping_back_is_clamped_and_counted() {
        let mut c = Core::new(caps(4)).unwrap();
        c.handle(Input::Register(dag("a")), 100, &mut Vec::new())
            .unwrap();
        c.handle(Input::Register(dag("b")), 50, &mut Vec::new())
            .unwrap();
        assert_eq!(c.tables().hdr().loop_line.now_ms, 100);
        assert_eq!(c.clock_steps_back(), 1);
    }

    /// The same input log gives the same effects, results and region bytes. Grows with
    /// every slice.
    #[test]
    fn same_inputs_same_everything() {
        let log: Vec<(Input, i64)> = vec![
            (Input::Register(dag("a")), 10),
            (Input::Register(dag("b")), 20),
            (Input::Register(dag("a")), 15),
            (Input::Register(dag("c")), 30),
            (limits("a", 1, 1, Overlap::QUEUE), 31),
            (trig("a", 1), 32),
            (trig("a", 2), 33),
            (trig("a", 3), 34),
            (trig("a", 4), 35),
            (trig("zz", 5), 36),
            (Input::SetBudget { slots: 1 }, 37),
        ];
        let run = || {
            let mut c = Core::new(caps(2)).unwrap();
            let mut fx = Vec::new();
            let results: Vec<_> = log
                .iter()
                .map(|(i, now)| c.handle(i.clone(), *now, &mut fx))
                .collect();
            (fx, results, c.tables().region_bytes().to_vec())
        };
        let (a, b) = (run(), run());
        assert_eq!(a.0, b.0, "effects");
        assert_eq!(a.1, b.1, "results");
        assert!(a.2 == b.2, "region bytes");
        assert_eq!(
            a.1[3],
            Err(CoreError::Capacity),
            "the log reaches an error path"
        );
        assert_eq!(
            a.1[8],
            Err(CoreError::Overlap("a".into())),
            "and the overlap path"
        );
    }

    fn trig(dag_id: &str, n: u8) -> Input {
        Input::Trigger {
            dag_id: dag_id.into(),
            run_id: [n; 16],
        }
    }

    fn limits(dag_id: &str, max_active: u32, max_queued: u32, overlap: Overlap) -> Input {
        Input::SetLimits {
            dag_id: dag_id.into(),
            limits: Limits {
                max_active,
                max_queued,
                overlap,
            },
        }
    }

    /// A core with DAG "a" registered and the given limits.
    fn core_with(l: Input) -> Core {
        let mut c = Core::new(caps(8)).unwrap();
        c.handle(Input::Register(dag("a")), 1, &mut Vec::new())
            .unwrap();
        c.handle(l, 2, &mut Vec::new()).unwrap();
        c
    }

    /// Feeds one input and returns its effects (panics on error).
    /// One input; its scheduling effects. The task verdicts (`TaskSucceeded` /
    /// `TaskFailed`) are left out so these tests keep pinning scheduling;
    /// `verdicts_are_emitted_only_for_accepted_terminals` pins the verdicts.
    fn step(c: &mut Core, i: Input, now: i64) -> Vec<Effect> {
        step_all(c, i, now)
            .into_iter()
            .filter(|e| !matches!(e, Effect::TaskSucceeded { .. } | Effect::TaskFailed { .. }))
            .collect()
    }

    fn step_all(c: &mut Core, i: Input, now: i64) -> Vec<Effect> {
        let mut fx = Vec::new();
        c.handle(i, now, &mut fx).unwrap();
        fx
    }

    /// 6a / Livia 094: a verdict comes before the run's finish, and a duplicate
    /// terminal gets none.
    #[test]
    fn verdicts_are_emitted_only_for_accepted_terminals() {
        let mut c = retry_core(2, 0, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        let fx = step_all(&mut c, fail(d.1, d.2), 11);
        assert!(matches!(
            fx[0],
            Effect::TaskFailed { node: 0, attempt, error: error_code::FAILED, .. } if attempt == d.2
        ));
        let d2 = dispatched(&fx)[0];
        let mut late = Vec::new();
        let _ = c.handle(fail(d.1, d.2), 12, &mut late); // stale or duplicate
        assert!(late.is_empty(), "a late terminal: no verdict");
        let fx = step_all(&mut c, ok(d2.1, d2.2, 0), 13);
        assert!(matches!(fx[0], Effect::TaskSucceeded { node: 0, attempt, .. } if attempt == d2.2));
        assert!(matches!(fx.last(), Some(Effect::RunFinished { .. })));
    }

    /// Finishes a one-node run by succeeding its only task.
    fn done(c: &mut Core, run: Handle, now: i64) -> Vec<Effect> {
        let t = c
            .tables()
            .task_handle(run, 0)
            .expect("running one-node run");
        let attempt = c.tables().task(t).unwrap().attempt;
        step(c, ok(t, attempt, 0), now)
    }

    fn started(fx: &[Effect]) -> Vec<[u8; 16]> {
        fx.iter()
            .filter_map(|e| match e {
                Effect::RunStarted { run_id, .. } => Some(*run_id),
                _ => None,
            })
            .collect()
    }

    fn run_of(fx: &[Effect]) -> Handle {
        fx.iter()
            .rev()
            .find_map(|e| match e {
                Effect::RunStarted { run, .. } | Effect::RunQueued { run, .. } => Some(*run),
                _ => None,
            })
            .unwrap_or_else(|| panic!("no run in {fx:?}"))
    }

    #[test]
    fn default_limits_start_one_queue_one_then_overlap() {
        let mut c = core_with(limits("a", 1, 1, Overlap::QUEUE));
        assert!(matches!(
            step(&mut c, trig("a", 1), 10)[..],
            [Effect::RunStarted { .. }, Effect::Dispatch { .. }]
        ));
        assert!(matches!(
            step(&mut c, trig("a", 2), 11)[..],
            [Effect::RunQueued { .. }]
        ));
        let before = region_minus_loop_line(&c);
        let mut fx = Vec::new();
        let r = c.handle(trig("a", 3), 12, &mut fx);
        assert_eq!(r, Err(CoreError::Overlap("a".into())));
        assert!(fx.is_empty());
        assert!(region_minus_loop_line(&c) == before, "overlap wrote");
    }

    #[test]
    fn skip_never_queues_and_allow_ignores_max_active() {
        let mut c = core_with(limits("a", 1, 5, Overlap::SKIP));
        step(&mut c, trig("a", 1), 10);
        let r = c.handle(trig("a", 2), 11, &mut Vec::new());
        assert_eq!(r, Err(CoreError::Overlap("a".into())));
        let mut c = core_with(limits("a", 1, 0, Overlap::ALLOW));
        for n in 1..=3 {
            assert_eq!(started(&step(&mut c, trig("a", n), 10)), [[n; 16]]);
        }
    }

    #[test]
    fn finish_admits_the_queue_in_fifo_order() {
        let mut c = core_with(limits("a", 1, 3, Overlap::QUEUE));
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        for n in 2..=4 {
            step(&mut c, trig("a", n), 10 + i64::from(n));
        }
        let fx = done(&mut c, r1, 20);
        assert_eq!(
            fx[0],
            Effect::RunFinished {
                run_id: [1; 16],
                outcome: RunOutcome::Succeeded
            },
            "release first"
        );
        assert_eq!(started(&fx), [[2; 16]], "then admit the head");
        let r2 = run_of(&fx);
        assert_eq!(started(&done(&mut c, r2, 21)), [[3; 16]]);
        let p = c.pipeline("a").unwrap();
        let pipe = *c.tables().pipe(p).unwrap();
        assert_eq!((pipe.active, pipe.queued), (1, 1));
        assert_eq!(pipe.q_head, pipe.q_tail, "one run left in the queue");
    }

    #[test]
    fn last_task_finishes_the_run_and_admits_the_queue() {
        let mut c = core_with(limits("a", 1, 1, Overlap::QUEUE));
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        step(&mut c, trig("a", 2), 11);
        let t = c.tables().task_handle(r1, 0).unwrap();
        let fx = done(&mut c, r1, 12);
        assert_eq!(
            fx[0],
            Effect::RunFinished {
                run_id: [1; 16],
                outcome: RunOutcome::Succeeded
            }
        );
        assert_eq!(started(&fx), [[2; 16]]);
        let again = c.handle(ok(t, 1, 0), 13, &mut Vec::new());
        assert_eq!(
            again,
            Err(CoreError::StaleTask),
            "finished run's task is stale"
        );
    }

    #[test]
    fn unknown_dag_and_run_capacity_write_nothing() {
        let mut c = Core::new(Caps {
            pipe: 2,
            dag: 2,
            run: 1,
            task: 2,
        })
        .unwrap();
        step(&mut c, Input::Register(dag("a")), 1);
        step(&mut c, limits("a", 5, 0, Overlap::QUEUE), 2);
        step(&mut c, trig("a", 1), 3);
        let before = region_minus_loop_line(&c);
        let r = c.handle(trig("b", 2), 4, &mut Vec::new());
        assert_eq!(r, Err(CoreError::UnknownDag("b".into())));
        let r = c.handle(trig("a", 3), 5, &mut Vec::new());
        assert_eq!(r, Err(CoreError::RunCapacity));
        assert!(region_minus_loop_line(&c) == before);
    }

    #[test]
    fn raising_max_active_admits_the_queue() {
        let mut c = core_with(limits("a", 0, 2, Overlap::QUEUE));
        assert!(started(&step(&mut c, trig("a", 1), 10)).is_empty());
        assert!(started(&step(&mut c, trig("a", 2), 11)).is_empty());
        let fx = step(&mut c, limits("a", 2, 2, Overlap::QUEUE), 12);
        assert_eq!(
            started(&fx),
            [[1; 16], [2; 16]],
            "both start, in FIFO order"
        );
        let pipe = *c.tables().pipe(c.pipeline("a").unwrap()).unwrap();
        assert_eq!((pipe.active, pipe.queued, pipe.q_head), (2, 0, NONE_U32));
    }

    #[test]
    fn live_duplicate_run_id_is_rejected_and_writes_nothing() {
        let mut c = core_with(limits("a", 2, 0, Overlap::QUEUE));
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        let before = region_minus_loop_line(&c);
        let r = c.handle(trig("a", 1), 11, &mut Vec::new());
        assert_eq!(r, Err(CoreError::DuplicateRunId));
        assert!(region_minus_loop_line(&c) == before);
        done(&mut c, r1, 12);
        step(&mut c, trig("a", 1), 13); // reusable once the first run is gone
    }

    #[test]
    fn runs_hold_a_dag_ref_until_they_finish() {
        let mut c = core_with(limits("a", 2, 0, Overlap::QUEUE));
        let p = c.pipeline("a").unwrap();
        let d = c
            .tables()
            .handle_at(Table::Dag, c.tables().pipe(p).unwrap().dag)
            .unwrap();
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        step(&mut c, trig("a", 2), 11);
        assert_eq!(c.tables().dag(d).unwrap().refs, 3, "pipeline + two runs");
        done(&mut c, r1, 12);
        assert_eq!(c.tables().dag(d).unwrap().refs, 2);
    }

    /// n0 -> {n1, n2} -> n3.
    fn diamond(id: &str) -> Arc<DagDef> {
        let mut d = (*dag_n(id, 4)).clone();
        for (f, t) in [(0, 1), (0, 2), (1, 3), (2, 3)] {
            d.edges.push(crate::dag::Edge {
                from: format!("n{f}"),
                to: format!("n{t}"),
            });
        }
        d.version_hash = d.compute_version_hash();
        Arc::new(d)
    }

    fn dispatched(fx: &[Effect]) -> Vec<(u16, Handle, u64)> {
        fx.iter()
            .filter_map(|e| match e {
                Effect::Dispatch {
                    node,
                    task,
                    attempt,
                    ..
                } => Some((*node, *task, *attempt)),
                _ => None,
            })
            .collect()
    }

    fn ok(t: Handle, attempt: u64, v: i64) -> Input {
        Input::TaskSucceeded {
            task: t,
            attempt,
            outputs: serde_json::json!({ "v": v }),
        }
    }

    #[test]
    fn diamond_runs_to_completion() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(diamond("d")), 1);
        let fx = step(&mut c, trig("d", 9), 10);
        let d0 = dispatched(&fx);
        assert_eq!(
            d0.iter().map(|x| x.0).collect::<Vec<_>>(),
            [0],
            "only the root"
        );
        assert_eq!(d0[0].2, 1, "first attempt");
        let fx = step(&mut c, ok(d0[0].1, 1, 0), 11);
        assert_eq!(c.output([9; 16], 0), Some(serde_json::json!({ "v": 0 })));
        let d12 = dispatched(&fx);
        assert_eq!(d12.iter().map(|x| x.0).collect::<Vec<_>>(), [1, 2]);
        assert!(
            dispatched(&step(&mut c, ok(d12[0].1, 1, 1), 12)).is_empty(),
            "n3 waits"
        );
        let d3 = dispatched(&step(&mut c, ok(d12[1].1, 1, 2), 13));
        assert_eq!(d3.iter().map(|x| x.0).collect::<Vec<_>>(), [3]);
        let fx = step(&mut c, ok(d3[0].1, 1, 3), 14);
        assert_eq!(
            fx,
            [Effect::RunFinished {
                run_id: [9; 16],
                outcome: RunOutcome::Succeeded
            }]
        );
        assert_eq!(c.output([9; 16], 0), None, "outputs go with the run");
        assert_eq!(
            c.tables().hdr().alloc[Table::Task as usize].live,
            0,
            "block freed"
        );
    }

    #[test]
    fn budget_limits_dispatch() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(diamond("d")), 1);
        step(&mut c, Input::SetBudget { slots: 1 }, 2);
        let r = dispatched(&step(&mut c, trig("d", 9), 10));
        assert!(
            dispatched(&step(&mut c, ok(r[0].1, 1, 0), 11)).is_empty(),
            "held"
        );
        let n1 = dispatched(&step(&mut c, released(r[0].1, 1), 11));
        assert_eq!(n1.iter().map(|x| x.0).collect::<Vec<_>>(), [1], "one slot");
        assert!(
            dispatched(&step(&mut c, ok(n1[0].1, 1, 1), 12)).is_empty(),
            "held"
        );
        let n2 = dispatched(&step(&mut c, released(n1[0].1, 1), 12));
        assert_eq!(
            n2.iter().map(|x| x.0).collect::<Vec<_>>(),
            [2],
            "then the next"
        );
    }

    fn released(t: Handle, attempt: u64) -> Input {
        Input::Released { task: t, attempt }
    }

    /// Livia 012: after a terminal the slot is still held (`live` in flight plus
    /// the held ones); releasing every held attempt brings `in_use` to `live`.
    fn settle(c: &mut Core, live: u32, now: i64) -> Vec<Effect> {
        assert!(c.releasing() > 0, "a terminal holds its slot");
        assert_eq!(c.in_use, live + c.releasing() as u32, "held until Released");
        let held: Vec<_> = c.releasing.iter().copied().collect();
        let mut fx = Vec::new();
        for (idx, generation, attempt) in held {
            fx.extend(step(c, released(Handle { idx, generation }, attempt), now));
        }
        assert_eq!((c.in_use, c.releasing()), (live, 0), "released");
        fx
    }

    /// Sibilla 008/010: an accepted terminal settles the verdict but the slot stays
    /// held until `Released`; a second or stray `Released` is a counted no-op.
    #[test]
    fn the_slot_is_held_until_released_exactly_once() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(diamond("d")), 1);
        step(&mut c, Input::SetBudget { slots: 1 }, 2);
        let r = dispatched(&step(&mut c, trig("d", 9), 10));
        let fx = step(&mut c, ok(r[0].1, 1, 0), 11);
        assert!(dispatched(&fx).is_empty(), "the slot is still held");
        assert_eq!(c.tables().task(r[0].1).unwrap().state, TaskState::DONE);
        assert_eq!((c.in_use, c.releasing()), (1, 1));
        let n1 = dispatched(&step(&mut c, released(r[0].1, 1), 12));
        assert_eq!(n1.iter().map(|x| x.0).collect::<Vec<_>>(), [1], "freed");
        assert_eq!((c.in_use, c.releasing()), (1, 0));
        // Again, and for an attempt that never held a slot: no-ops, counted.
        step(&mut c, released(r[0].1, 1), 13);
        step(&mut c, released(r[0].1, 7), 14);
        assert_eq!((c.in_use, c.stray_releases()), (1, 2));
    }

    /// Sibilla 016 / Livia 017 test 4: {terminal, Released} commute. Both orders,
    /// with duplicates, end in the same state; `in_use` is checked at each step.
    #[test]
    fn terminal_and_released_commute() {
        type Step = fn(Handle, u64) -> Input;
        let term: Step = |t, a| ok(t, a, 0);
        let rel: Step = released;
        let orders: [(&str, &[(Step, u32)]); 4] = [
            ("terminal first", &[(term, 1), (rel, 0)]),
            ("released first", &[(rel, 0), (term, 0)]),
            ("released twice first", &[(rel, 0), (rel, 0), (term, 0)]),
            ("both twice", &[(rel, 0), (term, 0), (term, 0), (rel, 0)]),
        ];
        let mut ends = Vec::new();
        for (name, steps) in orders {
            let mut c = Core::new(caps(8)).unwrap();
            step(&mut c, Input::Register(dag_n("one", 1)), 1);
            let d = dispatched(&step(&mut c, trig("one", 9), 10))[0];
            assert_eq!(c.in_use, 1);
            let mut verdict = None;
            for (i, (f, in_use)) in steps.iter().enumerate() {
                let mut fx = Vec::new();
                // A duplicate terminal after the run finished is StaleTask: fine.
                let res = c.handle(f(d.1, d.2), 11 + i as i64, &mut fx);
                assert!(
                    matches!(res, Ok(()) | Err(CoreError::StaleTask)),
                    "{name}: {res:?}"
                );
                verdict = verdict.or(finished(&fx).first().map(|x| x.1));
                assert_eq!(c.in_use, *in_use, "{name}: step {i}");
            }
            assert_eq!(verdict, Some(RunOutcome::Succeeded), "{name}");
            assert_eq!(
                (c.releasing(), c.released_early()),
                (0, 0),
                "{name}: no entry left"
            );
            ends.push((c.in_use, c.runs.len()));
        }
        assert!(
            ends.windows(2).all(|w| w[0] == w[1]),
            "same end state: {ends:?}"
        );
    }

    fn session_closed(t: Handle, attempt: u64) -> Input {
        Input::SessionClosed { task: t, attempt }
    }

    /// Slice-3 tests 1 and 2 (Sibilla 016): the process is gone before the
    /// terminal. Within the grace the terminal applies normally; with silence the
    /// attempt fails `EXITED_NO_REPORT` when the grace expires.
    #[test]
    fn released_early_waits_a_grace_for_the_terminal() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(dag_n("one", 1)), 1);
        let d = dispatched(&step(&mut c, trig("one", 9), 10))[0];
        step(&mut c, released(d.1, d.2), 11);
        assert_eq!((c.in_use, c.released_early()), (0, 1), "slot freed at once");
        let fx = step_all(&mut c, ok(d.1, d.2, 0), 11 + EXIT_GRACE_MS - 1);
        assert_eq!(finished(&fx), [([9; 16], RunOutcome::Succeeded)]);
        assert_eq!((c.in_use, c.released_early(), c.releasing()), (0, 0, 0));
        assert!(
            step(&mut c, Input::Tick, 11 + EXIT_GRACE_MS).is_empty(),
            "stale timer"
        );

        let d = dispatched(&step(&mut c, trig("one", 8), 2_000))[0];
        step(&mut c, released(d.1, d.2), 2_001);
        assert!(finished(&step_all(&mut c, Input::Tick, 2_000 + EXIT_GRACE_MS)).is_empty());
        let fx = step_all(&mut c, Input::Tick, 2_001 + EXIT_GRACE_MS);
        assert_eq!(finished(&fx), [([8; 16], RunOutcome::Failed)]);
        assert_eq!((c.in_use, c.released_early()), (0, 0), "entry removed");
    }

    /// Livia 017.1: once the session is closed, a gone process fails at once, in
    /// either order of {SessionClosed, Released}.
    #[test]
    fn a_closed_session_and_a_gone_process_fail_at_once() {
        for closed_first in [true, false] {
            let mut c = Core::new(caps(8)).unwrap();
            step(&mut c, Input::Register(dag_n("one", 1)), 1);
            let d = dispatched(&step(&mut c, trig("one", 9), 10))[0];
            let (a, b) = if closed_first {
                (session_closed(d.1, d.2), released(d.1, d.2))
            } else {
                (released(d.1, d.2), session_closed(d.1, d.2))
            };
            assert!(finished(&step_all(&mut c, a, 11)).is_empty());
            let fx = step_all(&mut c, b, 11);
            assert_eq!(
                finished(&fx),
                [([9; 16], RunOutcome::Failed)],
                "{closed_first}"
            );
            assert_eq!((c.in_use, c.released_early(), c.releasing()), (0, 0, 0));
        }
    }

    /// Livia 017.3 test 7: cancelling a run while an attempt waits out its grace
    /// concludes it Cancelled at once and clears the entry; the timer is a no-op.
    #[test]
    fn cancel_during_the_grace_concludes_at_once() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(dag_n("one", 1)), 1);
        let d = dispatched(&step(&mut c, trig("one", 9), 10))[0];
        step(&mut c, released(d.1, d.2), 11);
        let fx = step_all(&mut c, cancel(9), 12);
        assert_eq!(finished(&fx), [([9; 16], RunOutcome::Cancelled)]);
        assert!(cancels(&fx).is_empty(), "nothing left to signal");
        assert_eq!((c.in_use, c.released_early(), c.releasing()), (0, 0, 0));
        assert!(step_all(&mut c, Input::Tick, 11 + EXIT_GRACE_MS).is_empty());
    }

    /// Livia 025: close, then a reconnect, then the process exits before its
    /// Succeeded arrives: the new connection reopens the grace, so the verdict is
    /// Succeeded, no retry, slot freed once.
    #[test]
    fn a_reconnect_reopens_the_grace_after_a_close() {
        let mut c = retry_core(2, 0, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        step(&mut c, session_closed(d.1, d.2), 11);
        step(
            &mut c,
            Input::SessionOpened {
                task: d.1,
                attempt: d.2,
            },
            12,
        );
        let fx = step_all(&mut c, released(d.1, d.2), 13);
        assert!(
            finished(&fx).is_empty() && dispatched(&fx).is_empty(),
            "grace, not a verdict"
        );
        let fx = step_all(&mut c, ok(d.1, d.2, 0), 14);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Succeeded)]);
        assert!(dispatched(&fx).is_empty(), "no retry");
        assert_eq!((c.in_use, c.releasing(), c.released_early()), (0, 0, 0));
    }

    /// Livia 017.3 test 6: a terminal after the grace expired (the retry already
    /// dispatched on the same row) is StaleTask and changes nothing.
    #[test]
    fn a_terminal_after_the_grace_is_stale() {
        let mut c = retry_core(2, 0, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        step(&mut c, released(d.1, d.2), 11);
        let again = dispatched(&step_all(&mut c, Input::Tick, 11 + EXIT_GRACE_MS));
        assert_eq!(again.len(), 1, "retried");
        let mut fx = Vec::new();
        assert_eq!(
            c.handle(ok(d.1, d.2, 0), 2_000, &mut fx),
            Err(CoreError::StaleTask)
        );
        assert!(fx.is_empty());
        assert_eq!((c.in_use, c.releasing(), c.released_early()), (1, 0, 0));
    }

    /// Livia 012: `Released` after the run finished and its rows were freed frees
    /// the old slot only.
    #[test]
    fn a_release_after_the_run_finished_frees_only_its_slot() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(diamond("d")), 1);
        let r = dispatched(&step(&mut c, trig("d", 9), 10));
        let mut held = vec![(r[0].1, r[0].2)];
        let mut next = dispatched(&step(&mut c, ok(r[0].1, r[0].2, 0), 11));
        let mut now = 12;
        let mut last = Vec::new();
        while !next.is_empty() {
            let (_, t, a) = next.remove(0);
            held.push((t, a));
            let fx = step_all(&mut c, ok(t, a, 0), now);
            now += 1;
            last = finished(&fx);
            next.extend(dispatched(&fx));
        }
        assert_eq!(last, [([9; 16], RunOutcome::Succeeded)]);
        assert!(c.runs.is_empty(), "the run's rows are freed");
        assert_eq!(c.in_use as usize, held.len(), "every slot still held");
        // A new run reuses the rows before the old releases arrive.
        let r2 = dispatched(&step(&mut c, trig("d", 8), now));
        for (t, a) in held {
            step(&mut c, released(t, a), now);
        }
        assert_eq!(c.in_use, 1, "only the new run's root is in flight");
        assert_eq!(
            c.tables().task(r2[0].1).unwrap().state,
            TaskState::DISPATCHED
        );
    }

    #[test]
    fn stale_success_is_rejected_and_writes_nothing() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(diamond("d")), 1);
        let r = dispatched(&step(&mut c, trig("d", 9), 10));
        let t = r[0].1;
        let wrong = c.handle(ok(t, 2, 0), 11, &mut Vec::new());
        assert_eq!(wrong, Err(CoreError::StaleTask), "wrong attempt");
        step(&mut c, ok(t, 1, 0), 12);
        let before = region_minus_loop_line(&c);
        let mut fx = Vec::new();
        assert_eq!(c.handle(ok(t, 1, 0), 13, &mut fx), Ok(()), "re-acked");
        assert!(fx.is_empty());
        assert!(
            region_minus_loop_line(&c) == before,
            "duplicate success wrote"
        );
    }

    fn fail(t: Handle, attempt: u64) -> Input {
        Input::TaskFailed {
            task: t,
            attempt,
            error: error_code::FAILED,
        }
    }

    fn cancel(n: u8) -> Input {
        Input::Cancel { run_id: [n; 16] }
    }

    fn cancels(fx: &[Effect]) -> Vec<u16> {
        fx.iter()
            .filter_map(|e| match e {
                Effect::Cancel { node, .. } => Some(*node),
                _ => None,
            })
            .collect()
    }

    fn finished(fx: &[Effect]) -> Vec<([u8; 16], RunOutcome)> {
        fx.iter()
            .filter_map(|e| match e {
                Effect::RunFinished { run_id, outcome } => Some((*run_id, *outcome)),
                _ => None,
            })
            .collect()
    }

    /// A diamond run whose root succeeded: returns nodes 1 and 2 as dispatched.
    fn diamond_middle(c: &mut Core) -> Vec<(u16, Handle, u64)> {
        step(c, Input::Register(diamond("d")), 1);
        let root = dispatched(&step(c, trig("d", 9), 10))[0];
        let mid = dispatched(&step(c, ok(root.1, root.2, 0), 11));
        assert_eq!(mid.iter().map(|m| m.0).collect::<Vec<_>>(), [1, 2]);
        mid
    }

    #[test]
    fn fail_fast_waits_for_the_long_sibling() {
        let mut c = Core::new(caps(8)).unwrap();
        let mid = diamond_middle(&mut c);
        let fx = step(&mut c, fail(mid[0].1, mid[0].2), 12);
        assert_eq!(cancels(&fx), [2], "the sibling is told to stop");
        assert!(finished(&fx).is_empty(), "not drained yet");
        let sink = c.tables().task_handle(c.runs[&[9; 16]], 3).unwrap();
        assert_eq!(c.tables().task(sink).unwrap().state, TaskState::SKIPPED);
        settle(&mut c, 1, 12); // the sibling still holds its slot
        // The sibling's success arrives late: it counts as cancelled.
        let fx = step(&mut c, ok(mid[1].1, mid[1].2, 0), 13);
        assert_eq!(finished(&fx), [([9; 16], RunOutcome::Failed)]);
        settle(&mut c, 0, 13);
        assert!(
            c.output([9; 16], 2).is_none(),
            "outputs dropped with the run"
        );
    }

    #[test]
    fn exited_no_report_fails_like_a_failure() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(dag("a")), 1);
        let t = dispatched(&step(&mut c, trig("a", 1), 10))[0];
        let fx = step(
            &mut c,
            Input::TaskFailed {
                task: t.1,
                attempt: t.2,
                error: error_code::EXITED_NO_REPORT,
            },
            11,
        );
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Failed)]);
    }

    #[test]
    fn cancel_mid_diamond_drains_then_finishes_cancelled() {
        let mut c = Core::new(caps(8)).unwrap();
        let mid = diamond_middle(&mut c);
        let fx = step(&mut c, cancel(9), 12);
        assert_eq!(cancels(&fx), [1, 2]);
        assert!(finished(&fx).is_empty());
        // A failure while Cancelling is debris: the outcome stays Cancelled.
        let fx = step(&mut c, fail(mid[0].1, mid[0].2), 13);
        assert!(cancels(&fx).is_empty(), "no second walk");
        assert!(finished(&fx).is_empty());
        let fx = step(&mut c, ok(mid[1].1, mid[1].2, 0), 14);
        assert_eq!(finished(&fx), [([9; 16], RunOutcome::Cancelled)]);
        settle(&mut c, 0, 15);
    }

    /// Sibilla's rule (026): first cause wins, and a second stop writes nothing.
    #[test]
    fn cancel_after_fail_fast_changes_nothing() {
        let mut c = Core::new(caps(8)).unwrap();
        let mid = diamond_middle(&mut c);
        step(&mut c, fail(mid[0].1, mid[0].2), 12);
        let before = region_minus_loop_line(&c);
        let mut fx = Vec::new();
        assert_eq!(c.handle(cancel(9), 13, &mut fx), Ok(()));
        assert!(fx.is_empty(), "no double Cancel");
        assert!(region_minus_loop_line(&c) == before, "second stop wrote");
        // A duplicate of the failure is re-acked and writes nothing too.
        assert_eq!(c.handle(fail(mid[0].1, mid[0].2), 14, &mut fx), Ok(()));
        assert!(fx.is_empty());
        assert!(region_minus_loop_line(&c) == before, "duplicate wrote");
        let fx = step(&mut c, ok(mid[1].1, mid[1].2, 0), 15);
        assert_eq!(finished(&fx), [([9; 16], RunOutcome::Failed)]);
    }

    #[test]
    fn cancel_unknown_or_finished_run_writes_nothing() {
        let mut c = core_with(limits("a", 1, 1, Overlap::QUEUE));
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        done(&mut c, r1, 11);
        for id in [1, 7] {
            let before = region_minus_loop_line(&c);
            let mut fx = Vec::new();
            assert_eq!(
                c.handle(cancel(id), 12, &mut fx),
                Err(CoreError::UnknownRun)
            );
            assert!(fx.is_empty());
            assert!(region_minus_loop_line(&c) == before);
        }
    }

    /// Livia 025.1: a queued run leaves the FIFO (head, middle or tail), holds no slot,
    /// and gets no Cancel effect.
    #[test]
    fn cancel_queued_runs_unlinks_them() {
        let mut c = core_with(limits("a", 1, 4, Overlap::QUEUE));
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        for n in 2..=5 {
            step(&mut c, trig("a", n), 10 + i64::from(n));
        }
        for (n, now) in [(3, 20), (2, 21), (5, 22)] {
            let fx = step(&mut c, cancel(n), now);
            assert_eq!(
                fx,
                [Effect::RunFinished {
                    run_id: [n; 16],
                    outcome: RunOutcome::Cancelled,
                }]
            );
        }
        let p = c.by_name["a"];
        let pipe = *c.tables().pipe(p).unwrap();
        assert_eq!(
            (pipe.active, pipe.queued),
            (1, 1),
            "only run 4 still queued"
        );
        assert_eq!(started(&done(&mut c, r1, 30)), [[4; 16]]);
        let r4 = c.runs[&[4; 16]];
        assert!(started(&done(&mut c, r4, 31)).is_empty(), "queue is empty");
        let pipe = *c.tables().pipe(p).unwrap();
        assert_eq!((pipe.q_head, pipe.q_tail), (NONE_U32, NONE_U32));
        // The FIFO still works after the unlinks.
        step(&mut c, trig("a", 6), 32);
        assert!(matches!(
            step(&mut c, trig("a", 7), 33)[..],
            [Effect::RunQueued { .. }]
        ));
    }

    /// Livia 025.4: the last in-flight terminal of a stopped run frees its rows and must
    /// wake other pipelines' queues, like a normal finish.
    #[test]
    fn drained_cancel_wakes_other_pipelines() {
        let mut c = one_row_core();
        step(&mut c, Input::Register(dag("a")), 1);
        step(&mut c, Input::Register(dag("b")), 2);
        let t = dispatched(&step(&mut c, trig("b", 1), 10))[0];
        step(&mut c, trig("a", 2), 11);
        assert_eq!(cancels(&step(&mut c, cancel(1), 12)), [0]);
        let fx = step(&mut c, fail(t.1, t.2), 13);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Cancelled)]);
        assert_eq!(started(&fx), [[2; 16]]);
    }

    /// Tiny xorshift so the interleaving test needs no new dependency.
    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: usize) -> usize {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 % n as u64) as usize
        }
    }

    /// Feeds a random interleaving of trigger / success / fail / cancel / duplicate,
    /// then drains every in-flight task. Returns the end state's region bytes.
    fn random_interleaving(seed: u64) -> Vec<u8> {
        let mut rng = Rng(seed);
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(diamond("d")), 1);
        step(&mut c, limits("d", 2, 2, Overlap::QUEUE), 2);
        step(&mut c, Input::SetBudget { slots: 3 }, 3);
        let mut flying: Vec<(Handle, u64)> = Vec::new();
        let mut sent: Vec<Input> = Vec::new();
        // Livia 012: terminals accepted but not yet Released, and ones Released.
        let mut held: Vec<(Handle, u64)> = Vec::new();
        let mut freed: Vec<(Handle, u64)> = Vec::new();
        let mut strays = 0u64;
        let mut next_id = 1u8;
        let mut now = 10;
        let feed = |c: &mut Core, i: Input, flying: &mut Vec<(Handle, u64)>, now: i64| {
            let mut fx = Vec::new();
            let res = c.handle(i, now, &mut fx);
            assert!(
                matches!(
                    res,
                    Ok(())
                        | Err(CoreError::UnknownRun
                            | CoreError::Overlap(_)
                            | CoreError::TaskCapacity
                            | CoreError::RunCapacity)
                ),
                "seed {seed}: {res:?}"
            );
            flying.extend(dispatched(&fx).iter().map(|d| (d.1, d.2)));
        };
        for _ in 0..60 {
            now += 1;
            match rng.below(7) {
                0 => {
                    feed(&mut c, trig("d", next_id), &mut flying, now);
                    next_id += 1;
                }
                1 | 2 if !flying.is_empty() => {
                    let (t, a) = flying.swap_remove(rng.below(flying.len()));
                    let i = if rng.below(3) == 0 {
                        fail(t, a)
                    } else {
                        ok(t, a, 0)
                    };
                    sent.push(i.clone());
                    feed(&mut c, i, &mut flying, now);
                    held.push((t, a));
                }
                // Released, delayed by any number of steps.
                5 if !held.is_empty() => {
                    let (t, a) = held.swap_remove(rng.below(held.len()));
                    feed(&mut c, released(t, a), &mut flying, now);
                    freed.push((t, a));
                }
                // A duplicate or stray Released: counted, no effects.
                6 => {
                    let i = match freed.get(rng.below(freed.len() + 1)) {
                        Some(&(t, a)) => released(t, a),
                        None => released(
                            Handle {
                                idx: 0,
                                generation: 0,
                            },
                            999,
                        ),
                    };
                    let mut fx = Vec::new();
                    c.handle(i, now, &mut fx).unwrap();
                    assert!(
                        dispatched(&fx).is_empty(),
                        "seed {seed}: a stray dispatched"
                    );
                    strays += 1;
                    assert_eq!(c.stray_releases(), strays, "seed {seed}");
                }
                3 if next_id > 1 => {
                    let id = 1 + rng.below(usize::from(next_id - 1)) as u8;
                    feed(&mut c, cancel(id), &mut flying, now);
                }
                4 if !sent.is_empty() => {
                    let i = sent[rng.below(sent.len())].clone();
                    let mut fx = Vec::new();
                    let res = c.handle(i, now, &mut fx);
                    assert!(matches!(res, Ok(()) | Err(CoreError::StaleTask)));
                    assert!(fx.is_empty(), "seed {seed}: a duplicate had effects");
                }
                _ => {}
            }
            assert_eq!(c.releasing(), held.len(), "seed {seed}");
            assert_eq!(
                c.in_use as usize,
                flying.len() + held.len(),
                "seed {seed}: in_use == in flight + held"
            );
            assert!(c.in_use <= 3, "seed {seed}: over budget");
        }
        while !flying.is_empty() || !held.is_empty() {
            now += 1;
            if let Some((t, a)) = flying.pop() {
                feed(&mut c, ok(t, a, 0), &mut flying, now);
                held.push((t, a));
            } else if let Some((t, a)) = held.pop() {
                feed(&mut c, released(t, a), &mut flying, now);
            }
        }
        assert_eq!(c.in_use, 0, "seed {seed}: leaked dispatch slots");
        assert!(c.runs.is_empty(), "seed {seed}: a run never finished");
        c.tables().region_bytes().to_vec()
    }

    /// Livia 025.5: after any interleaving the budget is whole and every run finished;
    /// the same seed gives the same bytes (determinism for the failure paths).
    #[test]
    fn random_interleavings_leak_nothing() {
        for seed in 1..=200u64 {
            let a = random_interleaving(seed * 0x9E37_79B9);
            assert!(a == random_interleaving(seed * 0x9E37_79B9), "seed {seed}");
        }
    }

    /// A one-node DAG "r" with the given retry policy and timeout (seconds).
    fn retry_dag(max_attempts: u32, delay_secs: u64, timeout: Option<u64>) -> Arc<DagDef> {
        let mut d = (*dag_n("r", 1)).clone();
        d.nodes[0].retry.max_attempts = max_attempts;
        d.nodes[0].retry.delay_secs = delay_secs;
        d.nodes[0].timeout_secs = timeout;
        d.version_hash = d.compute_version_hash();
        Arc::new(d)
    }

    fn retry_core(max_attempts: u32, delay_secs: u64, timeout: Option<u64>) -> Core {
        let mut c = Core::new(caps(8)).unwrap();
        step(
            &mut c,
            Input::Register(retry_dag(max_attempts, delay_secs, timeout)),
            1,
        );
        c
    }

    fn timed_out(fx: &[Effect]) -> Vec<u64> {
        fx.iter()
            .filter_map(|e| match e {
                Effect::Cancel {
                    attempt,
                    reason: CancelReason::TimedOut,
                    ..
                } => Some(*attempt),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn retry_waits_its_delay_then_dispatches_a_new_attempt() {
        let mut c = retry_core(2, 5, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        let fx = step(&mut c, fail(d.1, d.2), 11);
        assert!(fx.is_empty(), "no finish, no dispatch: {fx:?}");
        settle(&mut c, 0, 11); // the failed attempt's slot comes back on Released
        assert_eq!(c.tables().task(d.1).unwrap().state, TaskState::RETRY_WAIT);
        assert!(step(&mut c, Input::Tick, 5010).is_empty(), "not yet");
        let again = dispatched(&step(&mut c, Input::Tick, 5011));
        assert_eq!(again.len(), 1);
        assert!(again[0].2 > d.2, "a new attempt");
        let fx = step(&mut c, ok(d.1, again[0].2, 0), 5012);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Succeeded)]);
    }

    #[test]
    fn retries_run_out_then_fail_fast() {
        let mut c = retry_core(2, 0, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        let again = dispatched(&step(&mut c, fail(d.1, d.2), 11));
        assert_eq!(again.len(), 1, "no delay: dispatched in the same tick");
        let fx = step(&mut c, fail(d.1, again[0].2), 12);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Failed)]);
        settle(&mut c, 0, 13); // both attempts held one slot each
    }

    /// Livia 037: Cancel{TimedOut} is only a request. The attempt keeps its slot, and
    /// no retry starts until it reports, so a hung task never gets a live twin.
    #[test]
    fn deadline_keeps_the_slot_until_the_attempt_reports() {
        let mut c = retry_core(2, 0, Some(1));
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        assert!(step(&mut c, Input::Tick, 1009).is_empty());
        let fx = step(&mut c, Input::Tick, 1010);
        assert_eq!(timed_out(&fx), [d.2]);
        assert!(
            dispatched(&fx).is_empty(),
            "no twin while the old one may run"
        );
        assert_eq!(c.in_use, 1);
        assert_eq!(c.tables().task(d.1).unwrap().state, TaskState::TIMING_OUT);
        // The late report (even a success) counts as timed out, then the retry starts.
        let again = dispatched(&step(&mut c, ok(d.1, d.2, 0), 1500));
        assert_eq!(again.len(), 1);
        // Retry (Livia 012): attempt 1 still holds its slot while attempt 2 runs
        // on the same row; each is freed by its own Released.
        settle(&mut c, 1, 1500);
        // Sibilla 025: the old attempt's Released never touches the new attempt.
        let row = *c.tables().task(d.1).unwrap();
        assert_eq!(
            (row.state, row.attempt),
            (TaskState::DISPATCHED, again[0].2)
        );
        assert_eq!(
            c.released_early(),
            0,
            "the new attempt's grace state untouched"
        );
        assert_eq!(c.tables().task(d.1).unwrap().error, error_code::TIMED_OUT);
        assert!(
            c.output([1; 16], 0).is_none(),
            "the late output is not kept"
        );
        // The second attempt times out too and reports a failure: no attempts left.
        assert_eq!(timed_out(&step(&mut c, Input::Tick, 2500)), [again[0].2]);
        let fx = step(&mut c, fail(d.1, again[0].2), 2501);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Failed)]);
        settle(&mut c, 0, 2501);
    }

    #[test]
    fn cancel_drains_a_timing_out_task_without_a_second_cancel() {
        let mut c = retry_core(2, 0, Some(1));
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        step(&mut c, Input::Tick, 1010);
        let fx = step(&mut c, cancel(1), 1011);
        assert!(cancels(&fx).is_empty(), "it was already asked to stop");
        let fx = step(&mut c, fail(d.1, d.2), 1012);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Cancelled)]);
        settle(&mut c, 0, 1013);
    }

    #[test]
    fn zero_timeout_still_times_out() {
        let mut c = retry_core(1, 0, Some(0));
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        assert_eq!(
            c.tables().task(d.1).unwrap().deadline_ms,
            11,
            "armed 1 ms out, never 0 (which means none)"
        );
        assert_eq!(timed_out(&step(&mut c, Input::Tick, 11)), [d.2]);
    }

    /// Livia 034: a Deadline entry must not fire during RetryWait, even when its
    /// `due_ms` and attempt match the row (the retry is due the same millisecond).
    #[test]
    fn stale_deadline_is_ignored_during_retry_wait() {
        let mut c = retry_core(3, 1, Some(1));
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        step(&mut c, fail(d.1, d.2), 10); // retry due 1010 == the old deadline
        let fx = step(&mut c, Input::Tick, 1010);
        assert!(timed_out(&fx).is_empty(), "the Deadline was stale: {fx:?}");
        assert_eq!(dispatched(&fx).len(), 1, "the Retry fired exactly once");
        let t = c.tables().task(d.1).unwrap();
        assert_eq!((t.retries_used, t.error), (1, error_code::FAILED));
    }

    /// Livia 034, the reverse: a Retry entry must not fire while Dispatched.
    #[test]
    fn stale_retry_is_ignored_while_dispatched() {
        let mut c = retry_core(2, 0, Some(1));
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        // A Retry hint that matches the row in everything but state.
        c.arm(TimerKind::Retry, d.1, d.2, 1010);
        let fx = step(&mut c, Input::Tick, 1010);
        assert_eq!(timed_out(&fx), [d.2], "only the Deadline counts");
        assert!(
            dispatched(&fx).is_empty(),
            "the Retry hint did not make it Ready"
        );
        assert_eq!(dispatched(&step(&mut c, fail(d.1, d.2), 1011)).len(), 1);
    }

    #[test]
    fn cancel_skips_a_task_waiting_to_retry() {
        let mut c = retry_core(2, 60, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        step(&mut c, fail(d.1, d.2), 11);
        let fx = step(&mut c, cancel(1), 12);
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Cancelled)]);
        assert!(
            step(&mut c, Input::Tick, 60_011).is_empty(),
            "retry is stale"
        );
    }

    /// Livia 028 nit: a failure while Cancelling keeps its error code.
    #[test]
    fn failure_while_cancelling_keeps_its_error() {
        let mut c = Core::new(caps(8)).unwrap();
        let mid = diamond_middle(&mut c);
        step(&mut c, cancel(9), 12);
        let fx = step(
            &mut c,
            Input::TaskFailed {
                task: mid[0].1,
                attempt: mid[0].2,
                error: error_code::EXITED_NO_REPORT,
            },
            13,
        );
        assert!(finished(&fx).is_empty(), "the sibling is still in flight");
        let t = *c.tables().task(mid[0].1).unwrap();
        assert_eq!(
            (t.state, t.error),
            (TaskState::CANCELLED, error_code::EXITED_NO_REPORT)
        );
    }

    fn succeed_with(t: Handle, attempt: u64, outputs: serde_json::Value) -> Input {
        Input::TaskSucceeded {
            task: t,
            attempt,
            outputs,
        }
    }

    /// A diamond where n1 declares input "x" and n3 declares input "y".
    fn wired_diamond() -> Arc<DagDef> {
        let mut d = (*diamond("w")).clone();
        d.nodes[1].inputs = vec!["x".into()];
        d.nodes[3].inputs = vec!["y".into()];
        d.version_hash = d.compute_version_hash();
        Arc::new(d)
    }

    #[test]
    fn payload_forwards_only_declared_inputs() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(wired_diamond()), 1);
        let root = dispatched(&step(&mut c, trig("w", 7), 10))[0];
        let p = c.payload(root.1).unwrap();
        assert_eq!(p.node_id, "n0");
        let pending = c.tables().task_handle(c.runs[&[7; 16]], 3).unwrap();
        assert_eq!(
            c.payload(pending).unwrap_err(),
            CoreError::StaleTask,
            "not dispatched"
        );
        assert!(p.inputs.is_empty());
        assert_eq!(p.ctx.run_id, "07".repeat(16));
        assert_eq!(p.ctx.dag_id, "w");
        let mid = dispatched(&step(
            &mut c,
            succeed_with(root.1, root.2, serde_json::json!({ "x": 1, "z": 2 })),
            11,
        ));
        let p1 = c.payload(mid[0].1).unwrap();
        assert_eq!(p1.inputs.len(), 1, "z is not declared");
        assert_eq!(p1.inputs["x"], serde_json::json!(1));
        assert!(
            c.payload(mid[1].1).unwrap().inputs.is_empty(),
            "n2 declares none"
        );
    }

    #[test]
    fn payload_rejects_a_declared_input_produced_twice() {
        let mut c = Core::new(caps(8)).unwrap();
        step(&mut c, Input::Register(wired_diamond()), 1);
        let root = dispatched(&step(&mut c, trig("w", 7), 10))[0];
        let mid = dispatched(&step(&mut c, ok(root.1, root.2, 0), 11));
        step(
            &mut c,
            succeed_with(mid[0].1, mid[0].2, serde_json::json!({ "y": 1 })),
            12,
        );
        let sink = dispatched(&step(
            &mut c,
            succeed_with(mid[1].1, mid[1].2, serde_json::json!({ "y": 2 })),
            13,
        ))[0];
        assert_eq!(
            c.payload(sink.1).unwrap_err(),
            CoreError::DuplicateOutput {
                node_id: "n3".into(),
                output_name: "y".into(),
            }
        );
        settle(&mut c, 1, 10_000);
        assert_eq!(c.next_due(), None);
    }

    /// Livia 058: a duplicate-output failure skips the remaining attempts.
    #[test]
    fn duplicate_output_is_not_retried() {
        let mut c = retry_core(3, 0, None);
        let d = dispatched(&step(&mut c, trig("r", 1), 10))[0];
        let fx = step(
            &mut c,
            Input::TaskFailed {
                task: d.1,
                attempt: d.2,
                error: error_code::DUPLICATE_OUTPUT,
            },
            11,
        );
        assert!(dispatched(&fx).is_empty(), "no retry");
        assert_eq!(finished(&fx), [([1; 16], RunOutcome::Failed)]);
    }

    fn one_row_core() -> Core {
        Core::new(Caps {
            pipe: 2,
            dag: 2,
            run: 4,
            task: 1,
        })
        .unwrap()
    }

    #[test]
    fn no_task_room_keeps_runs_queued() {
        let mut c = one_row_core();
        step(&mut c, Input::Register(dag("a")), 1);
        step(&mut c, limits("a", 2, 2, Overlap::QUEUE), 2);
        let r1 = run_of(&step(&mut c, trig("a", 1), 10));
        let fx = step(&mut c, trig("a", 2), 11);
        assert!(
            matches!(fx[..], [Effect::RunQueued { .. }]),
            "room, but no task rows"
        );
        assert_eq!(
            started(&done(&mut c, r1, 12)),
            [[2; 16]],
            "admitted once rows free"
        );
    }

    /// Livia's repro: rows freed by pipeline B must wake pipeline A's queue, even though
    /// A has nothing active that would ever finish.
    #[test]
    fn freed_rows_wake_other_pipelines() {
        let mut c = one_row_core();
        step(&mut c, Input::Register(dag("a")), 1);
        step(&mut c, Input::Register(dag("b")), 2);
        let b1 = run_of(&step(&mut c, trig("b", 1), 10));
        let fx = step(&mut c, trig("a", 2), 11);
        assert!(
            matches!(fx[..], [Effect::RunQueued { .. }]),
            "A waits for rows"
        );
        let fx = done(&mut c, b1, 12);
        assert_eq!(
            fx[0],
            Effect::RunFinished {
                run_id: [1; 16],
                outcome: RunOutcome::Succeeded
            }
        );
        assert_eq!(started(&fx), [[2; 16]], "B's rows start A's queued run");
    }

    /// The pump runs on error paths too; with a full budget and a non-empty ring, an
    /// error still writes nothing and leaves the ring as it was.
    #[test]
    fn error_with_full_budget_and_ring_writes_nothing() {
        let mut c = core_with(limits("a", 2, 0, Overlap::QUEUE));
        step(&mut c, Input::SetBudget { slots: 1 }, 3);
        step(&mut c, trig("a", 1), 10); // dispatched: budget full
        step(&mut c, trig("a", 2), 11); // Ready, waiting in the ring
        assert_eq!(c.ring.len(), 1);
        let before = region_minus_loop_line(&c);
        let mut fx = Vec::new();
        let r = c.handle(trig("zz", 3), 12, &mut fx);
        assert_eq!(r, Err(CoreError::UnknownDag("zz".into())));
        assert!(fx.is_empty());
        assert_eq!(c.ring.len(), 1);
        assert!(region_minus_loop_line(&c) == before);
    }

    #[test]
    fn hex32_parses_only_64_hex_digits() {
        assert_eq!(hex32(&"ab".repeat(32)), Some([0xab; 32]));
        assert_eq!(hex32("ab"), None);
        assert_eq!(hex32(&"zz".repeat(32)), None);
    }
}
