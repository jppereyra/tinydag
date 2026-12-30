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
    Lifecycle, NONE_U32, Overlap, RunState, TaskState, Trigger as RowTrigger, task_flags,
};
use super::tables::{Caps, Handle, Table, Tables};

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
}

/// The scheduler's state. Everything mutable is in the region (`tables`), except this
/// **cold state**, which Phase 7 must persist or rebuild on its own:
/// - `plans`: the compiled `Plan` of each live DAG slot, by slot index (rebuilt from the
///   stored DAG definitions);
/// - `by_name`: `dag_id` → pipeline handle (rebuilt);
/// - `runs`: `run_id` → handle of each live run (rebuilt from `RunRow.run_id`);
/// - `ring`: the ready ring of tasks to dispatch (loop memory, rebuilt from Ready rows;
///   `task_flags::IN_RING` in the row keeps it free of duplicates);
/// - `outputs`: task outputs (Phase 7 writes them to disk);
/// - `budget` / `in_use`: dispatch slots (in_use rebuilt from Dispatched rows);
/// - `last_now` / `clock_steps_back`: clock bookkeeping (not persisted).
///
/// Anything not listed here must live in the region.
pub struct Core {
    tables: Tables,
    plans: Vec<Option<Arc<Plan>>>,
    by_name: BTreeMap<String, Handle>,
    runs: BTreeMap<[u8; 16], Handle>,
    ring: VecDeque<Handle>,
    outputs: Outputs,
    budget: u32,
    in_use: u32,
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
            outputs: Outputs::default(),
            budget: u32::MAX,
            in_use: 0,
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
        let result = match input {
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
            let run_id = self.tables.run(run).expect("live").run_id;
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
        let row = *self.tables.task(t).ok_or(CoreError::StaleTask)?;
        if row.attempt != attempt
            || !matches!(row.state, TaskState::DISPATCHED | TaskState::RUNNING)
        {
            return Err(CoreError::StaleTask); // duplicates and superseded: slice 4
        }
        let run = self
            .tables
            .handle_at(Table::Run, row.run)
            .expect("task's run is live");
        let r = *self.tables.run(run).expect("live");
        self.tables.task_mut(t).expect("live").state = TaskState::DONE;
        self.in_use -= 1;
        self.outputs.put(r.run_id, row.node, outputs);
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
        if r.state != RunState::RUNNING {
            return Err(CoreError::StaleRun); // only running runs finish
        }
        let p = self
            .tables
            .handle_at(Table::Pipe, r.pipeline)
            .expect("a run's pipeline is live");
        let d = self.tables.handle_at(Table::Dag, r.dag).expect("live");
        self.tables.dag_mut(d).expect("live").refs -= 1;
        self.tables.free(Table::Run, run).expect("current");
        self.runs.remove(&r.run_id);
        self.outputs.remove_run(r.run_id);
        effects.push(Effect::RunFinished { run_id: r.run_id });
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
    fn step(c: &mut Core, i: Input, now: i64) -> Vec<Effect> {
        let mut fx = Vec::new();
        c.handle(i, now, &mut fx).unwrap();
        fx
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
            Effect::RunFinished { run_id: [1; 16] },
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
        assert_eq!(fx[0], Effect::RunFinished { run_id: [1; 16] });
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
        assert_eq!(fx, [Effect::RunFinished { run_id: [9; 16] }]);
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
        let n1 = dispatched(&step(&mut c, ok(r[0].1, 1, 0), 11));
        assert_eq!(n1.iter().map(|x| x.0).collect::<Vec<_>>(), [1], "one slot");
        let n2 = dispatched(&step(&mut c, ok(n1[0].1, 1, 1), 12));
        assert_eq!(
            n2.iter().map(|x| x.0).collect::<Vec<_>>(),
            [2],
            "then the next"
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
        assert_eq!(
            c.handle(ok(t, 1, 0), 13, &mut fx),
            Err(CoreError::StaleTask)
        );
        assert!(fx.is_empty());
        assert!(
            region_minus_loop_line(&c) == before,
            "duplicate success wrote"
        );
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
        assert_eq!(fx[0], Effect::RunFinished { run_id: [1; 16] });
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
