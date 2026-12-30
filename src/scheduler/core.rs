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

use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use crate::dag::DagDef;
use crate::plan::Plan;

use super::blocks::{BlockError, class_of};
use super::region::{Lifecycle, NONE_U32, Overlap, Trigger as RowTrigger};
use super::tables::{Caps, Handle, Table, Tables};

/// One thing that happened to the scheduler.
#[derive(Debug, Clone)]
pub enum Input {
    Register(Arc<DagDef>),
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
}

/// The scheduler's state. Everything mutable is in the region (`tables`), except this
/// **cold state**, which Phase 7 must persist or rebuild on its own:
/// - `plans`: the compiled `Plan` of each live DAG slot, by slot index (rebuilt from the
///   stored DAG definitions);
/// - `by_name`: `dag_id` → pipeline handle (rebuilt);
/// - `last_now` / `clock_steps_back`: clock bookkeeping (not persisted).
///
/// Anything not listed here must live in the region.
pub struct Core {
    tables: Tables,
    plans: Vec<Option<Arc<Plan>>>,
    by_name: BTreeMap<String, Handle>,
    last_now: i64,
    clock_steps_back: u64,
}

impl Core {
    pub fn new(caps: Caps) -> io::Result<Self> {
        Ok(Self {
            tables: Tables::new(caps)?,
            plans: Vec::new(),
            by_name: BTreeMap::new(),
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
        self.tables.tick_begin(now as u64);
        let result = match input {
            Input::Register(dag) => self.register(dag, effects),
        };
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
        pipe.max_active = 1;
        pipe.max_queued = 1;
        pipe.overlap = Overlap::QUEUE;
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
    }

    #[test]
    fn hex32_parses_only_64_hex_digits() {
        assert_eq!(hex32(&"ab".repeat(32)), Some([0xab; 32]));
        assert_eq!(hex32("ab"), None);
        assert_eq!(hex32(&"zz".repeat(32)), None);
    }
}
