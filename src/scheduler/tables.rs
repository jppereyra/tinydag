//! Region tables (design/09 §Hot region, Phase 1 slice 2).
//!
//! One anonymous mapping holds every table at a fixed 64 KiB-aligned offset, so growth
//! never reallocates or remaps. Rows are only reached through `Tables::{pipe,dag,run,ctx,task}`
//! and their `_mut` twins. A `Handle` is `(idx, generation)`; it resolves only while that
//! slot is live and still has the same generation, which is bumped on every free.
//! A freed row is zeroed (its ctx row too, for runs), so a new tenant never sees old data.
//! Generations never wrap: a slot freed at generation `u32::MAX` is retired for good,
//! so a stale handle can never match again (no ABA).
//! `RunCtxRow` is parallel to `RunRow`: same index, no allocator of its own, and the
//! run's handle reaches it.
//!
//! Task rows come only in blocks, one per run (`blocks.rs` size classes). A run takes its
//! block with `start_tasks` and gives it back with `free_tasks` (or when the run is freed),
//! always through the run's handle. Freeing a block zeroes every row and bumps each row's
//! generation; if any row is at `u32::MAX` the whole block is retired instead. A task
//! handle is current only while its row sits inside its run's live block.
//! Blocks round up to a power of two; the extra padding rows get `node = NONE_U16`
//! (not a task), never hand out handles, and must be skipped by block walks.
#![forbid(unsafe_code)]

use std::io;

use memmap2::MmapMut;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

use super::alloc::{AllocError, SlotAlloc};
use super::blocks::{BlockAlloc, BlockError};
use super::region::{
    Chunk0, DagSlot, EPOCHS_OFFSET, NONE_U16, NONE_U32, PipelineRow, ROW_SIZE, RunCtxRow, RunRow,
    StaticHeader, TableDesc, TaskRow, chunk0_len,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TaskError {
    #[error("run handle is stale")]
    StaleRun,
    #[error("run already has a task block")]
    AlreadyStarted,
    #[error("run has no task block")]
    NoBlock,
    #[error(transparent)]
    Block(#[from] BlockError),
}

/// Each table starts on a 64 KiB boundary inside the mapping.
pub const TABLE_ALIGN: usize = 64 * 1024;

/// Unit of change tracking (`epoch[c]` covers bytes `[c * CHUNK_SIZE, (c + 1) * CHUNK_SIZE)`).
pub const CHUNK_SIZE: usize = TABLE_ALIGN;

// Tables end on `TABLE_ALIGN` boundaries; this makes the region a whole number of
// chunks, so no tail chunk is ever left without an epoch.
const _: () = assert!(TABLE_ALIGN.is_multiple_of(CHUNK_SIZE));

/// Bytes reserved for chunk 0 in front of tables that take `tables_len` bytes: the
/// smallest multiple of `TABLE_ALIGN` that holds `chunk0_len` for the whole region,
/// itself included. One 64 KiB span is enough up to about 4,000 chunks (256 MiB).
fn chunk0_span(tables_len: usize) -> usize {
    let mut span = TABLE_ALIGN;
    loop {
        let n_chunks = (span + tables_len).div_ceil(CHUNK_SIZE);
        let need = round_up(chunk0_len(n_chunks), TABLE_ALIGN);
        if need <= span {
            return span;
        }
        span = need;
    }
}

/// Any 64-byte row type.
pub trait Bytes: FromBytes + IntoBytes + KnownLayout + Immutable {}
impl<T: FromBytes + IntoBytes + KnownLayout + Immutable> Bytes for T {}

/// Reference to a live row. Never leaves the process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Handle {
    pub idx: u32,
    pub generation: u32,
}

/// Maximum rows per table.
#[derive(Debug, Clone, Copy)]
pub struct Caps {
    pub pipe: u32,
    pub dag: u32,
    /// Also sizes the parallel ctx table.
    pub run: u32,
    pub task: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Table {
    Pipe,
    Dag,
    Run,
    Ctx,
    Task,
}
const TABLES: [Table; 5] = [Table::Pipe, Table::Dag, Table::Run, Table::Ctx, Table::Task];

impl Caps {
    fn get(&self, t: Table) -> u32 {
        match t {
            Table::Pipe => self.pipe,
            Table::Dag => self.dag,
            Table::Run => self.run,
            Table::Ctx => self.run,
            Table::Task => self.task,
        }
    }
}

fn round_up(n: usize, a: usize) -> usize {
    n.div_ceil(a) * a
}

pub struct Tables {
    map: MmapMut,
    offsets: [usize; 5],
    /// The `Ctx` entry has cap 0 and is never used.
    allocs: [SlotAlloc; 5],
    /// Task rows; the `Task` entry in `allocs` has cap 0 and is never used.
    blocks: BlockAlloc,
}

impl Tables {
    pub fn new(caps: Caps) -> io::Result<Self> {
        let mut offsets = [0usize; 5];
        let mut end = 0usize;
        for (i, t) in TABLES.iter().enumerate() {
            offsets[i] = end;
            end = round_up(end + caps.get(*t) as usize * ROW_SIZE, TABLE_ALIGN);
        }
        // Chunk 0 goes first; every table moves up behind it.
        let span = chunk0_span(end);
        for o in &mut offsets {
            *o += span;
        }
        let total = span + end;
        debug_assert!(
            total.is_multiple_of(CHUNK_SIZE),
            "region must be whole chunks"
        );
        let n_chunks = total / CHUNK_SIZE;
        let map = MmapMut::map_anon(total)?;
        let allocs = TABLES.map(|t| {
            SlotAlloc::new(match t {
                Table::Ctx | Table::Task => 0,
                _ => caps.get(t),
            })
        });
        let mut t = Self {
            map,
            offsets,
            allocs,
            blocks: BlockAlloc::new(caps.task),
        };
        let hdr = t.hdr_mut();
        // `boot` is filled in by the loop once it has a boot id; 0 means "never booted",
        // so a restore check must not treat it as a real id.
        hdr.header = StaticHeader::new(0, total as u64, CHUNK_SIZE as u32, n_chunks as u32);
        for (i, tab) in TABLES.iter().enumerate() {
            hdr.tables[i] = TableDesc {
                offset: offsets[i] as u64,
                cap: caps.get(*tab),
                row_size: ROW_SIZE as u32,
            };
        }
        Ok(t)
    }

    /// Chunk 0: the region header, table descriptors and sequence lines. Anyone can
    /// read it:
    ///
    /// ```
    /// use tinydag::scheduler::tables::{Caps, Tables};
    /// let t = Tables::new(Caps { pipe: 1, dag: 1, run: 1, task: 0 }).unwrap();
    /// assert!(t.hdr().header.n_chunks > 0);
    /// ```
    ///
    /// but only the scheduler writes it. This must not compile outside the crate:
    ///
    /// ```compile_fail
    /// use tinydag::scheduler::tables::{Caps, Tables};
    /// let mut t = Tables::new(Caps { pipe: 1, dag: 1, run: 1, task: 0 }).unwrap();
    /// t.hdr_mut().header.n_chunks = 0;
    /// ```
    pub fn hdr(&self) -> &Chunk0 {
        Chunk0::ref_from_bytes(&self.map[..size_of::<Chunk0>()])
            .expect("chunk 0 sits at the start of a page-aligned mapping")
    }

    /// The only way to write chunk 0; crate-private.
    pub(crate) fn hdr_mut(&mut self) -> &mut Chunk0 {
        Chunk0::mut_from_bytes(&mut self.map[..size_of::<Chunk0>()])
            .expect("chunk 0 sits at the start of a page-aligned mapping")
    }

    /// `epoch[c]` for every chunk (all zero until stamping lands).
    pub fn epochs(&self) -> &[u64] {
        let n = self.hdr().header.n_chunks as usize;
        <[u64]>::ref_from_bytes(&self.map[EPOCHS_OFFSET..EPOCHS_OFFSET + 8 * n])
            .expect("epoch array is 8-byte aligned and in chunk 0")
    }

    pub fn offset(&self, t: Table) -> usize {
        self.offsets[t as usize]
    }

    /// Allocates a row. `Ctx` rows follow runs and `Task` rows come in blocks
    /// (`start_tasks`), so neither is allocatable here.
    pub fn alloc(&mut self, t: Table) -> Result<Handle, AllocError> {
        assert!(
            !matches!(t, Table::Ctx | Table::Task),
            "use the run for ctx/task rows"
        );
        let idx = self.allocs[t as usize].alloc()?;
        let generation = self.generation_of(t, idx);
        if t == Table::Run {
            row_mut::<RunRow>(self.bytes_mut(t, idx)).task_base = NONE_U32;
        }
        Ok(Handle { idx, generation })
    }

    /// Frees a live handle and bumps the slot's generation so the handle goes stale.
    /// Freeing a run also frees its task block.
    pub fn free(&mut self, t: Table, h: Handle) -> Result<(), AllocError> {
        assert!(
            !matches!(t, Table::Ctx | Table::Task),
            "use the run for ctx/task rows"
        );
        if !self.is_current(t, h) {
            return Err(AllocError::NotLive { idx: h.idx });
        }
        if t == Table::Run && self.task_base(h.idx).is_some() {
            self.free_tasks(h).expect("current run with a block");
        }
        self.bytes_mut(t, h.idx).fill(0);
        if t == Table::Run {
            self.bytes_mut(Table::Ctx, h.idx).fill(0);
        }
        match h.generation.checked_add(1) {
            Some(next) => {
                self.set_generation_of(t, h.idx, next);
                self.allocs[t as usize].free(h.idx)
            }
            None => {
                // Leave the generation at MAX; the slot is never handed out again.
                self.set_generation_of(t, h.idx, u32::MAX);
                self.allocs[t as usize].retire(h.idx)
            }
        }
    }

    /// True while `h` names a live slot with the same generation.
    pub fn is_current(&self, t: Table, h: Handle) -> bool {
        let live = match t {
            Table::Task => self.task_row_live(h.idx),
            _ => self.allocs[t as usize].is_live(h.idx),
        };
        live && self.generation_of(t, h.idx) == h.generation
    }

    /// Gives the run a block for `nodes` tasks; returns the first row. Row `i < nodes`
    /// gets `run = run.idx` and `node = i`; padding rows get `node = NONE_U16`.
    pub fn start_tasks(&mut self, run: Handle, nodes: usize) -> Result<u32, TaskError> {
        if !self.is_current(Table::Run, run) {
            return Err(TaskError::StaleRun);
        }
        if self.task_base(run.idx).is_some() {
            return Err(TaskError::AlreadyStarted);
        }
        let block = self.blocks.alloc(nodes)?;
        row_mut::<RunRow>(self.bytes_mut(Table::Run, run.idx)).task_base = block.start;
        for i in 0..block.rows() {
            let r = row_mut::<TaskRow>(self.bytes_mut(Table::Task, block.start + i));
            r.run = run.idx;
            r.node = if (i as usize) < nodes {
                i as u16
            } else {
                NONE_U16
            };
        }
        Ok(block.start)
    }

    /// Handle for task row `node` of `run`, while the run and its block are live.
    pub fn task_handle(&self, run: Handle, node: u16) -> Option<Handle> {
        if !self.is_current(Table::Run, run) {
            return None;
        }
        let base = self.task_base(run.idx)?;
        let rows = self.blocks.rows_at(base)?;
        if node == NONE_U16 || u32::from(node) >= rows {
            return None;
        }
        let idx = base + u32::from(node);
        // Padding rows carry NONE_U16, so this also bounds by the real node count.
        (row::<TaskRow>(self.bytes(Table::Task, idx)).node == node).then(|| Handle {
            idx,
            generation: self.generation_of(Table::Task, idx),
        })
    }

    /// Returns the run's task block: zeroes every row and bumps each row's generation
    /// (or retires the block if any row is at `u32::MAX`).
    pub fn free_tasks(&mut self, run: Handle) -> Result<(), TaskError> {
        if !self.is_current(Table::Run, run) {
            return Err(TaskError::StaleRun);
        }
        let base = self.task_base(run.idx).ok_or(TaskError::NoBlock)?;
        let rows = self
            .blocks
            .rows_at(base)
            .expect("task_base names a live block");
        let mut exhausted = false;
        for idx in base..base + rows {
            let g = self.generation_of(Table::Task, idx);
            self.bytes_mut(Table::Task, idx).fill(0);
            let next = g.saturating_add(1);
            exhausted |= next == u32::MAX;
            self.set_generation_of(Table::Task, idx, next);
        }
        if exhausted {
            self.blocks.retire(base)?;
        } else {
            self.blocks.free(base)?;
        }
        row_mut::<RunRow>(self.bytes_mut(Table::Run, run.idx)).task_base = NONE_U32;
        Ok(())
    }

    fn task_base(&self, run_idx: u32) -> Option<u32> {
        let base = row::<RunRow>(self.bytes(Table::Run, run_idx)).task_base;
        (base != NONE_U32).then_some(base)
    }

    /// A task row is live while it sits inside its run's live block.
    fn task_row_live(&self, idx: u32) -> bool {
        if idx >= self.blocks.cap() {
            return false;
        }
        let task = row::<TaskRow>(self.bytes(Table::Task, idx));
        if task.node == NONE_U16 {
            return false; // padding row
        }
        let run = task.run;
        if !self.allocs[Table::Run as usize].is_live(run) {
            return false;
        }
        match self.task_base(run) {
            Some(base) => {
                let rows = self.blocks.rows_at(base).unwrap_or(0);
                base <= idx && idx < base + rows
            }
            None => false,
        }
    }

    fn bytes(&self, t: Table, idx: u32) -> &[u8] {
        let off = self.offsets[t as usize] + idx as usize * ROW_SIZE;
        &self.map[off..off + ROW_SIZE]
    }

    fn bytes_mut(&mut self, t: Table, idx: u32) -> &mut [u8] {
        let off = self.offsets[t as usize] + idx as usize * ROW_SIZE;
        &mut self.map[off..off + ROW_SIZE]
    }

    fn generation_of(&self, t: Table, idx: u32) -> u32 {
        // Field offsets differ per row type, so read it through the type.
        match t {
            Table::Pipe => row::<PipelineRow>(self.bytes(t, idx)).generation(),
            Table::Dag => row::<DagSlot>(self.bytes(t, idx)).generation(),
            Table::Run => row::<RunRow>(self.bytes(t, idx)).generation(),
            Table::Ctx => unreachable!("ctx rows have no generation"),
            Table::Task => row::<TaskRow>(self.bytes(t, idx)).generation(),
        }
    }

    fn set_generation_of(&mut self, t: Table, idx: u32, g: u32) {
        let b = self.bytes_mut(t, idx);
        match t {
            Table::Pipe => row_mut::<PipelineRow>(b).set_generation(g),
            Table::Dag => row_mut::<DagSlot>(b).set_generation(g),
            Table::Run => row_mut::<RunRow>(b).set_generation(g),
            Table::Ctx => unreachable!("ctx rows have no generation"),
            Table::Task => row_mut::<TaskRow>(b).set_generation(g),
        }
    }

    fn get<R: Bytes>(&self, t: Table, h: Handle) -> Option<&R> {
        self.is_current(owner(t), h)
            .then(|| row::<R>(self.bytes(t, h.idx)))
    }

    fn get_mut<R: Bytes>(&mut self, t: Table, h: Handle) -> Option<&mut R> {
        if !self.is_current(owner(t), h) {
            return None;
        }
        Some(row_mut::<R>(self.bytes_mut(t, h.idx)))
    }
}

/// The table whose allocator and generations guard rows of `t`.
fn owner(t: Table) -> Table {
    if t == Table::Ctx { Table::Run } else { t }
}

fn row<R: Bytes>(b: &[u8]) -> &R {
    R::ref_from_bytes(b).expect("row slot is 64 bytes and 64-byte aligned")
}

fn row_mut<R: Bytes>(b: &mut [u8]) -> &mut R {
    R::mut_from_bytes(b).expect("row slot is 64 bytes and 64-byte aligned")
}

macro_rules! accessors {
    ($($get:ident, $get_mut:ident, $t:ty, $table:expr;)*) => {
        impl Tables {$(
            pub fn $get(&self, h: Handle) -> Option<&$t> { self.get::<$t>($table, h) }
            pub fn $get_mut(&mut self, h: Handle) -> Option<&mut $t> { self.get_mut::<$t>($table, h) }
        )*}
    };
}
accessors! {
    pipe, pipe_mut, PipelineRow, Table::Pipe;
    dag, dag_mut, DagSlot, Table::Dag;
    run, run_mut, RunRow, Table::Run;
    ctx, ctx_mut, RunCtxRow, Table::Ctx; // takes the run's handle
    task, task_mut, TaskRow, Table::Task;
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

    #[test]
    fn tables_are_64k_aligned_and_disjoint() {
        let t = Tables::new(Caps {
            pipe: 3,
            dag: 2000,
            run: 1,
            task: 0,
        })
        .unwrap();
        let offs: Vec<usize> = TABLES.iter().map(|x| t.offset(*x)).collect();
        assert!(offs.iter().all(|o| o % TABLE_ALIGN == 0));
        assert_eq!(offs[0], TABLE_ALIGN, "chunk 0 takes the first span");
        assert_eq!(offs[1], offs[0] + TABLE_ALIGN);
        assert_eq!(offs[2], offs[1] + round_up(2000 * ROW_SIZE, TABLE_ALIGN));
        assert_eq!(offs[3], offs[2] + TABLE_ALIGN);
        assert_eq!(offs[4], offs[3] + TABLE_ALIGN, "ctx is sized like run");
        assert_eq!(t.map.len(), offs[4], "an empty table takes no space");
    }

    #[test]
    fn header_describes_the_region() {
        let caps = Caps {
            pipe: 3,
            dag: 2000,
            run: 5,
            task: 64,
        };
        let t = Tables::new(caps).unwrap();
        let h = t.hdr();
        assert_eq!(h.header.magic, super::super::region::MAGIC);
        assert_eq!(h.header.layout_hash, super::super::region::LAYOUT_HASH);
        assert_eq!(h.header.total_len as usize, t.map.len());
        assert_eq!(h.header.chunk_size as usize, CHUNK_SIZE);
        assert_eq!(h.header.n_chunks as usize * CHUNK_SIZE, t.map.len());
        for (i, tab) in TABLES.iter().enumerate() {
            assert_eq!(h.tables[i].offset as usize, t.offset(*tab), "{tab:?}");
            assert_eq!(h.tables[i].cap, caps.get(*tab), "{tab:?}");
            assert_eq!(h.tables[i].row_size as usize, ROW_SIZE, "{tab:?}");
        }
        assert_eq!(h.tables[5], TableDesc::default(), "spare slots stay empty");
        assert_eq!(t.epochs().len(), h.header.n_chunks as usize);
        assert!(t.epochs().iter().all(|&e| e == 0));
    }

    #[test]
    fn chunk0_never_overlaps_the_tables() {
        let t = Tables::new(caps(4)).unwrap();
        let n = t.hdr().header.n_chunks as usize;
        assert!(chunk0_len(n) <= t.offset(Table::Pipe));
    }

    #[test]
    fn chunk0_span_grows_for_big_regions() {
        assert_eq!(chunk0_span(0), TABLE_ALIGN);
        for tables_len in [
            0,
            TABLE_ALIGN,
            4000 * CHUNK_SIZE,
            5000 * CHUNK_SIZE,
            1 << 36,
        ] {
            let span = chunk0_span(tables_len);
            let n = (span + tables_len) / CHUNK_SIZE;
            assert_eq!(span % TABLE_ALIGN, 0);
            assert!(
                chunk0_len(n) <= span,
                "{tables_len}: {n} chunks don't fit in {span}"
            );
        }
        assert!(chunk0_span(5000 * CHUNK_SIZE) > TABLE_ALIGN);
    }

    #[test]
    fn fresh_rows_are_zero_and_writes_stick() {
        let mut t = Tables::new(caps(4)).unwrap();
        let h = t.alloc(Table::Run).unwrap();
        assert_eq!(
            h,
            Handle {
                idx: 0,
                generation: 0
            }
        );
        assert_eq!(t.run(h).unwrap().dag, 0);
        t.run_mut(h).unwrap().dag = 7;
        assert_eq!(t.run(h).unwrap().dag, 7);
    }

    #[test]
    fn freed_handle_goes_stale_and_slot_comes_back_with_new_generation() {
        let mut t = Tables::new(caps(4)).unwrap();
        let h = t.alloc(Table::Pipe).unwrap();
        t.free(Table::Pipe, h).unwrap();
        assert!(t.pipe(h).is_none());
        assert!(t.pipe_mut(h).is_none());
        assert_eq!(t.free(Table::Pipe, h), Err(AllocError::NotLive { idx: 0 }));
        let h2 = t.alloc(Table::Pipe).unwrap();
        assert_eq!(
            h2,
            Handle {
                idx: 0,
                generation: 1
            }
        );
        assert!(t.pipe(h).is_none(), "old handle stays stale after reuse");
        assert!(t.pipe(h2).is_some());
    }

    #[test]
    fn tables_do_not_share_slots() {
        let mut t = Tables::new(caps(2)).unwrap();
        let a = t.alloc(Table::Dag).unwrap();
        let b = t.alloc(Table::Pipe).unwrap();
        t.pipe_mut(b).unwrap().dag = 99;
        assert!(t.dag(a).is_some());
        t.free(Table::Dag, a).unwrap();
        assert_eq!(t.pipe(b).unwrap().dag, 99);
    }

    #[test]
    fn run_owns_its_task_block() {
        let mut t = Tables::new(caps(16)).unwrap();
        let run = t.alloc(Table::Run).unwrap();
        assert_eq!(t.run(run).unwrap().task_base, NONE_U32);
        assert_eq!(t.task_handle(run, 0), None);
        let base = t.start_tasks(run, 3).unwrap();
        assert_eq!(t.start_tasks(run, 3), Err(TaskError::AlreadyStarted));
        assert_eq!(t.run(run).unwrap().task_base, base);
        for n in 0..3u16 {
            let h = t.task_handle(run, n).unwrap();
            let row = t.task(h).unwrap();
            assert_eq!((row.run, row.node), (run.idx, n));
        }
        assert_eq!(t.task_handle(run, 3), None, "padding row is not a task");
        assert_eq!(t.task_handle(run, 4), None);
        assert_eq!(t.task_handle(run, NONE_U16), None);
        let pad = Handle {
            idx: base + 3,
            generation: 0,
        };
        assert_eq!(
            t.task(pad).map(|r| r.node),
            None,
            "padding row never resolves"
        );
    }

    #[test]
    fn freed_block_rows_are_stale_and_clean_on_reuse() {
        let mut t = Tables::new(caps(16)).unwrap();
        let run = t.alloc(Table::Run).unwrap();
        t.start_tasks(run, 2).unwrap();
        let h = t.task_handle(run, 1).unwrap();
        t.task_mut(h).unwrap().retries_used = 7;
        t.free_tasks(run).unwrap();
        assert!(t.task(h).is_none());
        assert_eq!(t.free_tasks(run), Err(TaskError::NoBlock));
        let base = t.start_tasks(run, 2).unwrap();
        let h2 = t.task_handle(run, 1).unwrap();
        assert_eq!(h2.idx, h.idx, "same-class block is reused");
        assert_eq!(base + 1, h2.idx);
        assert_eq!(h2.generation, h.generation + 1);
        assert!(t.task(h).is_none(), "old handle stays stale");
        assert_eq!(t.task(h2).unwrap().retries_used, 0);
    }

    #[test]
    fn freeing_a_run_frees_its_block() {
        let mut t = Tables::new(Caps {
            pipe: 1,
            dag: 1,
            run: 2,
            task: 2,
        })
        .unwrap();
        let a = t.alloc(Table::Run).unwrap();
        t.start_tasks(a, 2).unwrap();
        let h = t.task_handle(a, 0).unwrap();
        t.free(Table::Run, a).unwrap();
        assert!(t.task(h).is_none());
        assert_eq!(t.start_tasks(a, 1), Err(TaskError::StaleRun));
        let b = t.alloc(Table::Run).unwrap();
        assert!(t.start_tasks(b, 2).is_ok(), "the 2-row block came back");
    }

    #[test]
    fn block_with_a_row_at_max_generation_is_retired() {
        let mut t = Tables::new(Caps {
            pipe: 1,
            dag: 1,
            run: 1,
            task: 2,
        })
        .unwrap();
        let run = t.alloc(Table::Run).unwrap();
        t.start_tasks(run, 2).unwrap();
        let h = t.task_handle(run, 1).unwrap();
        t.task_mut(h).unwrap().set_generation(u32::MAX - 1);
        t.free_tasks(run).unwrap();
        assert_eq!(
            t.start_tasks(run, 2),
            Err(TaskError::Block(BlockError::Capacity { cap: 2 }))
        );
    }

    #[test]
    fn cap_is_an_error() {
        let mut t = Tables::new(caps(1)).unwrap();
        t.alloc(Table::Run).unwrap();
        assert_eq!(t.alloc(Table::Run), Err(AllocError::Capacity { cap: 1 }));
    }

    #[test]
    fn reused_rows_start_clean() {
        let mut t = Tables::new(caps(1)).unwrap();
        let h = t.alloc(Table::Run).unwrap();
        t.run_mut(h).unwrap().dag = 9;
        t.ctx_mut(h).unwrap().params_blob = 9;
        t.free(Table::Run, h).unwrap();
        let h2 = t.alloc(Table::Run).unwrap();
        assert_eq!(h2.idx, h.idx);
        assert_eq!(t.run(h2).unwrap().dag, 0);
        assert_eq!(t.run(h2).unwrap().generation(), 1);
        assert_eq!(t.ctx(h2).unwrap().params_blob, 0);
    }

    #[test]
    fn slot_at_max_generation_is_retired() {
        let mut t = Tables::new(caps(2)).unwrap();
        let h = t.alloc(Table::Pipe).unwrap();
        t.pipe_mut(h).unwrap().set_generation(u32::MAX);
        let h = Handle {
            idx: h.idx,
            generation: u32::MAX,
        };
        t.free(Table::Pipe, h).unwrap();
        assert!(t.pipe(h).is_none(), "retired handle must not resolve");
        assert_eq!(t.free(Table::Pipe, h), Err(AllocError::NotLive { idx: 0 }));
        assert_eq!(
            t.alloc(Table::Pipe).unwrap().idx,
            1,
            "slot 0 is never reused"
        );
        assert_eq!(t.alloc(Table::Pipe), Err(AllocError::Capacity { cap: 2 }));
    }

    #[test]
    fn ctx_follows_the_run_handle() {
        let mut t = Tables::new(caps(2)).unwrap();
        let h = t.alloc(Table::Run).unwrap();
        t.ctx_mut(h).unwrap().params_blob = 5;
        assert_eq!(t.ctx(h).unwrap().params_blob, 5);
        t.free(Table::Run, h).unwrap();
        assert!(t.ctx(h).is_none());
    }

    #[test]
    fn handles_never_resolve_after_free_random() {
        let mut t = Tables::new(caps(16)).unwrap();
        let mut live: Vec<Handle> = Vec::new();
        let mut dead: Vec<Handle> = Vec::new();
        let mut s: u64 = 42;
        for _ in 0..5_000 {
            s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let r = (s >> 33) as usize;
            if r.is_multiple_of(2) || live.is_empty() {
                if let Ok(h) = t.alloc(Table::Dag) {
                    live.push(h);
                }
            } else {
                let h = live.swap_remove(r % live.len());
                t.free(Table::Dag, h).unwrap();
                dead.push(h);
            }
            assert!(live.iter().all(|h| t.dag(*h).is_some()));
            assert!(dead.iter().all(|h| t.dag(*h).is_none()));
        }
    }
}
