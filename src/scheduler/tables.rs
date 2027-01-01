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

use super::alloc::AllocError;
use super::blocks::{BlockError, class_of, class_rows};
use super::region::{
    AllocState, BLOCK_CLASSES, Chunk0, DagSlot, EPOCHS_OFFSET, NONE_U16, NONE_U32, PipelineRow,
    ROW_SIZE, RunCtxRow, RunRow, StaticHeader, TableDesc, TaskRow, chunk0_len,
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
        let mut t = Self { map, offsets };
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
            hdr.alloc[i] = AllocState {
                free_head: NONE_U32,
                ..AllocState::default()
            };
        }
        hdr.blocks.class_head = [NONE_U32; BLOCK_CLASSES];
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

    /// Opens a tick: `seq` goes from even to odd. Every row write must happen inside a
    /// tick, so it can be stamped with this tick's `seq`.
    pub fn tick_begin(&mut self, now_ms: u64) {
        let line = &mut self.hdr_mut().loop_line;
        debug_assert!(line.seq.is_multiple_of(2), "tick_begin inside an open tick");
        line.seq += 1;
        line.now_ms = now_ms;
    }

    /// Closes the tick: `seq` goes from odd to even.
    pub fn tick_end(&mut self) {
        let line = &mut self.hdr_mut().loop_line;
        debug_assert!(!line.seq.is_multiple_of(2), "tick_end without tick_begin");
        line.seq += 1;
    }

    /// Current tick sequence number: odd while a tick is open.
    pub fn seq(&self) -> u64 {
        self.hdr().loop_line.seq
    }

    /// `epoch[c]` for every chunk: the `seq` of the last tick that wrote chunk `c`
    /// (0 if never written). Chunk 0 is not stamped: it is always dirty, so a
    /// snapshot always copies it.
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
        let st = self.hdr().alloc[t as usize];
        let idx = if st.free_head != NONE_U32 {
            st.free_head
        } else if st.hwm < self.hdr().tables[t as usize].cap {
            st.hwm
        } else {
            return Err(AllocError::Capacity {
                cap: self.hdr().tables[t as usize].cap,
            });
        };
        // Row first (stamped, so it asserts an open tick), then the header.
        let next_free = if idx == st.free_head {
            let link = self.free_link(t, idx);
            self.set_free_link(t, idx, 0);
            link
        } else {
            st.free_head
        };
        self.set_occupied(t, idx, true);
        let a = &mut self.hdr_mut().alloc[t as usize];
        a.free_head = next_free;
        a.hwm = a.hwm.max(idx + 1);
        a.live += 1;
        let generation = self.generation_of(t, idx);
        if t == Table::Run {
            row_mut::<RunRow>(self.bytes_mut(t, idx)).task_base = NONE_U32;
        }
        Ok(Handle { idx, generation })
    }

    /// The current handle of live slot `idx` in a Pipe/Dag/Run table, if it is live.
    pub fn handle_at(&self, t: Table, idx: u32) -> Option<Handle> {
        if idx >= self.hdr().tables[t as usize].cap {
            return None;
        }
        let h = Handle {
            idx,
            generation: self.generation_of(t, idx),
        };
        self.is_current(t, h).then_some(h)
    }

    /// True if `start_tasks` could get a block for `nodes` tasks right now.
    pub fn can_start_tasks(&self, nodes: usize) -> bool {
        let Ok(class) = class_of(nodes) else {
            return false;
        };
        let a = self.hdr().alloc[Table::Task as usize];
        let cap = self.hdr().tables[Table::Task as usize].cap;
        self.hdr().blocks.class_head[class] != NONE_U32 || cap - a.hwm >= class_rows(class)
    }

    /// True if `alloc(t)` would succeed. Lets callers check every table they need before
    /// writing anything, so a capacity error leaves the region untouched.
    pub fn can_alloc(&self, t: Table) -> bool {
        let a = self.hdr().alloc[t as usize];
        a.free_head != NONE_U32 || a.hwm < self.hdr().tables[t as usize].cap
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
                // The row is zeroed above (so `occupied` is 0); only the link is set.
                self.set_generation_of(t, h.idx, next);
                let head = self.hdr().alloc[t as usize].free_head;
                self.set_free_link(t, h.idx, head);
                let a = &mut self.hdr_mut().alloc[t as usize];
                a.free_head = h.idx;
                a.live -= 1;
            }
            None => {
                // Leave the generation at MAX; the slot is never handed out again.
                self.set_generation_of(t, h.idx, u32::MAX);
                let a = &mut self.hdr_mut().alloc[t as usize];
                a.retired += 1;
                a.live -= 1;
            }
        }
        Ok(())
    }

    /// True while `h` names a live slot with the same generation.
    pub fn is_current(&self, t: Table, h: Handle) -> bool {
        let live = match t {
            Table::Task => self.task_row_live(h.idx),
            _ => self.slot_live(t, h.idx),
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
        let class = class_of(nodes)?;
        let rows = class_rows(class);
        let a = self.hdr().alloc[Table::Task as usize];
        let cap = self.hdr().tables[Table::Task as usize].cap;
        let head = self.hdr().blocks.class_head[class];
        let (start, next_head) = if head != NONE_U32 {
            // A free block links to the next one through its first row's `run`.
            (head, row::<TaskRow>(self.bytes(Table::Task, head)).run)
        } else if cap - a.hwm >= rows {
            (a.hwm, NONE_U32)
        } else {
            let free_rows = a.hwm - a.live - a.retired;
            return Err(TaskError::from(if free_rows + (cap - a.hwm) >= rows {
                BlockError::Stranded {
                    need: rows,
                    free_rows,
                }
            } else {
                BlockError::Capacity { cap }
            }));
        };
        // Rows first (stamped, so tick-asserted), then the header.
        let r = row_mut::<RunRow>(self.bytes_mut(Table::Run, run.idx));
        r.task_base = start;
        r.task_class = class as u8;
        for i in 0..rows {
            let r = row_mut::<TaskRow>(self.bytes_mut(Table::Task, start + i));
            r.run = run.idx;
            r.node = if (i as usize) < nodes {
                i as u16
            } else {
                NONE_U16
            };
        }
        let hdr = self.hdr_mut();
        if head != NONE_U32 {
            hdr.blocks.class_head[class] = next_head;
        } else {
            hdr.alloc[Table::Task as usize].hwm += rows;
        }
        hdr.alloc[Table::Task as usize].live += rows;
        Ok(start)
    }

    /// Handle for task row `node` of `run`, while the run and its block are live.
    pub fn task_handle(&self, run: Handle, node: u16) -> Option<Handle> {
        if !self.is_current(Table::Run, run) {
            return None;
        }
        let base = self.task_base(run.idx)?;
        let rows = self.task_block_rows(run.idx);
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
        let class = row::<RunRow>(self.bytes(Table::Run, run.idx)).task_class as usize;
        let rows = class_rows(class);
        let mut exhausted = false;
        for idx in base..base + rows {
            let g = self.generation_of(Table::Task, idx);
            self.bytes_mut(Table::Task, idx).fill(0);
            let next = g.saturating_add(1);
            exhausted |= next == u32::MAX;
            self.set_generation_of(Table::Task, idx, next);
        }
        if !exhausted {
            // The rows are zeroed above; only the first row's link is set.
            let head = self.hdr().blocks.class_head[class];
            row_mut::<TaskRow>(self.bytes_mut(Table::Task, base)).run = head;
        }
        let r = row_mut::<RunRow>(self.bytes_mut(Table::Run, run.idx));
        r.task_base = NONE_U32;
        r.task_class = 0;
        let hdr = self.hdr_mut();
        let a = &mut hdr.alloc[Table::Task as usize];
        a.live -= rows;
        if exhausted {
            a.retired += rows; // counted in rows, not blocks
        } else {
            hdr.blocks.class_head[class] = base;
        }
        Ok(())
    }

    /// The whole region, chunk 0 included.
    #[cfg(test)]
    pub(crate) fn region_bytes(&self) -> &[u8] {
        &self.map
    }

    /// Builds `Tables` over a copy of `bytes`, trusting them completely: no validation,
    /// no semantic pass, no generation bumps. Phase 7 replaces this with a validated
    /// restore; this only pins "allocator state lives in the region".
    #[cfg(test)]
    fn reopen_from_bytes(bytes: &[u8]) -> io::Result<Self> {
        let mut map = MmapMut::map_anon(bytes.len())?;
        map.copy_from_slice(bytes);
        let hdr = Chunk0::ref_from_bytes(&map[..size_of::<Chunk0>()]).expect("chunk 0");
        let offsets = TABLES.map(|t| hdr.tables[t as usize].offset as usize);
        Ok(Self { map, offsets })
    }

    /// True while slot `idx` of a Pipe/Dag/Run table is allocated.
    fn slot_live(&self, t: Table, idx: u32) -> bool {
        idx < self.hdr().alloc[t as usize].hwm && self.occupied(t, idx)
    }

    fn occupied(&self, t: Table, idx: u32) -> bool {
        let b = self.bytes(t, idx);
        1 == match t {
            Table::Pipe => row::<PipelineRow>(b).occupied,
            Table::Dag => row::<DagSlot>(b).occupied,
            Table::Run => row::<RunRow>(b).occupied,
            _ => unreachable!("only pipe/dag/run slots are allocated one by one"),
        }
    }

    fn set_occupied(&mut self, t: Table, idx: u32, v: bool) {
        let v = u8::from(v);
        let b = self.bytes_mut(t, idx);
        match t {
            Table::Pipe => row_mut::<PipelineRow>(b).occupied = v,
            Table::Dag => row_mut::<DagSlot>(b).occupied = v,
            Table::Run => row_mut::<RunRow>(b).occupied = v,
            _ => unreachable!("only pipe/dag/run slots are allocated one by one"),
        }
    }

    /// The free-list link of a *free* slot. It reuses a field that means nothing while
    /// the slot is free: `next` for pipes and runs, `refs` for dag slots. Never read it
    /// on a live row.
    fn free_link(&self, t: Table, idx: u32) -> u32 {
        debug_assert!(!self.occupied(t, idx), "free link read on a live slot");
        let b = self.bytes(t, idx);
        match t {
            Table::Pipe => row::<PipelineRow>(b).next,
            Table::Dag => row::<DagSlot>(b).refs,
            Table::Run => row::<RunRow>(b).next,
            _ => unreachable!("only pipe/dag/run slots are allocated one by one"),
        }
    }

    fn set_free_link(&mut self, t: Table, idx: u32, link: u32) {
        let b = self.bytes_mut(t, idx);
        match t {
            Table::Pipe => row_mut::<PipelineRow>(b).next = link,
            Table::Dag => row_mut::<DagSlot>(b).refs = link,
            Table::Run => row_mut::<RunRow>(b).next = link,
            _ => unreachable!("only pipe/dag/run slots are allocated one by one"),
        }
    }

    fn task_base(&self, run_idx: u32) -> Option<u32> {
        let base = row::<RunRow>(self.bytes(Table::Run, run_idx)).task_base;
        (base != NONE_U32).then_some(base)
    }

    /// Rows in the run's task block. Only meaningful while `task_base` is set: class 0
    /// is a real class (1 row), so `task_class == 0` alone does not mean "no block".
    fn task_block_rows(&self, run_idx: u32) -> u32 {
        debug_assert!(
            self.task_base(run_idx).is_some(),
            "class read without a block"
        );
        class_rows(row::<RunRow>(self.bytes(Table::Run, run_idx)).task_class as usize)
    }

    /// A task row is live while it sits inside its run's live block.
    ///
    /// A free block's first row holds a free-list link in `run`, which can equal a live
    /// run's index. Only the range check below keeps such a row from looking live; it is
    /// correct because blocks never overlap.
    fn task_row_live(&self, idx: u32) -> bool {
        if idx >= self.hdr().tables[Table::Task as usize].cap {
            return false;
        }
        let task = row::<TaskRow>(self.bytes(Table::Task, idx));
        if task.node == NONE_U16 {
            return false; // padding row
        }
        let run = task.run;
        if !self.slot_live(Table::Run, run) {
            return false;
        }
        match self.task_base(run) {
            Some(base) => {
                let rows = self.task_block_rows(run);
                base <= idx && idx < base + rows
            }
            None => false,
        }
    }

    fn bytes(&self, t: Table, idx: u32) -> &[u8] {
        let off = self.offsets[t as usize] + idx as usize * ROW_SIZE;
        &self.map[off..off + ROW_SIZE]
    }

    /// The single write path for rows. Stamps the row's chunk with the current tick.
    fn bytes_mut(&mut self, t: Table, idx: u32) -> &mut [u8] {
        let off = self.offsets[t as usize] + idx as usize * ROW_SIZE;
        self.stamp(off);
        &mut self.map[off..off + ROW_SIZE]
    }

    /// Marks the chunk holding byte `off` as written in this tick. A row never spans
    /// two chunks (64-byte rows, 64 KiB-aligned tables, 64 KiB chunks).
    fn stamp(&mut self, off: usize) {
        let seq = self.seq();
        debug_assert!(!seq.is_multiple_of(2), "region write outside a tick");
        let n = self.hdr().header.n_chunks as usize;
        let epochs = <[u64]>::mut_from_bytes(&mut self.map[EPOCHS_OFFSET..EPOCHS_OFFSET + 8 * n])
            .expect("epoch array is 8-byte aligned and in chunk 0");
        let c = off / CHUNK_SIZE;
        debug_assert_eq!(
            c,
            (off + ROW_SIZE - 1) / CHUNK_SIZE,
            "row at {off} spans two chunks"
        );
        if epochs[c] != seq {
            epochs[c] = seq;
        }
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

    /// Tables with a tick already open, so tests can write.
    fn open(caps: Caps) -> io::Result<Tables> {
        let mut t = Tables::new(caps)?;
        t.tick_begin(0);
        Ok(t)
    }

    /// Opens a fresh tick and returns its `seq`.
    fn next_tick(t: &mut Tables) -> u64 {
        t.tick_end();
        t.tick_begin(0);
        t.seq()
    }

    fn chunk_of(t: &Tables, table: Table, idx: u32) -> usize {
        (t.offset(table) + idx as usize * ROW_SIZE) / CHUNK_SIZE
    }

    #[test]
    fn ticks_flip_seq_parity() {
        let mut t = Tables::new(caps(1)).unwrap();
        assert_eq!(t.seq(), 0);
        t.tick_begin(5);
        assert_eq!(t.seq(), 1);
        assert_eq!(t.hdr().loop_line.now_ms, 5);
        t.tick_end();
        assert_eq!(t.seq(), 2);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "region write outside a tick")]
    fn write_outside_a_tick_panics() {
        let mut t = Tables::new(caps(1)).unwrap();
        // alloc(Run) writes the row's task_base, so it goes through bytes_mut.
        let _ = t.alloc(Table::Run);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "region write outside a tick")]
    fn write_after_tick_end_panics() {
        let mut t = open(caps(1)).unwrap();
        let h = t.alloc(Table::Pipe).unwrap();
        t.tick_end();
        t.pipe_mut(h).unwrap().next = 1;
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "tick_end without tick_begin")]
    fn tick_end_without_begin_panics() {
        Tables::new(caps(1)).unwrap().tick_end();
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "tick_begin inside an open tick")]
    fn nested_tick_begin_panics() {
        open(caps(1)).unwrap().tick_begin(0);
    }

    /// Every public write path, by name. A new `_mut` or writing method must be added
    /// here, so the diff shows whether it is covered.
    #[test]
    fn every_write_path_marks_its_chunk() {
        type Setup = fn(&mut Tables) -> Handle;
        type Op = fn(&mut Tables, Handle) -> (Table, u32);
        let none = |_: &mut Tables| Handle {
            idx: 0,
            generation: 0,
        };
        let run = |t: &mut Tables| t.alloc(Table::Run).unwrap();
        let run_with_tasks = |t: &mut Tables| {
            let h = t.alloc(Table::Run).unwrap();
            t.start_tasks(h, 3).unwrap();
            h
        };
        let paths: [(&str, Setup, Op); 11] = [
            // alloc and free write the row (`occupied`, the free link, the generation).
            ("alloc_run", none, |t, _| {
                (Table::Run, t.alloc(Table::Run).unwrap().idx)
            }),
            ("alloc_pipe", none, |t, _| {
                (Table::Pipe, t.alloc(Table::Pipe).unwrap().idx)
            }),
            ("alloc_dag", none, |t, _| {
                (Table::Dag, t.alloc(Table::Dag).unwrap().idx)
            }),
            (
                "free",
                |t| t.alloc(Table::Dag).unwrap(),
                |t, h| {
                    t.free(Table::Dag, h).unwrap();
                    (Table::Dag, h.idx)
                },
            ),
            ("start_tasks", run, |t, h| {
                (Table::Task, t.start_tasks(h, 3).unwrap())
            }),
            ("free_tasks", run_with_tasks, |t, h| {
                let base = t.task_handle(h, 0).unwrap().idx;
                t.free_tasks(h).unwrap();
                (Table::Task, base)
            }),
            (
                "pipe_mut",
                |t| t.alloc(Table::Pipe).unwrap(),
                |t, h| {
                    t.pipe_mut(h).unwrap().next = 1;
                    (Table::Pipe, h.idx)
                },
            ),
            (
                "dag_mut",
                |t| t.alloc(Table::Dag).unwrap(),
                |t, h| {
                    t.dag_mut(h).unwrap().refs = 1;
                    (Table::Dag, h.idx)
                },
            ),
            ("run_mut", run, |t, h| {
                t.run_mut(h).unwrap().next = 1;
                (Table::Run, h.idx)
            }),
            ("ctx_mut", run, |t, h| {
                t.ctx_mut(h).unwrap().params_blob = 1;
                (Table::Ctx, h.idx)
            }),
            ("task_mut", run_with_tasks, |t, h| {
                let task = t.task_handle(h, 0).unwrap();
                t.task_mut(task).unwrap().attempt = 1;
                (Table::Task, task.idx)
            }),
        ];
        for (name, setup, op) in paths {
            let mut t = open(caps(4)).unwrap();
            let h = setup(&mut t);
            let seq = next_tick(&mut t);
            let (table, idx) = op(&mut t, h);
            let c = chunk_of(&t, table, idx);
            assert_eq!(t.epochs()[c], seq, "{name} did not stamp its chunk");
        }
    }

    #[test]
    fn untouched_chunks_keep_their_epoch() {
        let mut t = open(caps(4)).unwrap();
        let p = t.alloc(Table::Pipe).unwrap();
        let d = t.alloc(Table::Dag).unwrap();
        t.dag_mut(d).unwrap().refs = 1;
        let first = t.seq();
        let seq = next_tick(&mut t);
        t.pipe_mut(p).unwrap().next = 1;
        t.pipe_mut(p).unwrap().next = 2; // second touch, same tick
        assert_eq!(t.epochs()[chunk_of(&t, Table::Pipe, p.idx)], seq);
        assert_eq!(t.epochs()[chunk_of(&t, Table::Dag, d.idx)], first);
        assert_eq!(t.epochs()[0], 0, "chunk 0 is not stamped by row writes");
    }

    const SLOT_TABLES: [Table; 3] = [Table::Pipe, Table::Dag, Table::Run];

    /// Walks the free list of `table`; panics on a cycle.
    fn free_list(t: &Tables, table: Table) -> Vec<u32> {
        let cap = t.hdr().tables[table as usize].cap as usize;
        let mut out = Vec::new();
        let mut i = t.hdr().alloc[table as usize].free_head;
        while i != NONE_U32 {
            assert!(out.len() < cap, "free list of {table:?} has a cycle");
            out.push(i);
            i = t.free_link(table, i);
        }
        out
    }

    /// Region allocator state agrees with itself and with `live` (the model).
    fn check_alloc_invariants(t: &Tables, table: Table, live: &[Handle]) {
        let a = t.hdr().alloc[table as usize];
        assert_eq!(a.live as usize, live.len(), "live count");
        let list = free_list(t, table);
        let mut seen = vec![false; a.hwm as usize];
        for &i in &list {
            assert!(i < a.hwm, "free slot {i} above hwm");
            assert!(!seen[i as usize], "slot {i} twice on the free list");
            seen[i as usize] = true;
            assert!(
                !t.occupied(table, i),
                "slot {i} on the free list but occupied"
            );
        }
        assert_eq!(
            list.len() as u32 + a.live + a.retired,
            a.hwm,
            "list + live + retired"
        );
        let occupied = (0..a.hwm).filter(|&i| t.occupied(table, i)).count();
        assert_eq!(occupied, live.len(), "occupied rows == live handles");
        for &h in live {
            assert!(t.is_current(table, h));
        }
    }

    /// Random alloc/free against a model, checking the region state at every step.
    #[test]
    fn random_ops_keep_region_alloc_state_consistent() {
        for seed in [1u64, 7, 0x9e37_79b9_7f4a_7c15, 12_345, u64::MAX] {
            for cap in [1u32, 2, 64] {
                for table in SLOT_TABLES {
                    let mut t = open(caps(cap)).unwrap();
                    let mut model: Vec<Handle> = Vec::new();
                    let mut s = seed;
                    for _ in 0..500 {
                        s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                        let r = (s >> 33) as u32;
                        if r.is_multiple_of(2) || model.is_empty() {
                            match t.alloc(table) {
                                Ok(h) => {
                                    assert!(h.idx < cap);
                                    assert!(model.iter().all(|m| m.idx != h.idx));
                                    model.push(h);
                                }
                                Err(e) => {
                                    assert_eq!(model.len() as u32, cap);
                                    assert_eq!(e, AllocError::Capacity { cap });
                                }
                            }
                        } else {
                            let h = model.swap_remove((r as usize / 2) % model.len());
                            t.free(table, h).unwrap();
                            assert!(!t.is_current(table, h));
                        }
                        check_alloc_invariants(&t, table, &model);
                    }
                }
            }
        }
    }

    /// A reopened region must carry on exactly where the original was: live handles
    /// resolve, stale ones don't, and every next `alloc` matches.
    #[test]
    fn reopen_from_bytes_continues_allocation() {
        let mut t = open(caps(16)).unwrap();
        let mut live: Vec<(Table, Handle)> = Vec::new();
        let mut stale: Vec<(Table, Handle)> = Vec::new();
        let mut s = 42u64;
        for _ in 0..300 {
            s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let r = (s >> 33) as usize;
            let table = SLOT_TABLES[r % 3];
            if r % 5 < 3 {
                if let Ok(h) = t.alloc(table) {
                    live.push((table, h));
                }
            } else if !live.is_empty() {
                let (tb, h) = live.swap_remove(r % live.len());
                t.free(tb, h).unwrap();
                stale.push((tb, h));
            }
        }
        let mut r = Tables::reopen_from_bytes(t.region_bytes()).unwrap();
        for &(tb, h) in &live {
            assert!(r.is_current(tb, h), "live {tb:?} {h:?} lost on reopen");
        }
        for &(tb, h) in &stale {
            assert_eq!(r.is_current(tb, h), t.is_current(tb, h));
        }
        for table in SLOT_TABLES {
            loop {
                let (a, b) = (t.alloc(table), r.alloc(table));
                assert_eq!(a, b, "next alloc of {table:?} differs after reopen");
                if a.is_err() {
                    break;
                }
            }
        }
    }

    #[test]
    fn freed_row_holds_only_link_and_generation() {
        let mut t = open(caps(4)).unwrap();
        for table in SLOT_TABLES {
            let a = t.alloc(table).unwrap();
            let b = t.alloc(table).unwrap();
            match table {
                Table::Pipe => t.pipe_mut(b).unwrap().max_active = 7,
                Table::Dag => t.dag_mut(b).unwrap().n_nodes = 7,
                _ => t.run_mut(b).unwrap().remaining = 7,
            }
            t.free(table, a).unwrap();
            t.free(table, b).unwrap();
            assert_eq!(t.free_link(table, b.idx), a.idx);
            assert_eq!(t.generation_of(table, b.idx), b.generation + 1);
            // Clear the two fields the free path writes; nothing else may be set.
            let mut buf = [0u64; ROW_SIZE / 8];
            buf.as_mut_bytes().copy_from_slice(t.bytes(table, b.idx));
            let bytes = buf.as_mut_bytes();
            match table {
                Table::Pipe => {
                    let r = row_mut::<PipelineRow>(bytes);
                    r.next = 0;
                    r.set_generation(0);
                }
                Table::Dag => {
                    let r = row_mut::<DagSlot>(bytes);
                    r.refs = 0;
                    r.set_generation(0);
                }
                _ => {
                    let r = row_mut::<RunRow>(bytes);
                    r.next = 0;
                    r.set_generation(0);
                }
            }
            assert!(
                bytes.iter().all(|&x| x == 0),
                "{table:?}: freed row keeps data"
            );
        }
    }

    #[test]
    fn full_table_leaves_alloc_state_unchanged() {
        let mut t = open(caps(1)).unwrap();
        for table in SLOT_TABLES {
            t.alloc(table).unwrap();
            let before = t.region_bytes().to_vec();
            assert_eq!(t.alloc(table), Err(AllocError::Capacity { cap: 1 }));
            assert!(
                t.region_bytes() == before.as_slice(),
                "{table:?}: full alloc wrote"
            );
        }
    }

    #[test]
    fn double_free_changes_no_bytes() {
        let mut t = open(caps(2)).unwrap();
        for table in SLOT_TABLES {
            let h = t.alloc(table).unwrap();
            t.free(table, h).unwrap();
            let before = t.region_bytes().to_vec();
            assert_eq!(t.free(table, h), Err(AllocError::NotLive { idx: h.idx }));
            assert!(
                t.region_bytes() == before.as_slice(),
                "{table:?}: double free wrote"
            );
        }
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "region write outside a tick")]
    fn alloc_outside_a_tick_panics() {
        let mut t = Tables::new(caps(1)).unwrap();
        let _ = t.alloc(Table::Pipe);
    }

    // ---- task blocks in the region (slice 5b) ----

    fn tables_tc(runs: u32, task: u32) -> Tables {
        open(Caps {
            pipe: 1,
            dag: 1,
            run: runs,
            task,
        })
        .unwrap()
    }

    /// A new run with a block for `nodes` tasks: `(run, base)`.
    fn start(t: &mut Tables, nodes: usize) -> Result<(Handle, u32), TaskError> {
        let run = t.alloc(Table::Run).unwrap();
        t.start_tasks(run, nodes).map(|base| (run, base))
    }

    /// Every free-listed block of every class: `(class, start)`. Panics on a cycle.
    fn free_blocks(t: &Tables) -> Vec<(usize, u32)> {
        let cap = t.hdr().tables[Table::Task as usize].cap as usize;
        let mut out = Vec::new();
        for c in 0..BLOCK_CLASSES {
            let mut i = t.hdr().blocks.class_head[c];
            while i != NONE_U32 {
                assert!(out.len() <= cap, "class {c} free list has a cycle");
                out.push((c, i));
                i = row::<TaskRow>(t.bytes(Table::Task, i)).run;
            }
        }
        out
    }

    /// Block allocator state in the region agrees with itself and with the live runs.
    fn check_block_invariants(t: &Tables, live: &[Handle]) {
        let a = t.hdr().alloc[Table::Task as usize];
        let free = free_blocks(t);
        let mut spans: Vec<(u32, u32, bool)> = Vec::new(); // (start, end, is_free)
        for &(c, start) in &free {
            spans.push((start, start + class_rows(c), true));
        }
        let mut live_rows = 0;
        for &run in live {
            assert!(t.is_current(Table::Run, run));
            if let Some(base) = t.task_base(run.idx) {
                let rows = t.task_block_rows(run.idx);
                live_rows += rows;
                spans.push((base, base + rows, false));
            }
        }
        let free_rows: u32 = free.iter().map(|&(c, _)| class_rows(c)).sum();
        assert_eq!(a.live, live_rows, "live rows == sum over live runs");
        assert_eq!(
            a.hwm,
            free_rows + a.live + a.retired,
            "hwm == free + live + retired"
        );
        spans.sort();
        for w in spans.windows(2) {
            assert!(
                w[0].1 <= w[1].0,
                "blocks overlap: {:?} and {:?}",
                w[0],
                w[1]
            );
        }
        for &(_, end, _) in &spans {
            assert!(end <= a.hwm, "block ends above hwm");
        }
    }

    #[test]
    fn blocks_bump_and_do_not_overlap() {
        let mut t = tables_tc(4, 100);
        assert_eq!(start(&mut t, 3).unwrap().1, 0); // 4 rows
        assert_eq!(start(&mut t, 1).unwrap().1, 4); // 1 row
        assert_eq!(start(&mut t, 5).unwrap().1, 5); // 8 rows
        assert_eq!(t.hdr().alloc[Table::Task as usize].hwm, 13);
    }

    #[test]
    fn block_reuse_within_class_only() {
        let mut t = tables_tc(4, 100);
        let (x, xb) = start(&mut t, 4).unwrap();
        t.free_tasks(x).unwrap();
        assert_ne!(
            start(&mut t, 2).unwrap().1,
            xb,
            "class 1 must not take a class-2 block"
        );
        assert_eq!(
            start(&mut t, 3).unwrap().1,
            xb,
            "class 2 reuses the freed block"
        );
    }

    #[test]
    fn block_free_list_is_lifo_per_class() {
        let mut t = tables_tc(8, 100);
        let b: Vec<(Handle, u32)> = (0..3).map(|_| start(&mut t, 2).unwrap()).collect();
        t.free_tasks(b[0].0).unwrap();
        t.free_tasks(b[2].0).unwrap();
        assert_eq!(start(&mut t, 2).unwrap().1, b[2].1);
        assert_eq!(start(&mut t, 2).unwrap().1, b[0].1);
    }

    #[test]
    fn block_capacity_and_stranded() {
        let mut t = tables_tc(8, 6);
        start(&mut t, 4).unwrap();
        let e = TaskError::Block(BlockError::Capacity { cap: 6 });
        assert_eq!(start(&mut t, 4).unwrap_err(), e);
        let mut t = tables_tc(8, 4);
        let ones: Vec<(Handle, u32)> = (0..4).map(|_| start(&mut t, 1).unwrap()).collect();
        for &(run, _) in &ones {
            t.free_tasks(run).unwrap();
        }
        let e = TaskError::Block(BlockError::Stranded {
            need: 2,
            free_rows: 4,
        });
        assert_eq!(start(&mut t, 2).unwrap_err(), e);
        assert_eq!(start(&mut t, 1).unwrap().1, 3, "same class still reuses");
    }

    #[test]
    fn largest_run_fits_exactly() {
        let mut t = tables_tc(2, super::super::region::MAX_NODES_PER_RUN as u32);
        assert_eq!(
            start(&mut t, super::super::region::MAX_NODES_PER_RUN)
                .unwrap()
                .1,
            0
        );
        assert!(start(&mut t, 1).is_err());
    }

    #[test]
    fn retired_block_counts_rows_and_is_never_reused() {
        let mut t = tables_tc(4, 4);
        let (run, base) = start(&mut t, 2).unwrap();
        t.set_generation_of(Table::Task, base + 1, u32::MAX - 1);
        t.free_tasks(run).unwrap();
        let a = t.hdr().alloc[Table::Task as usize];
        assert_eq!((a.retired, a.live, a.hwm), (2, 0, 2), "retired counts rows");
        assert_eq!(
            t.hdr().blocks.class_head[1],
            NONE_U32,
            "retired block is not listed"
        );
        check_block_invariants(&t, &[run]);
        assert_eq!(start(&mut t, 2).unwrap().1, 2);
        assert!(start(&mut t, 2).is_err());
    }

    /// A free block's link can equal a live run's index; only the range check in
    /// `task_row_live` keeps that row from looking live.
    #[test]
    fn free_link_equal_to_a_live_run_is_not_live() {
        let mut t = tables_tc(4, 16);
        let (a, a_base) = start(&mut t, 1).unwrap(); // run idx 0, block 0
        let (b, b_base) = start(&mut t, 1).unwrap(); // run idx 1, block 1
        assert_eq!((a.idx, a_base, b_base), (0, 0, 1));
        t.free_tasks(a).unwrap(); // class 0 list: 0
        t.free_tasks(b).unwrap(); // class 0 list: 1 -> 0; row 1's link is 0 == a.idx
        t.start_tasks(a, 2).unwrap(); // run 0 live again, with a block elsewhere
        assert_eq!(row::<TaskRow>(t.bytes(Table::Task, 1)).run, a.idx);
        let h = Handle {
            idx: 1,
            generation: t.generation_of(Table::Task, 1),
        };
        assert!(
            !t.is_current(Table::Task, h),
            "free row with link == live run"
        );
        check_block_invariants(&t, &[a, b]);
    }

    /// Random start/free over runs, checking the region block state at every step.
    #[test]
    fn random_blocks_keep_region_state_consistent() {
        for seed in [1u64, 99, 0xdead_beef] {
            let mut t = tables_tc(64, 512);
            let mut live: Vec<Handle> = Vec::new();
            // Counted independently of the region, so a bug that moves rows between
            // "free" and "retired" can't cancel out in the conservation law.
            let mut retired_rows = 0u32;
            let mut s = seed;
            for _ in 0..1_500 {
                s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let r = (s >> 33) as usize;
                if r.is_multiple_of(3) && !live.is_empty() {
                    let run = live.swap_remove(r % live.len());
                    if r.is_multiple_of(7) {
                        // Exhaust one row so the block retires instead of being listed.
                        let base = t.task_base(run.idx).unwrap();
                        let rows = t.task_block_rows(run.idx);
                        t.set_generation_of(Table::Task, base + (r as u32 % rows), u32::MAX - 1);
                        retired_rows += rows;
                    }
                    t.free(Table::Run, run).unwrap(); // frees the block too
                    let a = t.hdr().alloc[Table::Task as usize];
                    assert_eq!(a.retired, retired_rows, "retired rows vs model");
                } else if live.len() < 64 {
                    let run = t.alloc(Table::Run).unwrap();
                    if t.start_tasks(run, 1 + r % 64).is_ok() {
                        live.push(run);
                    } else {
                        t.free(Table::Run, run).unwrap();
                    }
                }
                check_block_invariants(&t, &live);
            }
            assert!(retired_rows > 0, "seed {seed} never retired a block");
        }
    }

    /// Reopen with task blocks: live task handles resolve and every next block matches.
    #[test]
    fn reopen_from_bytes_continues_block_allocation() {
        let mut t = tables_tc(32, 256);
        let mut live: Vec<Handle> = Vec::new();
        let mut s = 7u64;
        for _ in 0..200 {
            s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let r = (s >> 33) as usize;
            if r.is_multiple_of(3) && !live.is_empty() {
                let run = live.swap_remove(r % live.len());
                t.free(Table::Run, run).unwrap();
            } else if live.len() < 16 {
                let run = t.alloc(Table::Run).unwrap();
                if t.start_tasks(run, 1 + r % 16).is_ok() {
                    live.push(run);
                } else {
                    t.free(Table::Run, run).unwrap();
                }
            }
        }
        let mut r = Tables::reopen_from_bytes(t.region_bytes()).unwrap();
        for &run in &live {
            let h = t.task_handle(run, 0).unwrap();
            assert_eq!(r.task_handle(run, 0), Some(h));
        }
        check_block_invariants(&r, &live);
        for nodes in [1usize, 3, 1, 9, 2, 16, 1] {
            let (a, b) = (start(&mut t, nodes), start(&mut r, nodes));
            assert_eq!(a, b, "next block for {nodes} nodes differs after reopen");
        }
    }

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
        let t = open(Caps {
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
        let t = open(caps).unwrap();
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
        let t = open(caps(4)).unwrap();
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
        let mut t = open(caps(4)).unwrap();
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
        let mut t = open(caps(4)).unwrap();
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

    /// Plan phase 1: random alloc/free against a model. Every live handle
    /// resolves, every freed handle stays stale (and can't be freed again), live
    /// slots are distinct, counts match, and a run's task block goes with it.
    /// Seeded xorshift instead of proptest: no new dependency, same cases every run.
    #[test]
    fn random_alloc_free_matches_a_model() {
        const CAP: u32 = 8;
        let kinds = [Table::Pipe, Table::Dag, Table::Run];
        for seed in 1..=32u64 {
            let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut rand = |n: u64| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % n
            };
            let mut t = open(Caps {
                pipe: CAP,
                dag: CAP,
                run: CAP,
                task: 64,
            })
            .unwrap();
            let mut live: [Vec<Handle>; 3] = Default::default();
            let mut stale: [Vec<Handle>; 3] = Default::default();
            // Runs with a task block: (run, first task handle).
            let mut blocks: Vec<(Handle, Handle)> = Vec::new();
            let mut old_tasks: Vec<Handle> = Vec::new();
            for step in 0..2_000 {
                let k = rand(3) as usize;
                let table = kinds[k];
                let ctx = format!("seed {seed} step {step} {table:?}");
                match rand(4) {
                    // Alloc (weighted a bit above free so tables fill up).
                    0 | 1 => {
                        let full = live[k].len() as u32 == CAP;
                        assert_eq!(t.can_alloc(table), !full, "{ctx}");
                        match t.alloc(table) {
                            Ok(h) => {
                                assert!(!full, "{ctx}: alloc past cap");
                                assert!(
                                    live[k].iter().all(|l| l.idx != h.idx),
                                    "{ctx}: slot handed out twice"
                                );
                                live[k].push(h);
                            }
                            Err(e) => assert!(full, "{ctx}: {e:?} with room"),
                        }
                    }
                    2 if !live[k].is_empty() => {
                        let h = live[k].swap_remove(rand(live[k].len() as u64) as usize);
                        t.free(table, h).unwrap();
                        stale[k].push(h);
                        // Only runs own blocks; a Dag handle can equal a run's by value.
                        if table == Table::Run
                            && let Some(i) = blocks.iter().position(|(r, _)| *r == h)
                        {
                            old_tasks.push(blocks.swap_remove(i).1);
                        }
                    }
                    // Give a live run without one a task block.
                    3 if table == Table::Run => {
                        let free_run = live[k]
                            .iter()
                            .copied()
                            .find(|r| blocks.iter().all(|(b, _)| b != r));
                        let nodes = 1 + rand(4) as usize;
                        if let Some(r) = free_run
                            && t.can_start_tasks(nodes)
                        {
                            t.start_tasks(r, nodes).unwrap();
                            let first = t.task_handle(r, 0).expect("first task");
                            blocks.push((r, first));
                        }
                    }
                    _ => {}
                }
                for (k, table) in kinds.iter().enumerate() {
                    for h in &live[k] {
                        assert!(t.is_current(*table, *h), "{ctx}: live {h:?} lost");
                        assert_eq!(t.handle_at(*table, h.idx), Some(*h), "{ctx}");
                    }
                    for h in &stale[k] {
                        assert!(!t.is_current(*table, *h), "{ctx}: freed {h:?} resolves");
                    }
                    assert_eq!(
                        t.hdr().alloc[*table as usize].live,
                        live[k].len() as u32,
                        "{ctx}: live count"
                    );
                }
                for (r, task) in &blocks {
                    assert!(t.is_current(Table::Task, *task), "{ctx}: task of {r:?}");
                }
                for task in &old_tasks {
                    assert!(
                        !t.is_current(Table::Task, *task),
                        "{ctx}: task outlived run"
                    );
                }
            }
            // Freed handles can't be freed again.
            for (k, table) in kinds.iter().enumerate() {
                for h in &stale[k] {
                    assert_eq!(
                        t.free(*table, *h),
                        Err(AllocError::NotLive { idx: h.idx }),
                        "seed {seed}"
                    );
                }
            }
        }
    }

    #[test]
    fn tables_do_not_share_slots() {
        let mut t = open(caps(2)).unwrap();
        let a = t.alloc(Table::Dag).unwrap();
        let b = t.alloc(Table::Pipe).unwrap();
        t.pipe_mut(b).unwrap().dag = 99;
        assert!(t.dag(a).is_some());
        t.free(Table::Dag, a).unwrap();
        assert_eq!(t.pipe(b).unwrap().dag, 99);
    }

    #[test]
    fn run_owns_its_task_block() {
        let mut t = open(caps(16)).unwrap();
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
        let mut t = open(caps(16)).unwrap();
        let run = t.alloc(Table::Run).unwrap();
        t.start_tasks(run, 2).unwrap();
        let h = t.task_handle(run, 1).unwrap();
        t.task_mut(h).unwrap().retries_used = 7;
        t.free_tasks(run).unwrap();
        assert!(t.task(h).is_none());
        let r = row::<RunRow>(t.bytes(Table::Run, run.idx));
        assert_eq!(
            (r.task_base, r.task_class),
            (NONE_U32, 0),
            "free_tasks resets both"
        );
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
        let mut t = open(Caps {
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
        let mut t = open(Caps {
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
        let mut t = open(caps(1)).unwrap();
        t.alloc(Table::Run).unwrap();
        assert_eq!(t.alloc(Table::Run), Err(AllocError::Capacity { cap: 1 }));
    }

    #[test]
    fn reused_rows_start_clean() {
        let mut t = open(caps(1)).unwrap();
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
        let mut t = open(caps(2)).unwrap();
        let h = t.alloc(Table::Pipe).unwrap();
        t.pipe_mut(h).unwrap().set_generation(u32::MAX);
        let h = Handle {
            idx: h.idx,
            generation: u32::MAX,
        };
        t.free(Table::Pipe, h).unwrap();
        assert!(t.pipe(h).is_none(), "retired handle must not resolve");
        // Retiring moves the counters differently from freeing: nothing goes on the list.
        let a = t.hdr().alloc[Table::Pipe as usize];
        assert_eq!((a.retired, a.live, a.free_head), (1, 0, NONE_U32));
        check_alloc_invariants(&t, Table::Pipe, &[]);
        let r = Tables::reopen_from_bytes(t.region_bytes()).unwrap();
        assert_eq!(
            r.hdr().alloc[Table::Pipe as usize],
            a,
            "retire survives reopen"
        );
        check_alloc_invariants(&r, Table::Pipe, &[]);
        assert!(
            r.pipe(h).is_none(),
            "retired handle must not resolve after reopen"
        );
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
        let mut t = open(caps(2)).unwrap();
        let h = t.alloc(Table::Run).unwrap();
        t.ctx_mut(h).unwrap().params_blob = 5;
        assert_eq!(t.ctx(h).unwrap().params_blob, 5);
        t.free(Table::Run, h).unwrap();
        assert!(t.ctx(h).is_none());
    }

    #[test]
    fn handles_never_resolve_after_free_random() {
        let mut t = open(caps(16)).unwrap();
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
