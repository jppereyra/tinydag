//! Hot region rows (design chapter 9, Phase 1, slice 1).
//!
//! Every mutable piece of scheduler state lives in fixed-size, 64-byte,
//! pointer-free rows. Rows reference each other by `u32` index plus `u32`
//! generation; `NONE_U32` / `NONE_U16` mark an empty reference. This slice defines only the
//! row layouts and the checks that pin them. Mapping, accessors and
//! allocation come in later slices.
//!
//! Chunk 0 (slice 4a) is the region's header: a 64-byte `StaticHeader`, eight
//! `TableDesc`s, one cache line each for the loop, persist and cold sequence numbers,
//! eight `AllocState`s, then the per-chunk `epoch[]` / `prev_epoch[]` arrays. Like the
//! rows, its layout is folded into `LAYOUT_HASH`. Nothing writes it yet.
#![forbid(unsafe_code)]

use std::mem::{offset_of, size_of};

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

/// Sentinel rule: every index field uses the all-ones value of its own width
/// as "none". Empty `u32` index / reference.
pub const NONE_U32: u32 = u32::MAX;

/// Empty `u16` node index (e.g. `RunRow::failed_node` when nothing failed).
pub const NONE_U16: u16 = u16::MAX;

/// Largest task block a run may have (13 power-of-two size classes).
pub const MAX_NODES_PER_RUN: usize = 4096;

// `NONE_U16` is only safe while no real node index can reach `u16::MAX`.
const _: () = assert!(MAX_NODES_PER_RUN <= u16::MAX as usize);

/// Every row is exactly one cache line.
pub const ROW_SIZE: usize = 64;

/// Bump this whenever a row layout changes on purpose, together with
/// `PINNED_LAYOUT_HASH` in the tests.
pub const LAYOUT_VERSION: u32 = 5;

macro_rules! u8_enum {
    ($(#[$m:meta])* $name:ident { $($variant:ident = $val:expr),* $(,)? }) => {
        $(#[$m])*
        #[repr(transparent)]
        #[derive(
            Clone, Copy, Debug, PartialEq, Eq, Default, FromBytes, IntoBytes, KnownLayout, Immutable,
        )]
        pub struct $name(pub u8);

        impl $name {
            $(pub const $variant: Self = Self($val);)*
        }
    };
}

u8_enum!(
    /// Pipeline lifecycle.
    Lifecycle { ACTIVE = 0, PAUSED = 1, RETIRED = 2 }
);
u8_enum!(
    /// What started a run.
    Trigger { MANUAL = 0, CRON = 1, UPSTREAM = 2 }
);
u8_enum!(
    /// What a pipeline does when a run is due while another is active.
    Overlap { QUEUE = 0, SKIP = 1, ALLOW = 2 }
);
u8_enum!(
    /// Run state. Only queued, running and stopping runs hold a row. A stopping run
    /// (`FAILING` / `CANCELLING`) has its outcome fixed by the event that started the
    /// stop, and only drains its in-flight tasks.
    RunState { QUEUED = 0, RUNNING = 1, FAILING = 2, CANCELLING = 3 }
);
u8_enum!(
    /// Task state.
    TaskState { PENDING = 0, READY = 1, DISPATCHED = 2, RUNNING = 3, DONE = 4, FAILED = 5, UNKNOWN = 6, SKIPPED = 7, CANCELLING = 8, CANCELLED = 9, RETRY_WAIT = 10, TIMING_OUT = 11 }
);

/// Task row flag bits.
pub mod task_flags {
    pub const IN_RING: u8 = 1 << 0;
    pub const HELD: u8 = 1 << 1;
    pub const RESTORED: u8 = 1 << 2;
}

/// One per `dag_id`.
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct PipelineRow {
    pub next_due_ms: u64,
    pub last_fire_ms: u64,
    pub dag: u32,
    generation: u32,
    pub q_head: u32,
    pub q_tail: u32,
    pub next: u32,
    pub active: u32,
    pub queued: u32,
    pub max_active: u32,
    pub max_queued: u32,
    pub overlap: Overlap,
    pub trigger: Trigger,
    pub lifecycle: Lifecycle,
    /// 1 while the slot is allocated, 0 while it is on the free list.
    pub occupied: u8,
    pub _pad: [u8; 8],
}

/// One per live DAG `version_hash`.
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct DagSlot {
    pub hash: [u8; 32],
    pub refs: u32,
    generation: u32,
    pub pipeline: u32,
    pub n_nodes: u32,
    pub class: u8,
    /// 1 while the slot is allocated, 0 while it is on the free list.
    pub occupied: u8,
    pub _pad: [u8; 14],
}

/// One per queued or running run.
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct RunRow {
    pub queued_ms: u64,
    pub started_ms: u64,
    pub run_id: [u8; 16],
    pub pipeline: u32,
    pub dag: u32,
    pub task_base: u32,
    generation: u32,
    pub next: u32,
    /// Node counts fit in `u16`: DAGs are capped at 4096 nodes.
    pub remaining: u16,
    pub live: u16,
    /// `NONE_U16` when no node has failed.
    pub failed_node: u16,
    pub state: RunState,
    pub trigger: Trigger,
    /// 1 while the slot is allocated, 0 while it is on the free list.
    pub occupied: u8,
    /// Size class of the run's task block (meaningful while `task_base != NONE`).
    pub task_class: u8,
    pub _pad: [u8; 2],
}

/// Parallel to `RunRow`, same index.
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct RunCtxRow {
    pub scheduled_ms: u64,
    pub upstream_run_id: [u8; 16],
    pub upstream_pipeline: u32,
    pub params_blob: u32,
    pub _pad: [u8; 32],
}

/// One per (run, node); a run's tasks are one contiguous block.
///
/// A row's generation can be read from anywhere:
///
/// ```
/// use zerocopy::FromZeros;
/// let r = tinydag::scheduler::region::TaskRow::new_zeroed();
/// assert_eq!(r.generation(), 0);
/// ```
///
/// but only the tables can change it. This must not compile outside the crate:
///
/// ```compile_fail
/// use zerocopy::FromZeros;
/// let mut r = tinydag::scheduler::region::TaskRow::new_zeroed();
/// r.set_generation(1);
/// ```
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct TaskRow {
    pub dispatched_ms: u64,
    pub deadline_ms: u64,
    /// `boot48 << 16 | n16`.
    pub attempt: u64,
    pub ready_seq: u64,
    pub grace_ms: u32,
    pub run: u32,
    generation: u32,
    pub session_nonce: u32,
    /// Dispatch-to-start gap; `u32` ms caps it at ~49 days, beyond any timeout.
    pub started_delta_ms: u32,
    /// Wraps at `u32::MAX`; compare with wrapping arithmetic, never `<`.
    pub applied_seq: u32,
    pub deps_left: u16,
    pub node: u16,
    pub state: TaskState,
    pub error: u8,
    pub flags: u8,
    pub retries_used: u8,
}

const _: () = {
    assert!(size_of::<PipelineRow>() == ROW_SIZE);
    assert!(size_of::<DagSlot>() == ROW_SIZE);
    assert!(size_of::<RunRow>() == ROW_SIZE);
    assert!(size_of::<RunCtxRow>() == ROW_SIZE);
    assert!(size_of::<TaskRow>() == ROW_SIZE);
    assert!(offset_of!(PipelineRow, dag) == 16);
    assert!(offset_of!(PipelineRow, overlap) == 52);
    assert!(offset_of!(DagSlot, refs) == 32);
    assert!(offset_of!(RunRow, pipeline) == 32);
    assert!(offset_of!(RunRow, remaining) == 52);
    assert!(offset_of!(RunCtxRow, upstream_pipeline) == 24);
    assert!(offset_of!(TaskRow, grace_ms) == 32);
    assert!(offset_of!(TaskRow, deps_left) == 56);
    assert!(offset_of!(TaskRow, state) == 60);
};

macro_rules! generation_accessors {
    ($($t:ty),*) => {$(
        impl $t {
            /// Occupancy generation. Only the tables bump it, so it is read-only outside.
            pub fn generation(&self) -> u32 {
                self.generation
            }

            pub(crate) fn set_generation(&mut self, g: u32) {
                self.generation = g;
            }
        }
    )*};
}
generation_accessors!(PipelineRow, DagSlot, RunRow, TaskRow);

/// Identifies a tinydag region (`StaticHeader::magic`).
pub const MAGIC: [u8; 8] = *b"TINYDAG\0";

/// Bumped when the meaning of chunk 0 changes without its layout changing.
pub const ABI: u32 = 1;

/// Table descriptor slots in chunk 0 (five used today, three spare).
pub const TABLE_SLOTS: usize = 8;

/// Fixed identity of a region. Written once at creation, never changed.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct StaticHeader {
    pub magic: [u8; 8],
    pub layout_version: u32,
    pub abi: u32,
    pub layout_hash: u64,
    pub boot: u64,
    pub total_len: u64,
    pub chunk_size: u32,
    pub n_chunks: u32,
    pub _pad: [u8; 16],
}

impl StaticHeader {
    pub const fn new(boot: u64, total_len: u64, chunk_size: u32, n_chunks: u32) -> Self {
        Self {
            magic: MAGIC,
            layout_version: LAYOUT_VERSION,
            abi: ABI,
            layout_hash: LAYOUT_HASH,
            boot,
            total_len,
            chunk_size,
            n_chunks,
            _pad: [0; 16],
        }
    }
}

/// Where one table lives in the region.
#[repr(C)]
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, FromBytes, IntoBytes, KnownLayout, Immutable,
)]
pub struct TableDesc {
    pub offset: u64,
    pub cap: u32,
    pub row_size: u32,
}

/// Written by the loop every tick: `seq` odd while a tick is open, even between ticks.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct LoopLine {
    pub seq: u64,
    pub now_ms: u64,
    pub gap_granted: u64,
    pub _pad: [u8; 40],
}

/// Written by the persist side (Phase B sidecar).
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct PersistLine {
    pub durable_seq: u64,
    pub reader_wants_gap: u64,
    pub _pad: [u8; 48],
}

/// Written by the cold writer.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct ColdLine {
    pub cold_durable_seq: u64,
    pub _pad: [u8; 56],
}

/// Task-block size classes (1, 2, 4, ..., 4096 rows).
pub const BLOCK_CLASSES: usize = 13;

/// Heads of the per-class free lists of task blocks (`NONE_U32` = empty). A free block
/// links to the next one through its first row; the block counters live in
/// `AllocState[Task]`.
#[repr(C, align(64))]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct BlockLine {
    pub class_head: [u32; BLOCK_CLASSES],
    pub _pad: [u8; 12],
}

/// Allocator state of one table, so a snapshot can restore free lists.
#[repr(C)]
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, FromBytes, IntoBytes, KnownLayout, Immutable,
)]
pub struct AllocState {
    pub free_head: u32,
    pub hwm: u32,
    pub live: u32,
    /// Slots taken out of service for good (generation exhausted).
    pub retired: u32,
}

/// The fixed part of chunk 0. `epoch[n_chunks]` and `prev_epoch[n_chunks]` (`u64` each)
/// follow at `EPOCHS_OFFSET`. Its own member offsets are pinned by the const asserts
/// below, not by `LAYOUT_HASH`; the hash covers each member struct's fields.
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct Chunk0 {
    pub header: StaticHeader,
    pub tables: [TableDesc; TABLE_SLOTS],
    pub loop_line: LoopLine,
    pub persist_line: PersistLine,
    pub cold_line: ColdLine,
    pub alloc: [AllocState; TABLE_SLOTS],
    pub blocks: BlockLine,
}

/// Byte offset of `epoch[0]` in chunk 0.
pub const EPOCHS_OFFSET: usize = size_of::<Chunk0>();

/// Bytes chunk 0 needs for `n_chunks` chunks, rounded up to a cache line.
pub const fn chunk0_len(n_chunks: usize) -> usize {
    (EPOCHS_OFFSET + 2 * size_of::<u64>() * n_chunks).div_ceil(ROW_SIZE) * ROW_SIZE
}

const _: () = {
    assert!(size_of::<StaticHeader>() == 64);
    assert!(size_of::<TableDesc>() == 16);
    // Size, not just alignment: a field added later must not spill onto a second line.
    assert!(size_of::<LoopLine>() == 64 && std::mem::align_of::<LoopLine>() == 64);
    assert!(size_of::<PersistLine>() == 64 && std::mem::align_of::<PersistLine>() == 64);
    assert!(size_of::<ColdLine>() == 64 && std::mem::align_of::<ColdLine>() == 64);
    assert!(size_of::<AllocState>() == 16);
    assert!(offset_of!(Chunk0, tables) == 64);
    assert!(offset_of!(Chunk0, loop_line) == 192);
    assert!(offset_of!(Chunk0, persist_line) == 256);
    assert!(offset_of!(Chunk0, cold_line) == 320);
    assert!(offset_of!(Chunk0, alloc) == 384);
    assert!(size_of::<BlockLine>() == 64 && std::mem::align_of::<BlockLine>() == 64);
    assert!(offset_of!(Chunk0, blocks) == 512);
    assert!(size_of::<Chunk0>() == 576);
    assert!(EPOCHS_OFFSET >= size_of::<Chunk0>() && EPOCHS_OFFSET.is_multiple_of(64));
};

/// `(row.field, offset, size)` for every field of every row.
macro_rules! fields {
    ($row:ident: $($f:ident: $t:ty),* $(,)?) => {
        [$((concat!(stringify!($row), ".", stringify!($f)), offset_of!($row, $f), size_of::<$t>())),*]
    };
}

const PIPELINE_FIELDS: [(&str, usize, usize); 16] = fields!(PipelineRow:
    next_due_ms: u64, last_fire_ms: u64, dag: u32, generation: u32, q_head: u32, q_tail: u32,
    next: u32, active: u32, queued: u32, max_active: u32, max_queued: u32,
    overlap: Overlap, trigger: Trigger, lifecycle: Lifecycle, occupied: u8, _pad: [u8; 8]);
const DAG_FIELDS: [(&str, usize, usize); 8] = fields!(DagSlot:
    hash: [u8; 32], refs: u32, generation: u32, pipeline: u32, n_nodes: u32, class: u8, occupied: u8,
    _pad: [u8; 14]);
const RUN_FIELDS: [(&str, usize, usize); 16] = fields!(RunRow:
    queued_ms: u64, started_ms: u64, run_id: [u8; 16], pipeline: u32, dag: u32,
    task_base: u32, generation: u32, next: u32, remaining: u16, live: u16, failed_node: u16,
    state: RunState, trigger: Trigger, occupied: u8, task_class: u8,
    _pad: [u8; 2]);
const CTX_FIELDS: [(&str, usize, usize); 5] = fields!(RunCtxRow:
    scheduled_ms: u64, upstream_run_id: [u8; 16], upstream_pipeline: u32, params_blob: u32,
    _pad: [u8; 32]);
const TASK_FIELDS: [(&str, usize, usize); 16] = fields!(TaskRow:
    dispatched_ms: u64, deadline_ms: u64, attempt: u64, ready_seq: u64, grace_ms: u32,
    run: u32, generation: u32, session_nonce: u32, started_delta_ms: u32, applied_seq: u32,
    deps_left: u16, node: u16, state: TaskState, error: u8, flags: u8, retries_used: u8);

const HEADER_FIELDS: [(&str, usize, usize); 9] = fields!(StaticHeader:
    magic: [u8; 8], layout_version: u32, abi: u32, layout_hash: u64, boot: u64, total_len: u64,
    chunk_size: u32, n_chunks: u32, _pad: [u8; 16]);
const TABLE_DESC_FIELDS: [(&str, usize, usize); 3] = fields!(TableDesc:
    offset: u64, cap: u32, row_size: u32);
const LOOP_FIELDS: [(&str, usize, usize); 4] = fields!(LoopLine:
    seq: u64, now_ms: u64, gap_granted: u64, _pad: [u8; 40]);
const PERSIST_FIELDS: [(&str, usize, usize); 3] = fields!(PersistLine:
    durable_seq: u64, reader_wants_gap: u64, _pad: [u8; 48]);
const COLD_FIELDS: [(&str, usize, usize); 2] = fields!(ColdLine:
    cold_durable_seq: u64, _pad: [u8; 56]);
const ALLOC_STATE_FIELDS: [(&str, usize, usize); 4] = fields!(AllocState:
    free_head: u32, hwm: u32, live: u32, retired: u32);
const BLOCK_LINE_FIELDS: [(&str, usize, usize); 2] = fields!(BlockLine:
    class_head: [u32; BLOCK_CLASSES], _pad: [u8; 12]);

/// `epoch[]` then `prev_epoch[]`, one `u64` per chunk each. Sizes are per element (the
/// arrays scale with `n_chunks`), and both start from `EPOCHS_OFFSET`, so the
/// arrangement (two whole arrays, `prev_epoch` after `epoch`) is pinned through the names.
const EPOCH_FIELDS: [(&str, usize, usize); 2] = [
    ("Chunk0.epoch[0..n_chunks]", EPOCHS_OFFSET, size_of::<u64>()),
    (
        "Chunk0.prev_epoch[n_chunks..2*n_chunks]",
        EPOCHS_OFFSET,
        size_of::<u64>(),
    ),
];

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

const fn fnv_bytes(mut h: u64, bytes: &[u8]) -> u64 {
    let mut i = 0;
    while i < bytes.len() {
        h ^= bytes[i] as u64;
        h = h.wrapping_mul(FNV_PRIME);
        i += 1;
    }
    h
}

const fn fnv_fields(mut h: u64, fields: &[(&str, usize, usize)]) -> u64 {
    let mut i = 0;
    while i < fields.len() {
        let (name, offset, size) = fields[i];
        h = fnv_bytes(h, name.as_bytes());
        h = fnv_bytes(h, &(offset as u32).to_le_bytes());
        h = fnv_bytes(h, &(size as u32).to_le_bytes());
        i += 1;
    }
    h
}

/// FNV-1a over every row and chunk 0 field's name, offset and size, in declaration order.
/// Any layout change moves this value; `layout_hash_is_pinned` then fails.
pub const LAYOUT_HASH: u64 = {
    let mut h = FNV_OFFSET;
    h = fnv_fields(h, &PIPELINE_FIELDS);
    h = fnv_fields(h, &DAG_FIELDS);
    h = fnv_fields(h, &RUN_FIELDS);
    h = fnv_fields(h, &CTX_FIELDS);
    h = fnv_fields(h, &TASK_FIELDS);
    h = fnv_fields(h, &HEADER_FIELDS);
    h = fnv_fields(h, &TABLE_DESC_FIELDS);
    h = fnv_fields(h, &LOOP_FIELDS);
    h = fnv_fields(h, &PERSIST_FIELDS);
    h = fnv_fields(h, &COLD_FIELDS);
    h = fnv_fields(h, &ALLOC_STATE_FIELDS);
    h = fnv_fields(h, &BLOCK_LINE_FIELDS);
    fnv_fields(h, &EPOCH_FIELDS)
};

#[cfg(test)]
mod tests {
    use super::*;

    /// If this fails you changed a row layout. That is allowed only on
    /// purpose: bump `LAYOUT_VERSION`, update this value, and say why in the
    /// PR. Snapshots written with the old layout will be refused on restore.
    const PINNED_LAYOUT_HASH: u64 = 0xf4f8_ba67_34fc_80e2;

    #[test]
    fn layout_hash_is_pinned() {
        assert_eq!(
            LAYOUT_HASH, PINNED_LAYOUT_HASH,
            "row layout changed: LAYOUT_HASH = {LAYOUT_HASH:#018x}"
        );
    }

    #[test]
    fn layout_hash_catches_a_change() {
        let base = fnv_fields(FNV_OFFSET, &TASK_FIELDS);
        let mut swapped = TASK_FIELDS;
        swapped.swap(0, 1);
        assert_ne!(fnv_fields(FNV_OFFSET, &swapped), base, "reordered fields");
        let mut resized = TASK_FIELDS;
        resized[4].2 += 1;
        assert_ne!(fnv_fields(FNV_OFFSET, &resized), base, "resized field");
        let mut renamed = TASK_FIELDS;
        renamed[0].0 = "TaskRow.dispatched_at";
        assert_ne!(fnv_fields(FNV_OFFSET, &renamed), base, "renamed field");
    }

    fn covers(fields: &[(&str, usize, usize)], len: usize) {
        let mut end = 0;
        for &(name, offset, size) in fields {
            assert_eq!(
                offset, end,
                "{name} does not follow the previous field (padding?)"
            );
            end = offset + size;
        }
        assert_eq!(end, len, "fields do not cover the whole struct");
    }

    #[test]
    fn chunk0_field_tables_cover_each_struct() {
        covers(&HEADER_FIELDS, 64);
        covers(&TABLE_DESC_FIELDS, 16);
        covers(&LOOP_FIELDS, 64);
        covers(&PERSIST_FIELDS, 64);
        covers(&COLD_FIELDS, 64);
        covers(&ALLOC_STATE_FIELDS, 16);
    }

    #[test]
    fn static_header_round_trips() {
        let h = StaticHeader::new(7, 1 << 20, 64 * 1024, 16);
        let back = StaticHeader::read_from_bytes(h.as_bytes()).unwrap();
        assert_eq!(back, h);
        assert_eq!(back.magic, MAGIC);
        assert_eq!(back.layout_version, LAYOUT_VERSION);
        assert_eq!(back.layout_hash, LAYOUT_HASH);
        assert_eq!(back.n_chunks, 16);
    }

    #[test]
    fn chunk0_len_fits_both_epoch_arrays() {
        // Derived from EPOCHS_OFFSET so a new chunk 0 line doesn't break this test.
        assert_eq!(chunk0_len(0), EPOCHS_OFFSET);
        assert_eq!(chunk0_len(1), EPOCHS_OFFSET + 64);
        assert_eq!(chunk0_len(4), EPOCHS_OFFSET + 64);
        assert_eq!(chunk0_len(5), EPOCHS_OFFSET + 128);
        for n in 0..100 {
            assert!(chunk0_len(n) >= EPOCHS_OFFSET + 16 * n);
            assert_eq!(chunk0_len(n) % ROW_SIZE, 0);
        }
    }

    fn covers_row(fields: &[(&str, usize, usize)]) {
        let mut end = 0;
        for &(name, offset, size) in fields {
            assert_eq!(
                offset, end,
                "{name} does not follow the previous field (padding?)"
            );
            end = offset + size;
        }
        assert_eq!(end, ROW_SIZE, "fields do not cover the whole row");
    }

    #[test]
    fn field_tables_cover_each_row_without_gaps() {
        covers_row(&PIPELINE_FIELDS);
        covers_row(&DAG_FIELDS);
        covers_row(&RUN_FIELDS);
        covers_row(&CTX_FIELDS);
        covers_row(&TASK_FIELDS);
    }

    #[test]
    fn zeroed_rows_round_trip_through_bytes() {
        let bytes = [0u8; ROW_SIZE];
        let task = TaskRow::read_from_bytes(&bytes).unwrap();
        assert_eq!(task.as_bytes(), &bytes);
        assert_eq!(task.state, TaskState::PENDING);
    }

    #[test]
    fn none_u16_is_never_a_real_node() {
        assert!((MAX_NODES_PER_RUN - 1) < NONE_U16 as usize);
    }
}
