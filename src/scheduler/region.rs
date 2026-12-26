//! Hot region rows (design chapter 9, Phase 1, slice 1).
//!
//! Every mutable piece of scheduler state lives in fixed-size, 64-byte,
//! pointer-free rows. Rows reference each other by `u32` index plus `u32`
//! generation; `NONE_U32` / `NONE_U16` mark an empty reference. This slice defines only the
//! row layouts and the checks that pin them. Mapping, accessors and
//! allocation come in later slices.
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
pub const LAYOUT_VERSION: u32 = 1;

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
    /// Run state. Only queued and running runs hold a row.
    RunState { QUEUED = 0, RUNNING = 1 }
);
u8_enum!(
    /// Task state.
    TaskState { PENDING = 0, READY = 1, DISPATCHED = 2, RUNNING = 3, DONE = 4, FAILED = 5, UNKNOWN = 6 }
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
    pub generation: u32,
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
    pub _pad: [u8; 9],
}

/// One per live DAG `version_hash`.
#[repr(C)]
#[derive(Clone, Copy, Debug, FromBytes, IntoBytes, KnownLayout, Immutable)]
pub struct DagSlot {
    pub hash: [u8; 32],
    pub refs: u32,
    pub generation: u32,
    pub pipeline: u32,
    pub n_nodes: u32,
    pub class: u8,
    pub _pad: [u8; 15],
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
    pub generation: u32,
    pub next: u32,
    /// Node counts fit in `u16`: DAGs are capped at 4096 nodes.
    pub remaining: u16,
    pub live: u16,
    /// `NONE_U16` when no node has failed.
    pub failed_node: u16,
    pub state: RunState,
    pub trigger: Trigger,
    pub _pad: [u8; 4],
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
    pub generation: u32,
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

/// `(row.field, offset, size)` for every field of every row.
macro_rules! fields {
    ($row:ident: $($f:ident: $t:ty),* $(,)?) => {
        [$((concat!(stringify!($row), ".", stringify!($f)), offset_of!($row, $f), size_of::<$t>())),*]
    };
}

const PIPELINE_FIELDS: [(&str, usize, usize); 15] = fields!(PipelineRow:
    next_due_ms: u64, last_fire_ms: u64, dag: u32, generation: u32, q_head: u32, q_tail: u32,
    next: u32, active: u32, queued: u32, max_active: u32, max_queued: u32,
    overlap: Overlap, trigger: Trigger, lifecycle: Lifecycle, _pad: [u8; 9]);
const DAG_FIELDS: [(&str, usize, usize); 7] = fields!(DagSlot:
    hash: [u8; 32], refs: u32, generation: u32, pipeline: u32, n_nodes: u32, class: u8, _pad: [u8; 15]);
const RUN_FIELDS: [(&str, usize, usize); 14] = fields!(RunRow:
    queued_ms: u64, started_ms: u64, run_id: [u8; 16], pipeline: u32, dag: u32,
    task_base: u32, generation: u32, next: u32, remaining: u16, live: u16, failed_node: u16,
    state: RunState, trigger: Trigger, _pad: [u8; 4]);
const CTX_FIELDS: [(&str, usize, usize); 5] = fields!(RunCtxRow:
    scheduled_ms: u64, upstream_run_id: [u8; 16], upstream_pipeline: u32, params_blob: u32,
    _pad: [u8; 32]);
const TASK_FIELDS: [(&str, usize, usize); 16] = fields!(TaskRow:
    dispatched_ms: u64, deadline_ms: u64, attempt: u64, ready_seq: u64, grace_ms: u32,
    run: u32, generation: u32, session_nonce: u32, started_delta_ms: u32, applied_seq: u32,
    deps_left: u16, node: u16, state: TaskState, error: u8, flags: u8, retries_used: u8);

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

/// FNV-1a over every row field's name, offset and size, in declaration order.
/// Any layout change moves this value; `layout_hash_is_pinned` then fails.
pub const LAYOUT_HASH: u64 = {
    let mut h = FNV_OFFSET;
    h = fnv_fields(h, &PIPELINE_FIELDS);
    h = fnv_fields(h, &DAG_FIELDS);
    h = fnv_fields(h, &RUN_FIELDS);
    h = fnv_fields(h, &CTX_FIELDS);
    fnv_fields(h, &TASK_FIELDS)
};

#[cfg(test)]
mod tests {
    use super::*;

    /// If this fails you changed a row layout. That is allowed only on
    /// purpose: bump `LAYOUT_VERSION`, update this value, and say why in the
    /// PR. Snapshots written with the old layout will be refused on restore.
    const PINNED_LAYOUT_HASH: u64 = 0xbb39_06d0_d492_6132;

    #[test]
    fn layout_hash_is_pinned() {
        assert_eq!(
            LAYOUT_HASH, PINNED_LAYOUT_HASH,
            "row layout changed: LAYOUT_HASH = {LAYOUT_HASH:#018x}"
        );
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
