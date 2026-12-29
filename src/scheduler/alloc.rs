//! Allocation errors for region tables.
//!
//! Slot allocation itself (bump + LIFO free list, design/09 §Hot region, "Allocation")
//! lives in `tables.rs` and keeps all of its state in the region: `free_head`, `hwm`,
//! `live` and `retired` in chunk 0's `AllocState[t]`, and per slot an `occupied` byte plus
//! a free-list link in the row. Generations live in the rows too; freeing bumps them.
//! Hitting the cap is an error, never a realloc.

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AllocError {
    #[error("table full ({cap} rows)")]
    Capacity { cap: u32 },
    #[error("slot {idx} is not allocated")]
    NotLive { idx: u32 },
}
