//! Task-block size classes (design/09 §Hot region, "Allocation"; Phase 1 slice 3).
//! The allocator itself lives in `tables.rs` and keeps its state in the region (slice 5b).
//!
//! A run's task rows are one contiguous block, allocated when the run starts. Blocks come
//! in 13 power-of-two size classes (1, 2, 4, ..., 4096 rows). Each class has its own LIFO
//! free list; new blocks bump from the start of the task table. Blocks are never split or
//! merged, so a freed block is only reused by a run of the same class.
//!
//! **Known limit (fragmentation):** because blocks never split or merge, freed blocks of
//! one class cannot serve another. A table whose space is all parked in, say, freed
//! 1-row blocks fails every 2-row run even though rows are free. That failure is reported
//! as `Stranded`, not `Capacity`, so the operator sees the cause. Sizing the task table
//! with headroom avoids it; compaction would need moving live rows and is out of scope.

use super::region::{BLOCK_CLASSES, MAX_NODES_PER_RUN};

/// Number of size classes: 2^0 ..= 2^12.
pub const CLASSES: usize = 13;
const _: () = assert!(1 << (CLASSES - 1) == MAX_NODES_PER_RUN);
const _: () = assert!(CLASSES == BLOCK_CLASSES);

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum BlockError {
    #[error("a run needs at least one node")]
    Empty,
    #[error("{nodes} nodes is over the 4096-node limit")]
    TooBig { nodes: usize },
    #[error("task table full ({cap} rows)")]
    Capacity { cap: u32 },
    #[error(
        "no room for a {need}-row block: {free_rows} rows are free but held by other size classes (no split/merge)"
    )]
    Stranded { need: u32, free_rows: u32 },
    #[error("no block starts at row {start}")]
    NotLive { start: u32 },
}

/// Size class for a run of `nodes` tasks: the smallest `c` with `2^c >= nodes`.
pub fn class_of(nodes: usize) -> Result<usize, BlockError> {
    match nodes {
        0 => Err(BlockError::Empty),
        n if n > MAX_NODES_PER_RUN => Err(BlockError::TooBig { nodes: n }),
        n => Ok(n.next_power_of_two().trailing_zeros() as usize),
    }
}

/// Rows in a block of class `c`.
pub const fn class_rows(c: usize) -> u32 {
    1 << c
}

/// A run's block of task rows: `start .. start + class_rows(class)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Block {
    pub start: u32,
    pub class: u8,
}

impl Block {
    pub fn rows(&self) -> u32 {
        class_rows(self.class as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn class_boundaries() {
        assert_eq!(class_of(0), Err(BlockError::Empty));
        assert_eq!(class_of(1), Ok(0));
        assert_eq!(class_of(2), Ok(1));
        assert_eq!(class_of(3), Ok(2));
        assert_eq!(class_of(4), Ok(2));
        assert_eq!(class_of(5), Ok(3));
        assert_eq!(class_of(2048), Ok(11));
        assert_eq!(class_of(2049), Ok(12));
        assert_eq!(class_of(4096), Ok(12));
        assert_eq!(class_of(4097), Err(BlockError::TooBig { nodes: 4097 }));
        for c in 0..CLASSES {
            let n = class_rows(c) as usize;
            assert_eq!(class_of(n), Ok(c), "exact power {n}");
            if n > 2 {
                assert_eq!(class_of(n - 1), Ok(c), "{n} - 1");
            }
            if c + 1 < CLASSES {
                assert_eq!(class_of(n + 1), Ok(c + 1), "{n} + 1");
            }
        }
    }
}
