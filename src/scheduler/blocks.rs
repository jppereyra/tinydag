//! Task-block size classes (design/09 §Hot region, "Allocation"; Phase 1 slice 3).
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

use std::collections::HashMap;

use super::region::MAX_NODES_PER_RUN;

/// Number of size classes: 2^0 ..= 2^12.
pub const CLASSES: usize = 13;
const _: () = assert!(1 << (CLASSES - 1) == MAX_NODES_PER_RUN);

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

#[derive(Debug)]
pub struct BlockAlloc {
    cap: u32,
    hwm: u32,
    free: [Vec<u32>; CLASSES],
    /// Live blocks by start row, with their class.
    live: HashMap<u32, u8>,
    /// Rows sitting in free lists, all classes.
    free_rows: u32,
}

impl BlockAlloc {
    pub fn new(cap: u32) -> Self {
        Self {
            cap,
            hwm: 0,
            free: Default::default(),
            live: HashMap::new(),
            free_rows: 0,
        }
    }

    pub fn cap(&self) -> u32 {
        self.cap
    }

    pub fn hwm(&self) -> u32 {
        self.hwm
    }

    pub fn alloc(&mut self, nodes: usize) -> Result<Block, BlockError> {
        let class = class_of(nodes)?;
        let start = match self.free[class].pop() {
            Some(start) => {
                self.free_rows -= class_rows(class);
                start
            }
            None => {
                let rows = class_rows(class);
                if self.cap - self.hwm < rows {
                    return Err(if self.free_rows + (self.cap - self.hwm) >= rows {
                        BlockError::Stranded {
                            need: rows,
                            free_rows: self.free_rows,
                        }
                    } else {
                        BlockError::Capacity { cap: self.cap }
                    });
                }
                self.hwm += rows;
                self.hwm - rows
            }
        };
        self.live.insert(start, class as u8);
        Ok(Block {
            start,
            class: class as u8,
        })
    }

    /// Rows in the live block starting at `start`, if there is one.
    pub fn rows_at(&self, start: u32) -> Option<u32> {
        self.live.get(&start).map(|c| class_rows(*c as usize))
    }

    /// Takes a live block out of service for good: never handed out again.
    pub fn retire(&mut self, start: u32) -> Result<Block, BlockError> {
        let class = self
            .live
            .remove(&start)
            .ok_or(BlockError::NotLive { start })?;
        Ok(Block { start, class })
    }

    pub fn free(&mut self, start: u32) -> Result<Block, BlockError> {
        let class = self
            .live
            .remove(&start)
            .ok_or(BlockError::NotLive { start })?;
        self.free[class as usize].push(start);
        self.free_rows += class_rows(class as usize);
        Ok(Block { start, class })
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

    #[test]
    fn blocks_bump_and_do_not_overlap() {
        let mut a = BlockAlloc::new(100);
        let x = a.alloc(3).unwrap(); // 4 rows
        let y = a.alloc(1).unwrap(); // 1 row
        let z = a.alloc(5).unwrap(); // 8 rows
        assert_eq!((x.start, x.rows()), (0, 4));
        assert_eq!((y.start, y.rows()), (4, 1));
        assert_eq!((z.start, z.rows()), (5, 8));
        assert_eq!(a.hwm(), 13);
    }

    #[test]
    fn reuse_within_class_only() {
        let mut a = BlockAlloc::new(100);
        let x = a.alloc(4).unwrap();
        a.free(x.start).unwrap();
        let other = a.alloc(2).unwrap();
        assert_ne!(
            other.start, x.start,
            "class 1 must not take a class-2 block"
        );
        let same = a.alloc(3).unwrap();
        assert_eq!(
            same.start, x.start,
            "class 2 reuses the freed class-2 block"
        );
    }

    #[test]
    fn free_list_is_lifo_per_class() {
        let mut a = BlockAlloc::new(100);
        let b: Vec<Block> = (0..3).map(|_| a.alloc(2).unwrap()).collect();
        a.free(b[0].start).unwrap();
        a.free(b[2].start).unwrap();
        assert_eq!(a.alloc(2).unwrap().start, b[2].start);
        assert_eq!(a.alloc(2).unwrap().start, b[0].start);
    }

    #[test]
    fn capacity_and_bad_frees() {
        let mut a = BlockAlloc::new(6);
        a.alloc(4).unwrap();
        assert_eq!(a.alloc(4), Err(BlockError::Capacity { cap: 6 }));
        let small = a.alloc(2).unwrap();
        assert_eq!(a.hwm(), 6);
        a.free(small.start).unwrap();
        assert_eq!(a.free(small.start), Err(BlockError::NotLive { start: 4 }));
        assert_eq!(a.free(1), Err(BlockError::NotLive { start: 1 }));
    }

    #[test]
    fn fragmentation_is_reported_as_stranded() {
        let mut a = BlockAlloc::new(4);
        let ones: Vec<Block> = (0..4).map(|_| a.alloc(1).unwrap()).collect();
        for b in &ones {
            a.free(b.start).unwrap();
        }
        assert_eq!(
            a.alloc(2),
            Err(BlockError::Stranded {
                need: 2,
                free_rows: 4
            })
        );
        assert_eq!(a.alloc(1).unwrap().start, 3, "same class still reuses");
    }

    #[test]
    fn really_full_is_capacity() {
        let mut a = BlockAlloc::new(4);
        a.alloc(2).unwrap();
        let one = a.alloc(1).unwrap();
        a.free(one.start).unwrap();
        // 1 free row + 1 unbumped row = 2 free, but a 4-row block needs 4.
        assert_eq!(a.alloc(3), Err(BlockError::Capacity { cap: 4 }));
    }

    #[test]
    fn retired_block_is_never_reused() {
        let mut a = BlockAlloc::new(4);
        let b = a.alloc(2).unwrap();
        assert_eq!(a.rows_at(b.start), Some(2));
        a.retire(b.start).unwrap();
        assert_eq!(a.rows_at(b.start), None);
        assert_eq!(a.alloc(2).unwrap().start, 2);
        assert_eq!(a.alloc(2), Err(BlockError::Capacity { cap: 4 }));
    }

    #[test]
    fn largest_run_fits_exactly() {
        let mut a = BlockAlloc::new(MAX_NODES_PER_RUN as u32);
        let b = a.alloc(MAX_NODES_PER_RUN).unwrap();
        assert_eq!((b.start, b.rows()), (0, 4096));
        assert!(a.alloc(1).is_err());
    }

    /// Random alloc/free: live blocks never overlap and always fit in the table.
    #[test]
    fn random_blocks_never_overlap() {
        for seed in [1u64, 99, 0xdead_beef] {
            let cap = 512u32;
            let mut a = BlockAlloc::new(cap);
            let mut live: Vec<Block> = Vec::new();
            let mut s = seed;
            for _ in 0..3_000 {
                s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let r = (s >> 33) as usize;
                if r.is_multiple_of(3) && !live.is_empty() {
                    let b = live.swap_remove(r % live.len());
                    assert_eq!(a.free(b.start), Ok(b));
                } else if let Ok(b) = a.alloc(1 + r % 64) {
                    assert!(b.start + b.rows() <= cap);
                    for o in &live {
                        let apart = b.start + b.rows() <= o.start || o.start + o.rows() <= b.start;
                        assert!(apart, "{b:?} overlaps {o:?}");
                    }
                    live.push(b);
                }
            }
        }
    }
}
