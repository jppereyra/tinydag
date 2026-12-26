//! Per-table slot allocation: bump + LIFO free list (design/09 §Hot region, "Allocation").
//!
//! This module only hands out row indices. Generations live in the rows themselves
//! (`generation` field); the table layer bumps a row's generation when it frees it.
//! Hitting the cap is an error, never a realloc.

use super::region::NONE_U32;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AllocError {
    #[error("table full ({cap} rows)")]
    Capacity { cap: u32 },
    #[error("slot {idx} is not allocated")]
    NotLive { idx: u32 },
}

/// Index allocator for one table of at most `cap` rows.
#[derive(Debug)]
pub struct SlotAlloc {
    cap: u32,
    /// High-water mark: slots `< hwm` have been handed out at least once.
    hwm: u32,
    /// Freed slots, reused last-in first-out (cache-warm).
    free: Vec<u32>,
    /// Occupancy per slot `< hwm`; catches double free and stale frees.
    live: Vec<bool>,
    /// Slots taken out of service for good (generation exhausted).
    retired: u32,
}

impl SlotAlloc {
    pub fn new(cap: u32) -> Self {
        assert!(cap < NONE_U32, "cap must leave room for the NONE sentinel");
        Self {
            cap,
            hwm: 0,
            free: Vec::new(),
            live: Vec::new(),
            retired: 0,
        }
    }

    pub fn cap(&self) -> u32 {
        self.cap
    }

    pub fn hwm(&self) -> u32 {
        self.hwm
    }

    pub fn live_count(&self) -> u32 {
        self.hwm - self.free.len() as u32 - self.retired
    }

    pub fn is_live(&self, idx: u32) -> bool {
        self.live.get(idx as usize).copied().unwrap_or(false)
    }

    pub fn alloc(&mut self) -> Result<u32, AllocError> {
        let idx = match self.free.pop() {
            Some(idx) => idx,
            None if self.hwm < self.cap => {
                self.hwm += 1;
                self.live.push(false);
                self.hwm - 1
            }
            None => return Err(AllocError::Capacity { cap: self.cap }),
        };
        self.live[idx as usize] = true;
        Ok(idx)
    }

    /// Frees a live slot for good: it is never handed out again.
    pub fn retire(&mut self, idx: u32) -> Result<(), AllocError> {
        if !self.is_live(idx) {
            return Err(AllocError::NotLive { idx });
        }
        self.live[idx as usize] = false;
        self.retired += 1;
        Ok(())
    }

    pub fn free(&mut self, idx: u32) -> Result<(), AllocError> {
        if !self.is_live(idx) {
            return Err(AllocError::NotLive { idx });
        }
        self.live[idx as usize] = false;
        self.free.push(idx);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_table_has_nothing_live() {
        let a = SlotAlloc::new(4);
        assert_eq!(a.live_count(), 0);
        assert!(!a.is_live(0));
    }

    #[test]
    fn zero_cap_is_always_full() {
        let mut a = SlotAlloc::new(0);
        assert_eq!(a.alloc(), Err(AllocError::Capacity { cap: 0 }));
    }

    #[test]
    fn bump_then_full() {
        let mut a = SlotAlloc::new(3);
        assert_eq!((a.alloc(), a.alloc(), a.alloc()), (Ok(0), Ok(1), Ok(2)));
        assert_eq!(a.alloc(), Err(AllocError::Capacity { cap: 3 }));
        assert_eq!(a.hwm(), 3);
    }

    #[test]
    fn free_list_is_lifo() {
        let mut a = SlotAlloc::new(8);
        for _ in 0..4 {
            a.alloc().unwrap();
        }
        a.free(1).unwrap();
        a.free(3).unwrap();
        assert_eq!(a.alloc(), Ok(3));
        assert_eq!(a.alloc(), Ok(1));
        assert_eq!(a.alloc(), Ok(4), "bump resumes once the free list is empty");
    }

    #[test]
    fn double_free_and_never_allocated_fail() {
        let mut a = SlotAlloc::new(4);
        let i = a.alloc().unwrap();
        a.free(i).unwrap();
        assert_eq!(a.free(i), Err(AllocError::NotLive { idx: i }));
        assert_eq!(a.free(3), Err(AllocError::NotLive { idx: 3 }));
    }

    #[test]
    fn full_then_free_then_alloc_reuses() {
        let mut a = SlotAlloc::new(2);
        a.alloc().unwrap();
        a.alloc().unwrap();
        a.free(0).unwrap();
        assert_eq!(a.alloc(), Ok(0));
        assert!(a.alloc().is_err());
    }

    /// Random alloc/free against a simple model (deterministic LCG, no extra deps).
    #[test]
    fn random_ops_match_model() {
        for seed in [1u64, 7, 0x9e37_79b9_7f4a_7c15, 12_345, u64::MAX] {
            for cap in [1u32, 2, 64] {
                random_ops(seed, cap);
            }
        }
    }

    #[test]
    fn retired_slot_is_never_reused() {
        let mut a = SlotAlloc::new(2);
        let i = a.alloc().unwrap();
        a.retire(i).unwrap();
        assert_eq!(a.free(i), Err(AllocError::NotLive { idx: i }));
        assert_eq!(a.alloc(), Ok(1));
        assert_eq!(a.alloc(), Err(AllocError::Capacity { cap: 2 }));
        assert_eq!(a.live_count(), 1);
    }

    fn random_ops(seed: u64, cap: u32) {
        let mut a = SlotAlloc::new(cap);
        let mut model: Vec<u32> = Vec::new();
        let mut s: u64 = seed;
        for _ in 0..20_000 {
            s = s.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let r = (s >> 33) as u32;
            if r.is_multiple_of(2) || model.is_empty() {
                match a.alloc() {
                    Ok(i) => {
                        assert!(!model.contains(&i), "handed out a live slot");
                        assert!(i < cap);
                        model.push(i);
                    }
                    Err(e) => {
                        assert_eq!(model.len() as u32, cap);
                        assert_eq!(e, AllocError::Capacity { cap });
                    }
                }
            } else {
                let i = model.swap_remove((r as usize / 2) % model.len());
                a.free(i).unwrap();
                assert!(!a.is_live(i));
            }
            assert_eq!(a.live_count() as usize, model.len());
            for &i in &model {
                assert!(a.is_live(i));
            }
        }
    }
}
