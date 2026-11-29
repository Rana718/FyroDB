//! HotMap 2.0 — teen locking strategies, ek trait, hot-key contention test.
//!
//! Ye benchmark 8 threads ko SAME key pe ladata hai — worst case contention.
//! Har strategy ka locking model alag hai:
//!
//! 1. **RwLockCounter** — RwLock<u64> (baseline — sab block hota hai writes pe)
//! 2. **SeqlockCounter** — state-based: readers bina lock ke padhte hain (retry),
//!    writers CAS se exclusive access lete hain (serialize but no reader block)
//! 3. **AtomicCounter** — AtomicU64 fetch_add (ZERO contention — sab paralel!)

use std::sync::atomic::{AtomicU64, Ordering};
use parking_lot::RwLock;
use std::sync::Arc;

// ============================================================
// TRAIT
// ============================================================

pub trait HotCounter: Send + Sync {
    fn incr(&self, by: u64) -> u64;
    fn get(&self) -> u64;
    fn set(&self, value: u64);
    fn strategy_name(&self) -> &'static str;
}

// ============================================================
// STRATEGY 1: RwLock — baseline (writer blocks readers)
// ============================================================

pub struct RwLockCounter(pub RwLock<u64>);

impl HotCounter for RwLockCounter {
    fn incr(&self, by: u64) -> u64 {
        let mut v = self.0.write();
        *v += by;
        *v
    }
    fn get(&self) -> u64 {
        *self.0.read()
    }
    fn set(&self, value: u64) {
        *self.0.write() = value;
    }
    fn strategy_name(&self) -> &'static str {
        "RwLock"
    }
}

// ============================================================
// STRATEGY 2: Seqlock — readers never block, writers CAS
// State: 0=empty, 1=ready (value valid), 2=writing (torn)
// Reader: check state==1, read, check state==1 again → valid
// Writer: CAS(1→2) → write value → store(1)
// ============================================================

pub struct SeqlockCounter {
    pub state: AtomicU64,
    pub value: AtomicU64,
}

impl HotCounter for SeqlockCounter {
    fn incr(&self, by: u64) -> u64 {
        // Writer: CAS spin to transition 1→2 (exclusive write)
        loop {
            let current = self.state.load(Ordering::Acquire);
            // Only transition from READY(1) to WRITING(2)
            if current == 1 {
                match self.state.compare_exchange_weak(
                    1, 2,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break, // exclusive write access
                    Err(_) => continue,
                }
            } else if current == 2 {
                std::hint::spin_loop();
            } else {
                // state = 0 (empty) — set to writing
                match self.state.compare_exchange_weak(
                    0, 2,
                    Ordering::Acquire,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(_) => continue,
                }
            }
        }
        // Under exclusive write: read-modify-write safely
        let current = self.value.load(Ordering::Relaxed);
        let new_val = current + by;
        self.value.store(new_val, Ordering::Release);
        // Back to READY (readers can read again)
        self.state.store(1, Ordering::Release);
        new_val
    }

    fn get(&self) -> u64 {
        // Seqlock read: no lock, verify before and after
        loop {
            let s1 = self.state.load(Ordering::Acquire);
            if s1 != 1 {
                std::hint::spin_loop();
                continue; // empty or being written — retry
            }
            let value = self.value.load(Ordering::Relaxed);
            let s2 = self.state.load(Ordering::Acquire);
            if s1 == s2 {
                return value; // stable read ✓
            }
            std::hint::spin_loop(); // state changed — retry
        }
    }

    fn set(&self, value: u64) {
        self.incr(0); // not needed — just set directly
        self.value.store(value, Ordering::Release);
        self.state.store(1, Ordering::Release);
    }

    fn strategy_name(&self) -> &'static str {
        "Seqlock"
    }
}

// ============================================================
// STRATEGY 3: Atomic — zero contention (fetch_add)
// ============================================================

pub struct AtomicCounter(pub AtomicU64);

impl HotCounter for AtomicCounter {
    fn incr(&self, by: u64) -> u64 {
        self.0.fetch_add(by, Ordering::Relaxed) + by
    }
    fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
    fn set(&self, value: u64) {
        self.0.store(value, Ordering::Release);
    }
    fn strategy_name(&self) -> &'static str {
        "Atomic"
    }
}

// ============================================================
// Correctness tests — har strategy same behaviour verify
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    fn verify(m: &dyn HotCounter, name: &str) {
        m.set(0);
        let v = m.incr(1);
        assert_eq!(v, 1, "{name}: first incr");
        let v = m.incr(10);
        assert_eq!(v, 11, "{name}: second incr");
        assert_eq!(m.get(), 11, "{name}: get");
        m.set(100);
        assert_eq!(m.get(), 100, "{name}: set");
        m.incr(5);
        assert_eq!(m.get(), 105, "{name}: incr after set");
    }

    #[test]
    fn test_rwlock() { verify(&RwLockCounter(RwLock::new(0)), "RwLock"); }
    #[test]
    fn test_seqlock() { verify(&SeqlockCounter { state: AtomicU64::new(0), value: AtomicU64::new(0) }, "Seqlock"); }
    #[test]
    fn test_atomic() { verify(&AtomicCounter(AtomicU64::new(0)), "Atomic"); }

    /// Concurrent INCR — 8 threads × 500 incr = 4000 total
    #[test]
    fn test_concurrent_incr() {
        const THREADS: usize = 8;
        const ITERS: usize = 500;
        const TOTAL: u64 = (THREADS * ITERS) as u64;

        // RwLock
        let m = Arc::new(RwLockCounter(RwLock::new(0)));
        std::thread::scope(|s| {
            for _ in 0..THREADS {
                let m = Arc::clone(&m);
                s.spawn(move || { for _ in 0..ITERS { m.incr(1); } });
            }
        });
        assert_eq!(m.get(), TOTAL, "RwLock concurrent INCR");

        // Seqlock
        let m = Arc::new(SeqlockCounter { state: AtomicU64::new(0), value: AtomicU64::new(0) });
        std::thread::scope(|s| {
            for _ in 0..THREADS {
                let m = Arc::clone(&m);
                s.spawn(move || { for _ in 0..ITERS { m.incr(1); } });
            }
        });
        assert_eq!(m.get(), TOTAL, "Seqlock concurrent INCR");

        // Atomic
        let m = Arc::new(AtomicCounter(AtomicU64::new(0)));
        std::thread::scope(|s| {
            for _ in 0..THREADS {
                let m = Arc::clone(&m);
                s.spawn(move || { for _ in 0..ITERS { m.incr(1); } });
            }
        });
        assert_eq!(m.get(), TOTAL, "Atomic concurrent INCR");
    }
}
