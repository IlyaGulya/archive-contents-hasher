use std::sync::{
    Arc, Condvar, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread;
use std::time::Duration;

use anyhow::Result;
use sysinfo::{MemoryRefreshKind, RefreshKind, System};
use tracing::debug;

/// Snapshot of the byte budget state returned after mutations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetSnapshot {
    pub used: u64,
    pub capacity: u64,
}

/// Trait describing the queue byte budget policy.
pub trait ByteBudget: Send + Sync + 'static {
    fn wait_for(&self, bytes: u64);
    fn acquire(&self, bytes: u64) -> BudgetSnapshot;
    fn release(&self, bytes: u64) -> BudgetSnapshot;
    fn snapshot(&self) -> BudgetSnapshot;
}

#[derive(Debug)]
struct BudgetState {
    used: u64,
    capacity: u64,
}

#[derive(Debug)]
struct BudgetInner {
    state: Mutex<BudgetState>,
    cond: Condvar,
}

impl BudgetInner {
    fn new(capacity: u64) -> Self {
        Self {
            state: Mutex::new(BudgetState { used: 0, capacity }),
            cond: Condvar::new(),
        }
    }

    fn wait_for(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let mut guard = self.state.lock().expect("budget mutex poisoned");
        while guard.used.saturating_add(bytes) > guard.capacity {
            guard = self
                .cond
                .wait(guard)
                .expect("budget mutex poisoned while waiting");
        }
    }

    fn acquire(&self, bytes: u64) -> BudgetSnapshot {
        if bytes == 0 {
            return self.snapshot();
        }
        let mut guard = self.state.lock().expect("budget mutex poisoned");
        guard.used = guard.used.saturating_add(bytes);
        BudgetSnapshot {
            used: guard.used,
            capacity: guard.capacity,
        }
    }

    fn release(&self, bytes: u64) -> BudgetSnapshot {
        if bytes == 0 {
            return self.snapshot();
        }
        let mut guard = self.state.lock().expect("budget mutex poisoned");
        guard.used = guard.used.saturating_sub(bytes);
        let snapshot = BudgetSnapshot {
            used: guard.used,
            capacity: guard.capacity,
        };
        self.cond.notify_all();
        snapshot
    }

    fn snapshot(&self) -> BudgetSnapshot {
        let guard = self.state.lock().expect("budget mutex poisoned");
        BudgetSnapshot {
            used: guard.used,
            capacity: guard.capacity,
        }
    }

    fn set_capacity(&self, capacity: u64) -> BudgetSnapshot {
        let mut guard = self.state.lock().expect("budget mutex poisoned");
        guard.capacity = capacity;
        if guard.used > guard.capacity {
            // Wake waiters so they observe the smaller cap and potentially block until release.
            self.cond.notify_all();
        } else {
            self.cond.notify_all();
        }
        BudgetSnapshot {
            used: guard.used,
            capacity: guard.capacity,
        }
    }
}

/// Fixed-capacity byte budget.
pub struct FixedBudget {
    inner: Arc<BudgetInner>,
}

impl FixedBudget {
    pub fn new(capacity: u64) -> Self {
        Self {
            inner: Arc::new(BudgetInner::new(capacity)),
        }
    }
}

impl ByteBudget for FixedBudget {
    fn wait_for(&self, bytes: u64) {
        self.inner.wait_for(bytes);
    }

    fn acquire(&self, bytes: u64) -> BudgetSnapshot {
        self.inner.acquire(bytes)
    }

    fn release(&self, bytes: u64) -> BudgetSnapshot {
        self.inner.release(bytes)
    }

    fn snapshot(&self) -> BudgetSnapshot {
        self.inner.snapshot()
    }
}

/// Adaptive budget that refreshes capacity based on system memory availability.
pub struct AdaptiveBudget {
    inner: Arc<BudgetInner>,
    stop: Arc<AtomicBool>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}

impl AdaptiveBudget {
    fn compute_capacity(available: u64, reserve_free: u64, floor: u64) -> u64 {
        let room = available.saturating_sub(reserve_free);
        let half = room / 2;
        let candidate = half.max(floor);
        candidate.max(floor)
    }

    pub fn new(reserve_free_bytes: u64, refresh_interval: Duration, floor: u64) -> Result<Self> {
        let mut sys = System::new_with_specifics(
            RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
        );
        sys.refresh_memory();
        let initial = Self::compute_capacity(sys.available_memory(), reserve_free_bytes, floor);
        debug!(
            available = sys.available_memory(),
            reserve_free_bytes, floor, initial, "initial adaptive queue capacity"
        );
        let inner = Arc::new(BudgetInner::new(initial));
        let stop = Arc::new(AtomicBool::new(false));
        let inner_clone = Arc::clone(&inner);
        let stop_clone = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut sys = System::new_with_specifics(
                RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
            );
            while !stop_clone.load(Ordering::Acquire) {
                thread::sleep(refresh_interval);
                if stop_clone.load(Ordering::Acquire) {
                    break;
                }
                sys.refresh_memory();
                let avail = sys.available_memory();
                let new_cap = Self::compute_capacity(avail, reserve_free_bytes, floor);
                let _ = inner_clone.set_capacity(new_cap);
                debug!(
                    available = avail,
                    new_cap, "adaptive queue capacity refreshed"
                );
            }
        });
        Ok(Self {
            inner,
            stop,
            thread: Mutex::new(Some(handle)),
        })
    }
}

impl Drop for AdaptiveBudget {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        // Wake all waiters so they can re-check stop flag.
        self.inner.cond.notify_all();
        if let Some(handle) = self.thread.lock().expect("thread mutex").take() {
            let _ = handle.join();
        }
    }
}

impl ByteBudget for AdaptiveBudget {
    fn wait_for(&self, bytes: u64) {
        self.inner.wait_for(bytes);
    }

    fn acquire(&self, bytes: u64) -> BudgetSnapshot {
        self.inner.acquire(bytes)
    }

    fn release(&self, bytes: u64) -> BudgetSnapshot {
        self.inner.release(bytes)
    }

    fn snapshot(&self) -> BudgetSnapshot {
        self.inner.snapshot()
    }
}
