use indicatif::ProgressBar;
use std::sync::{atomic::{AtomicU64, Ordering}, Arc};
use std::thread;
use std::time::Duration;
use sysinfo::{MemoryRefreshKind, RefreshKind, System};

use crate::args::Args;

pub trait EnqueuePolicy: Send + Sync {
    fn wait_permit(&self, needed: u64);
    fn account_enqueued(&self, cost: u64);
}

pub struct QueueBytesPolicy {
    pb_qbytes: ProgressBar,
    q_bytes: Arc<AtomicU64>,
    q_cap_bytes: Arc<AtomicU64>,
}

impl QueueBytesPolicy {
    pub fn new(pb_qbytes: ProgressBar, q_bytes: Arc<AtomicU64>, q_cap_bytes: Arc<AtomicU64>) -> Self {
        Self { pb_qbytes, q_bytes, q_cap_bytes }
    }
}

impl EnqueuePolicy for QueueBytesPolicy {
    fn wait_permit(&self, needed: u64) {
        loop {
            let cap = self.q_cap_bytes.load(Ordering::Relaxed);
            let cur = self.q_bytes.load(Ordering::Relaxed);
            if cur + needed <= cap { break; }
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn account_enqueued(&self, cost: u64) {
        let now = self.q_bytes.fetch_add(cost, Ordering::Relaxed) + cost;
        self.pb_qbytes.set_position(now);
    }
}

pub fn init_queue_cap(
    args: &Args,
    pb_qbytes: &ProgressBar,
) -> (Arc<AtomicU64>, thread::JoinHandle<()>) {
    let q_cap_bytes = Arc::new(AtomicU64::new(0));

    let pb = pb_qbytes.clone();
    let reserve_free_mb = args.reserve_free_mb;
    let mem_refresh_ms = args.mem_refresh_ms;
    let threads = args.threads as u64;
    let chunk = args.chunk_bytes as u64;
    let queue_mem_mb = args.queue_mem_mb;
    let q_cap_bytes_clone = Arc::clone(&q_cap_bytes);

    let handle = thread::spawn(move || {
        let mut sys = System::new_with_specifics(
            RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
        );
        sys.refresh_memory();
        let avail = sys.available_memory();
        let reserve = reserve_free_mb * 1024 * 1024;
        let floor = ((threads) * (chunk) * 2).max(64 * 1024 * 1024);

        let initial_cap = if let Some(mb) = queue_mem_mb {
            (mb * 1024 * 1024).max(floor)
        } else {
            let room = avail.saturating_sub(reserve);
            (room / 2).max(floor)
        };

        q_cap_bytes_clone.store(initial_cap, Ordering::Relaxed);
        pb.set_length(initial_cap);
        pb.set_message(format!(
            "cap ~{:.1} MiB (reserve {} MiB)",
            initial_cap as f64 / (1024.0 * 1024.0),
            reserve_free_mb
        ));

        if queue_mem_mb.is_none() {
            let q_cap_bytes = q_cap_bytes_clone;
            loop {
                sys.refresh_memory();
                let avail = sys.available_memory();
                let reserve = reserve_free_mb * 1024 * 1024;
                let room = avail.saturating_sub(reserve);
                let new_cap = (room / 2).max(floor);

                let old = q_cap_bytes.swap(new_cap, Ordering::Relaxed);
                if new_cap != old {
                    pb.set_length(new_cap);
                    pb.set_message(format!(
                        "cap ~{:.1} MiB (reserve {} MiB)",
                        new_cap as f64 / (1024.0 * 1024.0),
                        reserve_free_mb
                    ));
                }
                thread::sleep(Duration::from_millis(mem_refresh_ms));
            }
        }
    });

    (q_cap_bytes, handle)
}

