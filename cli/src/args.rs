use clap::Parser;
use std::num::NonZeroUsize;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(name = "archive-contents-hasher", version)]
pub struct Args {
    /// Input archive path
    pub input: PathBuf,
    /// Output CSV path (use '-' for stdout)
    pub output: PathBuf,

    /// Number of worker threads
    #[arg(long, default_value_t = num_cpus::get())]
    pub threads: usize,

    /// Per-worker read chunk size (bytes)
    #[arg(long, default_value_t = 4_usize * 1024 * 1024)]
    pub chunk_bytes: usize,

    /// Bounded queue depth multiplier (capacity = threads * queue_mul)
    #[arg(long, default_value_t = 2_usize)]
    pub queue_mul: usize,

    /// Sliding window per job: how many chunks each job reserves in the queue budget
    #[arg(long, default_value_t = 8_usize)]
    pub queue_window_chunks: usize,

    /// Threshold to treat files as "small" in streaming mode (bytes)
    #[arg(long, default_value_t = 1_usize * 1024 * 1024)]
    pub small_file_threshold: usize,

    /// Keep at least this much RAM free (MiB) when auto-sizing queue byte cap
    #[arg(long, default_value_t = 1024_u64)]
    pub reserve_free_mb: u64,

    /// Fixed queue byte budget (MiB). If set, disables adaptive sizing.
    #[arg(long)]
    pub queue_mem_mb: Option<u64>,

    /// Memory refresh interval for adaptive queue cap (ms)
    #[arg(long, default_value_t = 1000_u64)]
    pub mem_refresh_ms: u64,

    /// Enable verbose debug logging to stderr
    #[arg(long, default_value_t = false)]
    pub debug: bool,
}

impl Args {
    pub fn threads_non_zero(&self) -> anyhow::Result<NonZeroUsize> {
        NonZeroUsize::new(self.threads).ok_or_else(|| anyhow::anyhow!("--threads must be >= 1"))
    }

    pub fn chunk_bytes_non_zero(&self) -> anyhow::Result<NonZeroUsize> {
        NonZeroUsize::new(self.chunk_bytes)
            .ok_or_else(|| anyhow::anyhow!("--chunk-bytes must be >= 1"))
    }

    pub fn queue_mul_non_zero(&self) -> anyhow::Result<NonZeroUsize> {
        NonZeroUsize::new(self.queue_mul).ok_or_else(|| anyhow::anyhow!("--queue-mul must be >= 1"))
    }

    pub fn queue_window_chunks_non_zero(&self) -> anyhow::Result<NonZeroUsize> {
        NonZeroUsize::new(self.queue_window_chunks)
            .ok_or_else(|| anyhow::anyhow!("--queue-window-chunks must be >= 1"))
    }
}
