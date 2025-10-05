use clap::Parser;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "archive-contents-hasher",
    version,
    about = "Parallel SHA-256 over uncompressed .tar using random-access reads (pread/seek_read)"
)]
pub struct Args {
    /// Input tar path (uncompressed .tar)
    pub input: PathBuf,
    /// Output CSV path (use '-' for stdout)
    pub output: PathBuf,

    /// Number of worker threads
    #[arg(long, default_value_t = num_cpus::get())]
    pub threads: usize,

    /// Per-worker read chunk size (bytes)
    #[arg(long, default_value_t = 4_usize * 1024 * 1024)] // 4 MiB
    pub chunk_bytes: usize,

    /// Bounded queue depth multiplier (capacity = threads * queue_mul) for item channel
    #[arg(long, default_value_t = 2_usize)]
    pub queue_mul: usize,

    /// Keep at least this much RAM free (MiB) when auto-sizing queue byte cap
    #[arg(long, default_value_t = 1024_u64)]
    pub reserve_free_mb: u64,

    /// Fixed queue byte budget (MiB). If set, disables adaptive sizing.
    #[arg(long)]
    pub queue_mem_mb: Option<u64>,

    /// Memory refresh interval for adaptive queue cap (ms)
    #[arg(long, default_value_t = 1000_u64)]
    pub mem_refresh_ms: u64,

    /// Sliding window per job: how many chunks each job reserves in the queue budget
    #[arg(long, default_value_t = 8_usize)]
    pub queue_window_chunks: usize,

    /// Threshold to treat files as "small" in streaming mode (bytes)
    /// Small files are fully buffered and hashed by worker threads when reading compressed archives
    #[arg(long, default_value_t = 1_usize * 1024 * 1024)] // 1 MiB
    pub small_file_threshold: usize,

    /// Enable verbose debug logging to stderr
    #[arg(long, default_value_t = false)]
    pub debug: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_defaults() {
        let a = Args::try_parse_from(["prog", "input.tar", "-"]).expect("parse");

        assert_eq!(a.input, PathBuf::from("input.tar"));
        assert_eq!(a.output, PathBuf::from("-"));
        assert_eq!(a.threads, num_cpus::get());
        assert_eq!(a.chunk_bytes, 4 * 1024 * 1024);
        assert_eq!(a.queue_mul, 2);
        assert_eq!(a.reserve_free_mb, 1024);
        assert!(a.queue_mem_mb.is_none());
        assert_eq!(a.mem_refresh_ms, 1000);
        assert_eq!(a.queue_window_chunks, 8);
        assert_eq!(a.small_file_threshold, 1 * 1024 * 1024);
    }

    #[test]
    fn parse_overrides() {
        let a = Args::try_parse_from([
            "prog",
            "in.tar",
            "out.csv",
            "--threads",
            "3",
            "--chunk-bytes",
            "1024",
            "--queue-mul",
            "5",
            "--reserve-free-mb",
            "256",
            "--queue-mem-mb",
            "128",
            "--mem-refresh-ms",
            "250",
            "--queue-window-chunks",
            "2",
            "--small-file-threshold",
            "2048",
        ])
        .expect("parse overrides");

        assert_eq!(a.threads, 3);
        assert_eq!(a.chunk_bytes, 1024);
        assert_eq!(a.queue_mul, 5);
        assert_eq!(a.reserve_free_mb, 256);
        assert_eq!(a.queue_mem_mb, Some(128));
        assert_eq!(a.mem_refresh_ms, 250);
        assert_eq!(a.queue_window_chunks, 2);
        assert_eq!(a.small_file_threshold, 2048);
    }
}
