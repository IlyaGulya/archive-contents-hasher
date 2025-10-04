use anyhow::{bail, Context, Result};
use clap::Parser;
use crossbeam_channel as chan;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::io::{self};
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
};
use std::thread;
use std::time::Duration;
use sysinfo::{MemoryRefreshKind, RefreshKind, System};

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

#[derive(Parser, Debug)]
#[command(
    name = "tar_to_hashes_csv_fast",
    version,
    about = "Parallel SHA-256 over uncompressed .tar using random-access reads (pread/seek_read)"
)]
struct Args {
    /// Input tar path (uncompressed .tar)
    input: PathBuf,
    /// Output CSV path (use '-' for stdout)
    output: PathBuf,

    /// Number of worker threads
    #[arg(long, default_value_t = num_cpus::get())]
    threads: usize,

    /// Per-worker read chunk size (bytes)
    #[arg(long, default_value_t = 4_usize * 1024 * 1024)] // 4 MiB
    chunk_bytes: usize,

    /// Bounded queue depth multiplier (capacity = threads * queue_mul) for item channel
    #[arg(long, default_value_t = 2_usize)]
    queue_mul: usize,

    /// Keep at least this much RAM free (MiB) when auto-sizing queue byte cap
    #[arg(long, default_value_t = 1024_u64)]
    reserve_free_mb: u64,

    /// Fixed queue byte budget (MiB). If set, disables adaptive sizing.
    #[arg(long)]
    queue_mem_mb: Option<u64>,

    /// Memory refresh interval for adaptive queue cap (ms)
    #[arg(long, default_value_t = 1000_u64)]
    mem_refresh_ms: u64,

    /// Sliding window per job: how many chunks each job reserves in the queue budget
    #[arg(long, default_value_t = 8_usize)]
    queue_window_chunks: usize,
}

#[derive(Clone, Debug)]
struct Job {
    path: String,
    off: u64,
    size: u64,
}

#[derive(Debug)]
struct Rec {
    path: String,
    size: u64,
    hash_hex: String,
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.threads == 0 {
        bail!("--threads must be >= 1");
    }

    // ---------- Progress bars ----------
    let mp = MultiProgress::new();

    // Data hashed (bytes, of discovered)
    let style_bytes_total = ProgressStyle::with_template(
        "{prefix:.bold} [{bar:40.cyan/blue}] {bytes:>9}/{total_bytes:<9}  {binary_bytes_per_sec}",
    )?.progress_chars("##-");

    // Files hashed (done / found)
    let style_files =
        ProgressStyle::with_template("{prefix:.bold} [{bar:40.green/black}] {pos}/{len} files")?
            .progress_chars("##-");

    // Files found (during scan) – spinner because final count is unknown until scan ends
    let style_index =
        ProgressStyle::with_template("{prefix:.bold} {spinner} {pos} files found")?;

    // Staged in pipeline (bytes) – queue budget vs cap
    let style_qbytes = ProgressStyle::with_template(
        "{prefix:.bold} [{bar:40.magenta/black}] {bytes:>9}/{total_bytes:<9}  {msg}",
    )?.progress_chars("=>-");

    // Scanning .tar (bytes through file) – anchored to actual tar size
    let style_archive = ProgressStyle::with_template(
        "{prefix:.bold} [{bar:40.blue/black}] {bytes:>9}/{total_bytes:<9}  {binary_bytes_per_sec}  ETA {eta}",
    )?.progress_chars("##-");

    // Bars
    let pb_total = mp.add(ProgressBar::new(0));
    pb_total.set_style(style_bytes_total.clone());
    pb_total.set_prefix("Data hashed (bytes, of discovered)");
    pb_total.set_message("scanning… totals growing");
    pb_total.enable_steady_tick(Duration::from_millis(120));

    let pb_files = mp.add(ProgressBar::new(0));
    pb_files.set_style(style_files.clone());
    pb_files.set_prefix("Files hashed (done / found)");
    pb_files.set_message("scanning… totals growing");
    pb_files.enable_steady_tick(Duration::from_millis(200));

    let pb_index = mp.add(ProgressBar::new(0));
    pb_index.set_style(style_index.clone());
    pb_index.set_prefix("Files found (during scan)");
    pb_index.enable_steady_tick(Duration::from_millis(250));

    let pb_qbytes = mp.add(ProgressBar::new(0));
    pb_qbytes.set_style(style_qbytes.clone());
    pb_qbytes.set_prefix("Staged in pipeline (bytes)");
    pb_qbytes.enable_steady_tick(Duration::from_millis(200));

    // Fixed-size .tar scan bar
    let tar_bytes = std::fs::metadata(&args.input)
        .with_context(|| format!("stat {}", args.input.display()))?
        .len();
    let pb_archive = mp.add(ProgressBar::new(tar_bytes));
    pb_archive.set_style(style_archive);
    pb_archive.set_prefix("Scanning .tar (bytes through file)");
    pb_archive.enable_steady_tick(Duration::from_millis(200));

    // ---------- Open tar ----------
    let f = File::open(&args.input).with_context(|| format!("opening {}", args.input.display()))?;
    pb_total.set_length(0);

    // ---------- Channels / shared ----------
    let capacity_items = args.threads * args.queue_mul;
    let (tx, rx) = chan::bounded::<Job>(capacity_items);
    let (res_tx, res_rx) = chan::unbounded::<Rec>();

    let f = Arc::new(f);
    let io_bytes = Arc::new(AtomicU64::new(0));

    // Sum of discovered file data bytes (denominator for Data hashed)
    let file_bytes_total = Arc::new(AtomicU64::new(0));

    // Byte budget: reserved bytes in pipeline (queued + in-window in-flight)
    let q_bytes = Arc::new(AtomicU64::new(0));
    // Dynamic cap (or fixed if --queue_mem_mb is set)
    let q_cap_bytes = Arc::new(AtomicU64::new(0));

    // ---------- Initial cap & mem watcher ----------
    {
        let mut sys = System::new_with_specifics(
            RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
        );
        sys.refresh_memory();
        let avail = sys.available_memory(); // bytes
        let reserve = args.reserve_free_mb * 1024 * 1024;
        let floor = ((args.threads as u64) * (args.chunk_bytes as u64) * 2)
            .max(64 * 1024 * 1024);

        let initial_cap = if let Some(mb) = args.queue_mem_mb {
            (mb * 1024 * 1024).max(floor)
        } else {
            // Use ~50% of (available - reserve), not below floor
            let room = avail.saturating_sub(reserve);
            (room / 2).max(floor)
        };

        q_cap_bytes.store(initial_cap, Ordering::Relaxed);
        pb_qbytes.set_length(initial_cap);
        pb_qbytes.set_message(format!(
            "cap ~{:.1} MiB (reserve {} MiB)",
            initial_cap as f64 / (1024.0 * 1024.0),
            args.reserve_free_mb
        ));

        if args.queue_mem_mb.is_none() {
            let q_cap_bytes = Arc::clone(&q_cap_bytes);
            let pb_qbytes = pb_qbytes.clone();
            let reserve_free_mb = args.reserve_free_mb;
            let mem_tick = args.mem_refresh_ms;
            let threads = args.threads as u64;
            let chunk = args.chunk_bytes as u64;

            thread::spawn(move || {
                let floor = (threads * chunk * 2).max(64 * 1024 * 1024);
                let mut sys = System::new_with_specifics(
                    RefreshKind::nothing().with_memory(MemoryRefreshKind::nothing().with_ram()),
                );
                loop {
                    sys.refresh_memory();
                    let avail = sys.available_memory();
                    let reserve = reserve_free_mb * 1024 * 1024;
                    let room = avail.saturating_sub(reserve);
                    let new_cap = (room / 2).max(floor);

                    let old = q_cap_bytes.swap(new_cap, Ordering::Relaxed);
                    if new_cap != old {
                        pb_qbytes.set_length(new_cap);
                        pb_qbytes.set_message(format!(
                            "cap ~{:.1} MiB (reserve {} MiB)",
                            new_cap as f64 / (1024.0 * 1024.0),
                            reserve_free_mb
                        ));
                    }
                    thread::sleep(Duration::from_millis(mem_tick));
                }
            });
        }
    }

    // ---------- Workers ----------
    let mut workers = Vec::with_capacity(args.threads);
    for _ in 0..args.threads {
        let rx = rx.clone();
        let res_tx = res_tx.clone();
        let f = f.clone();
        let pb_total = pb_total.clone();
        let pb_qbytes = pb_qbytes.clone();
        let io_bytes = io_bytes.clone();
        let chunk = args.chunk_bytes as u64;
        let q_bytes = Arc::clone(&q_bytes);
        let window_chunks = args.queue_window_chunks as u64;

        workers.push(thread::spawn(move || {
            let mut buf = vec![0u8; chunk as usize];

            while let Ok(job) = rx.recv() {
                let mut ctx = ShaCtx::new(&SHA256);
                let mut pos: u64 = 0;

                // Each job only reserves a sliding window, not the whole file
                let window_bytes = window_chunks * chunk;
                let mut budget_left = std::cmp::min(job.size, window_bytes);

                while pos < job.size {
                    let want = std::cmp::min(chunk, job.size - pos) as usize;

                    #[cfg(unix)]
                    let n = match f.read_at(&mut buf[..want], job.off + pos) {
                        Ok(n) => n,
                        Err(e) => {
                            eprintln!("read_at error {}: {}", job.path, e);
                            break;
                        }
                    };
                    #[cfg(windows)]
                    let n = match f.seek_read(&mut buf[..want], job.off + pos) {
                        Ok(n) => n,
                        Err(e) => {
                            eprintln!("seek_read error {}: {}", job.path, e);
                            break;
                        }
                    };

                    if n == 0 {
                        break;
                    }

                    ctx.update(&buf[..n]);
                    pos += n as u64;

                    // Update total hashed bytes
                    let tot = io_bytes.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
                    pb_total.set_position(tot);

                    // Refund queue budget gradually up to the reserved window
                    if budget_left > 0 {
                        let give_back = std::cmp::min(budget_left, n as u64);
                        let after = q_bytes.fetch_sub(give_back, Ordering::Relaxed) - give_back;
                        pb_qbytes.set_position(after);
                        budget_left -= give_back;
                    }
                }

                // Safety cleanup if the file was smaller than window
                if budget_left > 0 {
                    let after = q_bytes.fetch_sub(budget_left, Ordering::Relaxed) - budget_left;
                    pb_qbytes.set_position(after);
                }

                let digest = ctx.finish();
                let hex = hex::encode(digest.as_ref());
                let _ = res_tx.send(Rec {
                    path: job.path,
                    size: job.size,
                    hash_hex: hex,
                });
            }
        }));
    }
    drop(res_tx); // main no longer holds a sender

    // ---------- Live collector (Files hashed moves during indexing) ----------
    let recs_shared = Arc::new(Mutex::new(Vec::<Rec>::with_capacity(65536)));
    let recs_for_writer = Arc::clone(&recs_shared);
    let pb_files_collect = pb_files.clone();

    let collector = thread::spawn(move || {
        while let Ok(r) = res_rx.recv() {
            pb_files_collect.inc(1); // files done++
            let mut v = recs_for_writer.lock().unwrap();
            v.push(r);
        }
    });

    // ---------- Stream index → enqueue jobs ----------
    {
        let mut ar = tar::Archive::new(&*f);

        for e in ar
            .entries_with_seek()
            .context("reading tar entries (needs uncompressed .tar)")?
        {
            let entry = match e {
                Ok(x) => x,
                Err(err) => {
                    eprintln!("Skipping entry with error: {err}");
                    continue;
                }
            };

            // Header position & data offset are valid for entries
            let header_pos = entry.raw_file_position();
            let data_off = header_pos + 512;

            let header = entry.header();
            let size = header.size().unwrap_or(0);

            // For archive (scan) progress, account for data area padded to 512
            let size_padded = ((size + 511) / 512) * 512;
            let scanned_through = data_off.saturating_add(size_padded);
            if scanned_through <= tar_bytes {
                pb_archive.set_position(scanned_through);
            }

            // Only hash regular files
            if !header.entry_type().is_file() {
                continue;
            }

            // Resolve path
            let path = entry
                .path()
                .ok()
                .and_then(|p| p.into_owned().into_os_string().into_string().ok())
                .unwrap_or_else(|| "<invalid-utf8>".to_string());
            let path = if path.starts_with("./") {
                path[2..].to_string()
            } else {
                path
            };

            // Grow discovered totals (bytes & files bars)
            let t = file_bytes_total.fetch_add(size, Ordering::Relaxed) + size;
            if t > pb_total.length().unwrap_or(0) {
                pb_total.set_length(t);
            }
            pb_files.set_length(pb_files.length().unwrap_or(0) + 1);
            pb_index.inc(1);

            // Sliding window reservation for this job
            let window_bytes =
                (args.queue_window_chunks as u64) * (args.chunk_bytes as u64);
            let job_cost = std::cmp::min(size, window_bytes);

            // Byte-cap backpressure before enqueue
            loop {
                let cap = q_cap_bytes.load(Ordering::Relaxed);
                let cur = q_bytes.load(Ordering::Relaxed);
                if cur + job_cost <= cap {
                    break;
                }
                thread::sleep(Duration::from_millis(5));
            }

            // Enqueue job
            tx.send(Job { path, off: data_off, size }).ok();

            // Account after enqueue
            let now = q_bytes.fetch_add(job_cost, Ordering::Relaxed) + job_cost;
            pb_qbytes.set_position(now);
        }
    }
    // Indexing finished: clarify messages & finish scan bars
    pb_total.set_message("all data discovered");
    pb_files.set_message("all files discovered");
    pb_index.finish_with_message("done");
    pb_archive.finish_with_message("done");
    drop(tx); // no more jobs

    // ---------- Join workers & collector ----------
    for j in workers {
        let _ = j.join();
    }
    let _ = collector.join();

    // ---------- Sort & write CSV ----------
    let mut recs = Arc::try_unwrap(recs_shared)
        .unwrap()
        .into_inner()
        .unwrap();

    recs.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));

    let mut out: Box<dyn io::Write> = if args.output.as_os_str() == "-" {
        Box::new(io::stdout().lock())
    } else {
        Box::new(
            File::create(&args.output)
                .with_context(|| format!("creating {}", args.output.display()))?,
        )
    };

    {
        let mut w = csv::WriterBuilder::new()
            .has_headers(false)
            .from_writer(&mut out);
        for r in recs {
            w.write_record(&[r.path, r.size.to_string(), r.hash_hex])?;
        }
        w.flush()?;
    }

    pb_total.finish_with_message("done");
    pb_files.finish_with_message("done");
    pb_qbytes.finish_with_message("idle");

    eprintln!("Completed! Wrote {}.", args.output.display());
    Ok(())
}
