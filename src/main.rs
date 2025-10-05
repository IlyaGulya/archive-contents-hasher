use anyhow::{bail, Context, Result};
use clap::Parser;
use crossbeam_channel as chan;
use std::sync::{atomic::AtomicU64, Arc, Mutex};

use archive_contents_hasher::args::Args;
use archive_contents_hasher::pipeline::{
    index_tar_entries, init_queue_cap, open_input_file, spawn_result_collector, spawn_worker_pool,
    write_results_csv, QueueBytesPolicy,
};
use archive_contents_hasher::progress::setup_progress;
use archive_contents_hasher::types::{Job, Rec};
use archive_contents_hasher::logging::{set_debug, debug};

fn main() -> Result<()> {
    let args = Args::parse();
    if args.debug || std::env::var("ACH_DEBUG").as_deref() == Ok("1") { set_debug(true); }
    if args.threads == 0 {
        bail!("--threads must be >= 1");
    }

    // ---------- Progress bars ----------
    let tar_bytes = std::fs::metadata(&args.input)
        .with_context(|| format!("stat {}", args.input.display()))?
        .len();
    debug(format!("stat ok: bytes={tar_bytes}"));
    let p = setup_progress(tar_bytes);

    // ---------- Open tar ----------
    let f = open_input_file(&args.input)?;
    p.pb_total.set_length(0);
    debug("opened input file; channels next");

    // ---------- Channels / shared ----------
    let capacity_items = args.threads * args.queue_mul;
    let (tx, rx) = chan::bounded::<Job>(capacity_items);
    let (res_tx, res_rx) = chan::unbounded::<Rec>();

    let f_arc = Arc::new(f.try_clone().context("cloning file handle for workers")?);
    let io_bytes = Arc::new(AtomicU64::new(0));

    // Sum of discovered file data bytes (denominator for Data hashed)
    let file_bytes_total = Arc::new(AtomicU64::new(0));

    // Byte budget: reserved bytes in pipeline (queued + in-window in-flight)
    let q_bytes = Arc::new(AtomicU64::new(0));
    // Dynamic cap (or fixed if --queue_mem_mb is set)
    let (q_cap_bytes, _mem_thread) = init_queue_cap(&args, &p.pb_qbytes);
    debug("queue cap thread started");

    // ---------- Workers ----------
    let workers = spawn_worker_pool(
        args.threads,
        args.chunk_bytes,
        args.queue_window_chunks,
        rx.clone(),
        res_tx.clone(),
        f_arc.clone(),
        p.pb_total.clone(),
        p.pb_qbytes.clone(),
        io_bytes.clone(),
        q_bytes.clone(),
    );
    debug(format!("spawned {} workers", workers.len()));
    drop(res_tx);

    // ---------- Live collector (Files hashed moves during indexing) ----------
    let recs_shared = Arc::new(Mutex::new(Vec::<Rec>::with_capacity(65536)));
    let collector = spawn_result_collector(res_rx, p.pb_files.clone(), Arc::clone(&recs_shared));
    debug("collector thread started");

    // ---------- Stream index → enqueue jobs ----------
    let enqueue_policy = QueueBytesPolicy::new(p.pb_qbytes.clone(), q_bytes.clone(), q_cap_bytes.clone());
    debug("indexing start");
    index_tar_entries(&f, tar_bytes, &args, &tx, &p, &file_bytes_total, &enqueue_policy)?;
    debug("indexing done; closing job tx");
    // Indexing finished: clarify messages & finish scan bars
    p.pb_total.set_message("all data discovered");
    p.pb_files.set_message("all files discovered");
    p.pb_index.finish_with_message("done");
    p.pb_archive.finish_with_message("done");
    drop(tx); // no more jobs

    // ---------- Join workers & collector ----------
    for j in workers {
        let _ = j.join();
    }
    debug("workers joined; joining collector");
    let _ = collector.join();
    debug("collector joined");

    // ---------- Sort & write CSV ----------
    let recs = Arc::try_unwrap(recs_shared)
        .unwrap()
        .into_inner()?;
    write_results_csv(&args.output, recs)?;

    p.pb_total.finish_with_message("done");
    p.pb_files.finish_with_message("done");
    p.pb_qbytes.finish_with_message("idle");

    eprintln!("Completed! Wrote {}.", args.output.display());
    Ok(())
}
