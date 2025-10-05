use anyhow::{Context, Result, bail};
use clap::Parser;
use crossbeam_channel as chan;
use std::sync::{Arc, Mutex, atomic::AtomicU64};

use archive_contents_hasher::args::Args;
use archive_contents_hasher::logging::{debug, set_debug};
use archive_contents_hasher::pipeline::{
    CountingReader, QueueBytesPolicy, index_tar_entries, init_queue_cap, open_input_file,
    process_streaming_archive, spawn_mem_worker_pool, spawn_result_collector, spawn_worker_pool,
    write_results_csv,
};
use archive_contents_hasher::progress::setup_progress;
use archive_contents_hasher::types::{Job, Rec};

fn main() -> Result<()> {
    let args = Args::parse();
    if args.debug || std::env::var("ACH_DEBUG").as_deref() == Ok("1") {
        set_debug(true);
    }
    if args.threads == 0 {
        bail!("--threads must be >= 1");
    }

    // ---------- Progress bars ----------
    let tar_bytes = std::fs::metadata(&args.input)
        .with_context(|| format!("stat {}", args.input.display()))?
        .len();
    debug(format!("stat ok: bytes={tar_bytes}"));
    let p = setup_progress(tar_bytes);

    // ---------- Open input ----------
    let f = open_input_file(&args.input)?;
    p.pb_total.set_length(0);
    debug("opened input file; channels next");

    // ---------- Shared ----------
    let capacity_items = args.threads * args.queue_mul;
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

    // ---------- Mode selection ----------
    let path_str = args.input.to_string_lossy().to_lowercase();
    let is_gz = path_str.ends_with(".tar.gz") || path_str.ends_with(".tgz");
    let is_xz = path_str.ends_with(".tar.xz") || path_str.ends_with(".txz");
    let is_bz2 =
        path_str.ends_with(".tar.bz2") || path_str.ends_with(".tbz") || path_str.ends_with(".tbz2");
    debug(format!(
        "mode detect: gz={} xz={} bz2={} path={}",
        is_gz,
        is_xz,
        is_bz2,
        args.input.display()
    ));

    // ---------- Live collector (Files hashed moves during indexing) ----------
    let recs_shared = Arc::new(Mutex::new(Vec::<Rec>::with_capacity(65536)));
    let collector = spawn_result_collector(res_rx, p.pb_files.clone(), Arc::clone(&recs_shared));
    debug("collector thread started");

    let enqueue_policy =
        QueueBytesPolicy::new(p.pb_qbytes.clone(), q_bytes.clone(), q_cap_bytes.clone());

    if is_gz || is_xz || is_bz2 {
        debug("compressed input detected; using streaming mode");
        // For compressed archives, spawn in-memory worker pool
        let (txm, rxm) = chan::bounded::<archive_contents_hasher::types::MemJob>(capacity_items);
        let mem_workers = spawn_mem_worker_pool(
            args.threads,
            args.chunk_bytes,
            rxm,
            res_tx.clone(),
            p.pb_total.clone(),
            p.pb_qbytes.clone(),
            io_bytes.clone(),
            q_bytes.clone(),
        );

        // Build a counting reader so pb_archive advances with compressed bytes
        let on_read = {
            let pb = p.pb_archive.clone();
            move |n: u64| {
                let cur = pb.position();
                let newp = cur.saturating_add(n);
                if newp <= pb.length().unwrap_or(u64::MAX) {
                    pb.set_position(newp);
                }
            }
        };
        let counting = CountingReader::new(f, Box::new(on_read));

        // Wrap with appropriate decoder
        if is_gz {
            debug("building gzip decoder");
            let dec = flate2::read::GzDecoder::new(counting);
            let ar = tar::Archive::new(dec);
            process_streaming_archive(
                ar,
                &args,
                &txm,
                &res_tx,
                &p,
                &file_bytes_total,
                &enqueue_policy,
                &io_bytes,
            )?;
        } else if is_xz {
            debug("building xz decoder");
            let dec = xz2::read::XzDecoder::new(counting);
            let ar = tar::Archive::new(dec);
            process_streaming_archive(
                ar,
                &args,
                &txm,
                &res_tx,
                &p,
                &file_bytes_total,
                &enqueue_policy,
                &io_bytes,
            )?;
        } else {
            debug("building bzip2 decoder");
            let dec = bzip2::read::BzDecoder::new(counting);
            let ar = tar::Archive::new(dec);
            process_streaming_archive(
                ar,
                &args,
                &txm,
                &res_tx,
                &p,
                &file_bytes_total,
                &enqueue_policy,
                &io_bytes,
            )?;
        }
        debug("streaming processing finished");

        // Finish bars related to scanning
        p.pb_total.set_message("all data discovered");
        p.pb_files.set_message("all files discovered");
        p.pb_index.finish_with_message("done");
        p.pb_archive.finish_with_message("done");
        drop(txm);

        // Join mem workers
        for j in mem_workers {
            let _ = j.join();
        }
        debug("mem workers joined; joining collector");
        drop(res_tx);
        let _ = collector.join();
        debug("collector joined");
    } else {
        // ---------- Workers (random-access) ----------
        let (tx, rx) = chan::bounded::<Job>(capacity_items);
        let workers = spawn_worker_pool(
            args.threads,
            args.chunk_bytes,
            args.queue_window_chunks,
            rx,
            res_tx.clone(),
            f_arc.clone(),
            p.pb_total.clone(),
            p.pb_qbytes.clone(),
            io_bytes.clone(),
            q_bytes.clone(),
        );
        debug(format!("spawned {} workers", workers.len()));
        drop(res_tx);

        // ---------- Stream index → enqueue jobs ----------
        debug("indexing start");
        index_tar_entries(
            &f,
            tar_bytes,
            &args,
            &tx,
            &p,
            &file_bytes_total,
            &enqueue_policy,
        )?;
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
    }

    // ---------- Sort & write CSV ----------
    let recs = Arc::try_unwrap(recs_shared).unwrap().into_inner()?;
    write_results_csv(&args.output, recs)?;

    p.pb_total.finish_with_message("done");
    p.pb_files.finish_with_message("done");
    p.pb_qbytes.finish_with_message("idle");

    eprintln!("Completed! Wrote {}.", args.output.display());
    Ok(())
}
