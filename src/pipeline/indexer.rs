use anyhow::Result;
use crossbeam_channel as chan;
use std::fs::File;
use std::sync::{atomic::{AtomicU64, Ordering}, Arc};
 

use crate::args::Args;
use crate::progress::Progress;
use crate::pipeline::EnqueuePolicy;
use crate::types::Job;

pub fn index_tar_entries(
    f: &File,
    tar_bytes: u64,
    args: &Args,
    tx: &chan::Sender<Job>,
    p: &Progress,
    file_bytes_total: &Arc<AtomicU64>,
    enqueue: &dyn EnqueuePolicy,
) -> Result<()> {
    let mut ar = tar::Archive::new(f);
    for e in ar.entries_with_seek()? {
        let entry = match e {
            Ok(x) => x,
            Err(err) => { eprintln!("Skipping entry with error: {err}"); continue; }
        };

        let header_pos = entry.raw_file_position();
        let data_off = header_pos + 512;

        let header = entry.header();
        let size = header.size().unwrap_or(0);

        let size_padded = ((size + 511) / 512) * 512;
        let scanned_through = data_off.saturating_add(size_padded);
        if scanned_through <= tar_bytes { p.pb_archive.set_position(scanned_through); }

        if !header.entry_type().is_file() { continue; }

        let path = entry
            .path()
            .ok()
            .and_then(|p| p.into_owned().into_os_string().into_string().ok())
            .unwrap_or_else(|| "<invalid-utf8>".to_string());
        let path = if path.starts_with("./") { path[2..].to_string() } else { path };

        let t = file_bytes_total.fetch_add(size, Ordering::Relaxed) + size;
        if t > p.pb_total.length().unwrap_or(0) { p.pb_total.set_length(t); }
        p.pb_files.set_length(p.pb_files.length().unwrap_or(0) + 1);
        p.pb_index.inc(1);

        let window_bytes = (args.queue_window_chunks as u64) * (args.chunk_bytes as u64);
        let job_cost = std::cmp::min(size, window_bytes);

        enqueue.wait_permit(job_cost);
        let _ = tx.send(Job { path, off: data_off, size });
        enqueue.account_enqueued(job_cost);
    }
    Ok(())
}
