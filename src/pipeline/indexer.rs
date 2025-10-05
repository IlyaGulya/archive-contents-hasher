use anyhow::Result;
use crossbeam_channel as chan;
use std::fs::File;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use crate::args::Args;
use crate::logging::debug;
use crate::pipeline::EnqueuePolicy;
use crate::progress::Progress;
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
    let mut files = 0usize;
    for e in ar.entries_with_seek()? {
        let entry = match e {
            Ok(x) => x,
            Err(err) => {
                eprintln!("Skipping entry with error: {err}");
                continue;
            }
        };

        let header_pos = entry.raw_file_position();
        // tar::Entry::raw_file_position here appears to point to the start of the data area
        // for entries_with_seek; use it directly for data offset.
        let data_off = header_pos;

        let header = entry.header();
        let size = header.size().unwrap_or(0);

        let size_padded = ((size + 511) / 512) * 512;
        let scanned_through = data_off.saturating_add(size_padded);
        if scanned_through <= tar_bytes {
            p.pb_archive.set_position(scanned_through);
        }

        if !header.entry_type().is_file() {
            continue;
        }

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

        let t = file_bytes_total.fetch_add(size, Ordering::Relaxed) + size;
        if t > p.pb_total.length().unwrap_or(0) {
            p.pb_total.set_length(t);
        }
        p.pb_files.set_length(p.pb_files.length().unwrap_or(0) + 1);
        p.pb_index.inc(1);

        let window_bytes = (args.queue_window_chunks as u64) * (args.chunk_bytes as u64);
        let job_cost = std::cmp::min(size, window_bytes);

        debug(format!(
            "indexer enqueue: path={path} size={size} cost={job_cost}"
        ));
        enqueue.wait_permit(job_cost);
        let _ = tx.send(Job {
            path,
            off: data_off,
            size,
        });
        enqueue.account_enqueued(job_cost);
        files += 1;
    }
    debug(format!("indexer done: files={files}"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::EnqueuePolicy;
    use crate::progress::setup_progress;
    use clap::Parser;
    use crossbeam_channel as chan;
    use tempfile::NamedTempFile;

    struct NoopPolicy;
    impl EnqueuePolicy for NoopPolicy {
        fn wait_permit(&self, _needed: u64) {}
        fn account_enqueued(&self, _cost: u64) {}
    }

    #[test]
    fn indexes_files_and_updates_bars() {
        // build small tar
        let tf = NamedTempFile::new().unwrap();
        {
            let file = std::fs::File::create(tf.path()).unwrap();
            let mut builder = tar::Builder::new(file);
            let data = b"x";
            let mut h = tar::Header::new_gnu();
            h.set_path("a.txt").unwrap();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            builder.append(&h, &data[..]).unwrap();
            builder.finish().unwrap();
        }
        let md = std::fs::metadata(tf.path()).unwrap();
        let tar_bytes = md.len();

        let args = crate::args::Args::try_parse_from(["prog", "in", "out"]).unwrap();
        let p = setup_progress(tar_bytes);
        let (tx, rx) = chan::bounded::<Job>(4);
        let file = std::fs::File::open(tf.path()).unwrap();
        let total = Arc::new(AtomicU64::new(0));
        let policy = NoopPolicy;

        index_tar_entries(&file, tar_bytes, &args, &tx, &p, &total, &policy).unwrap();
        drop(tx);
        let jobs: Vec<Job> = rx.try_iter().collect();
        assert_eq!(jobs.len(), 1);
        assert_eq!(p.pb_files.length().unwrap_or(0), 1);
        assert_eq!(p.pb_total.length().unwrap_or(0), jobs[0].size);
    }
}
