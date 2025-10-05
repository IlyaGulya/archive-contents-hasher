use anyhow::Result;
use crossbeam_channel as chan;
use ring::digest::{Context as ShaCtx, SHA256};
use std::io::Read;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use crate::args::Args;
use crate::logging::debug;
use crate::pipeline::EnqueuePolicy;
use crate::progress::Progress;
use crate::types::{MemJob, Rec};

pub fn process_streaming_archive<R: Read>(
    mut ar: tar::Archive<R>,
    args: &Args,
    tx_mem: &chan::Sender<MemJob>,
    res_tx: &chan::Sender<Rec>,
    p: &Progress,
    file_bytes_total: &Arc<AtomicU64>,
    enqueue: &dyn EnqueuePolicy,
    io_bytes: &Arc<AtomicU64>,
) -> Result<()> {
    let mut files = 0usize;
    let chunk = args.chunk_bytes;
    for e in ar.entries()? {
        let mut entry = match e {
            Ok(x) => x,
            Err(err) => {
                eprintln!("Skipping entry with error: {err}");
                continue;
            }
        };

        let header = entry.header().clone();
        let size = header.size().unwrap_or(0);

        if !header.entry_type().is_file() {
            // Update archive scan progress implicitly via reader; still count in index scan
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

        // update totals discovered
        let t = file_bytes_total.fetch_add(size, Ordering::Relaxed) + size;
        if t > p.pb_total.length().unwrap_or(0) {
            p.pb_total.set_length(t);
        }
        p.pb_files.set_length(p.pb_files.length().unwrap_or(0) + 1);
        p.pb_index.inc(1);

        debug(format!("streaming entry: path={path} size={size}"));
        if size as usize <= args.small_file_threshold {
            // Buffer fully, then enqueue for mem workers
            enqueue.wait_permit(size);
            let mut buf = Vec::with_capacity(size as usize);
            if let Err(e) = entry.read_to_end(&mut buf) {
                eprintln!("read error {}: {}", path, e);
                continue;
            }
            debug(format!(
                "enqueue small memjob: path={} bytes={}",
                path,
                buf.len()
            ));
            let _ = tx_mem.send(MemJob { path, data: buf });
            enqueue.account_enqueued(size);
        } else {
            // Hash in place (sequentially) without queueing
            let mut ctx = ShaCtx::new(&SHA256);
            let mut consumed: u64 = 0;
            let mut buf = vec![0u8; chunk];
            debug(format!(
                "hashing large file inline: path={} size={}",
                path, size
            ));
            loop {
                let want = std::cmp::min(buf.len() as u64, size - consumed) as usize;
                if want == 0 {
                    break;
                }
                let n = match entry.read(&mut buf[..want]) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) => {
                        eprintln!("read error {}: {}", path, e);
                        break;
                    }
                };
                ctx.update(&buf[..n]);
                consumed += n as u64;
                let tot = io_bytes.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
                p.pb_total.set_position(tot);
            }
            debug(format!("inline hash done: path={} bytes={}", path, size));
            let hex = hex::encode(ctx.finish().as_ref());
            let _ = res_tx.send(Rec {
                path,
                size,
                hash_hex: hex,
            });
            files += 1;
        }
    }
    debug(format!("streaming done: files={files}"));
    Ok(())
}

/// A reader wrapper that advances a progress bar as bytes are read.
pub struct CountingReader<R: Read> {
    inner: R,
    on_read: Box<dyn Fn(u64) + Send>,
}

impl<R: Read> CountingReader<R> {
    pub fn new(inner: R, on_read: Box<dyn Fn(u64) + Send>) -> Self {
        Self { inner, on_read }
    }
}

impl<R: Read> Read for CountingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0 {
            (self.on_read)(n as u64);
        }
        Ok(n)
    }
}
