use crossbeam_channel as chan;
use indicatif::ProgressBar;
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::sync::{atomic::{AtomicU64, Ordering}, Arc};
use std::thread;

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

use crate::types::{Job, Rec};

fn worker_loop(
    rx: chan::Receiver<Job>,
    res_tx: chan::Sender<Rec>,
    f: Arc<File>,
    pb_total: ProgressBar,
    pb_qbytes: ProgressBar,
    io_bytes: Arc<AtomicU64>,
    q_bytes: Arc<AtomicU64>,
    chunk: u64,
    window_chunks: u64,
) {
    let mut buf = vec![0u8; chunk as usize];
    while let Ok(job) = rx.recv() {
        let mut ctx = ShaCtx::new(&SHA256);
        let mut pos: u64 = 0;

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

            if n == 0 { break; }

            ctx.update(&buf[..n]);
            pos += n as u64;

            let tot = io_bytes.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
            pb_total.set_position(tot);

            if budget_left > 0 {
                let give_back = std::cmp::min(budget_left, n as u64);
                let after = q_bytes.fetch_sub(give_back, Ordering::Relaxed) - give_back;
                pb_qbytes.set_position(after);
                budget_left -= give_back;
            }
        }

        if budget_left > 0 {
            let after = q_bytes.fetch_sub(budget_left, Ordering::Relaxed) - budget_left;
            pb_qbytes.set_position(after);
        }

        let digest = ctx.finish();
        let hex = hex::encode(digest.as_ref());
        let _ = res_tx.send(Rec { path: job.path, size: job.size, hash_hex: hex });
    }
}

pub fn spawn_worker_pool(
    threads: usize,
    chunk_bytes: usize,
    window_chunks: usize,
    rx: chan::Receiver<Job>,
    res_tx: chan::Sender<Rec>,
    f: Arc<File>,
    pb_total: ProgressBar,
    pb_qbytes: ProgressBar,
    io_bytes: Arc<AtomicU64>,
    q_bytes: Arc<AtomicU64>,
) -> Vec<thread::JoinHandle<()>> {
    let mut workers = Vec::with_capacity(threads);
    for _ in 0..threads {
        let rx = rx.clone();
        let res_tx = res_tx.clone();
        let f = f.clone();
        let pb_total = pb_total.clone();
        let pb_qbytes = pb_qbytes.clone();
        let io_bytes = io_bytes.clone();
        let q_bytes = q_bytes.clone();
        let chunk = chunk_bytes as u64;
        let window_chunks = window_chunks as u64;
        workers.push(thread::spawn(move || {
            worker_loop(rx, res_tx, f, pb_total, pb_qbytes, io_bytes, q_bytes, chunk, window_chunks)
        }));
    }
    workers
}

use std::sync::Mutex;
pub fn spawn_result_collector(
    res_rx: chan::Receiver<Rec>,
    pb_files: ProgressBar,
    recs_for_writer: Arc<Mutex<Vec<Rec>>>,
) -> std::thread::JoinHandle<()> {
    thread::spawn(move || {
        while let Ok(r) = res_rx.recv() {
            pb_files.inc(1);
            let mut v = recs_for_writer.lock().unwrap();
            v.push(r);
        }
    })
}
