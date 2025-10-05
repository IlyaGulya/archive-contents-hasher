use crossbeam_channel as chan;
use indicatif::ProgressBar;
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::thread;

#[cfg(unix)]
use std::os::unix::fs::FileExt;
#[cfg(windows)]
use std::os::windows::fs::FileExt;

use crate::logging::debug;
use crate::types::{Job, MemJob, Rec};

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
    loop {
        debug("worker waiting for job");
        let Ok(job) = rx.recv() else {
            debug("worker channel closed");
            break;
        };
        debug(format!(
            "worker got job: path={} off={} size={}",
            job.path, job.off, job.size
        ));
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

            if n == 0 {
                debug("read 0 bytes -> break");
                break;
            }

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
        let _ = res_tx.send(Rec {
            path: job.path.clone(),
            size: job.size,
            hash_hex: hex,
        });
        debug(format!(
            "worker finished job: path={} size={}",
            job.path, job.size
        ));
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
            worker_loop(
                rx,
                res_tx,
                f,
                pb_total,
                pb_qbytes,
                io_bytes,
                q_bytes,
                chunk,
                window_chunks,
            )
        }));
    }
    workers
}

fn mem_worker_loop(
    rx: chan::Receiver<MemJob>,
    res_tx: chan::Sender<Rec>,
    pb_total: ProgressBar,
    pb_qbytes: ProgressBar,
    io_bytes: Arc<AtomicU64>,
    q_bytes: Arc<AtomicU64>,
    chunk: u64,
) {
    loop {
        debug("mem-worker waiting for job");
        let Ok(job) = rx.recv() else {
            debug("mem-worker channel closed");
            break;
        };
        debug(format!(
            "mem-worker got job: path={} size={}",
            job.path,
            job.data.len()
        ));

        let mut ctx = ShaCtx::new(&SHA256);
        let mut pos: usize = 0;
        while pos < job.data.len() {
            let end = std::cmp::min(pos + chunk as usize, job.data.len());
            ctx.update(&job.data[pos..end]);
            let n = end - pos;
            pos = end;

            let tot = io_bytes.fetch_add(n as u64, Ordering::Relaxed) + n as u64;
            pb_total.set_position(tot);

            let after = q_bytes.fetch_sub(n as u64, Ordering::Relaxed) - n as u64;
            pb_qbytes.set_position(after);
        }

        let digest = ctx.finish();
        let hex = hex::encode(digest.as_ref());
        let _ = res_tx.send(Rec {
            path: job.path.clone(),
            size: job.data.len() as u64,
            hash_hex: hex,
        });
        debug(format!(
            "mem-worker finished job: path={} size={}",
            job.path,
            job.data.len()
        ));
    }
}

pub fn spawn_mem_worker_pool(
    threads: usize,
    chunk_bytes: usize,
    rx: chan::Receiver<MemJob>,
    res_tx: chan::Sender<Rec>,
    pb_total: ProgressBar,
    pb_qbytes: ProgressBar,
    io_bytes: Arc<AtomicU64>,
    q_bytes: Arc<AtomicU64>,
) -> Vec<thread::JoinHandle<()>> {
    let mut workers = Vec::with_capacity(threads);
    for _ in 0..threads {
        let rx = rx.clone();
        let res_tx = res_tx.clone();
        let pb_total = pb_total.clone();
        let pb_qbytes = pb_qbytes.clone();
        let io_bytes = io_bytes.clone();
        let q_bytes = q_bytes.clone();
        let chunk = chunk_bytes as u64;
        workers.push(thread::spawn(move || {
            mem_worker_loop(rx, res_tx, pb_total, pb_qbytes, io_bytes, q_bytes, chunk)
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
        loop {
            let Ok(r) = res_rx.recv() else {
                debug("collector channel closed");
                break;
            };
            debug(format!(
                "collector got result: {} ({} bytes)",
                r.path, r.size
            ));
            pb_files.inc(1);
            let mut v = recs_for_writer.lock().unwrap();
            v.push(r);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_channel as chan;
    use indicatif::ProgressBar;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn worker_pool_hashes_and_collector_accumulates() {
        // temp file
        let mut tf = NamedTempFile::new().unwrap();
        let data = b"abc123";
        tf.write_all(data).unwrap();
        let f = Arc::new(File::open(tf.path()).unwrap());

        let (tx, rx) = chan::bounded::<Job>(2);
        let (res_tx, res_rx) = chan::unbounded::<Rec>();
        let pb_total = ProgressBar::new(data.len() as u64);
        let pb_qbytes = ProgressBar::new(0);
        let io_bytes = Arc::new(AtomicU64::new(0));
        let q_bytes = Arc::new(AtomicU64::new(0));

        let workers = spawn_worker_pool(
            1,
            4,
            2,
            rx,
            res_tx.clone(),
            f.clone(),
            pb_total.clone(),
            pb_qbytes.clone(),
            io_bytes.clone(),
            q_bytes.clone(),
        );

        let recs = Arc::new(Mutex::new(Vec::new()));
        let collector = spawn_result_collector(res_rx, ProgressBar::new(0), recs.clone());

        // reserve budget must match reserved window for this job to avoid underflow
        let job_cost = data.len() as u64; // window >= size in this test
        q_bytes.store(job_cost, Ordering::Relaxed);
        pb_qbytes.set_length(job_cost);
        pb_qbytes.set_position(job_cost);
        tx.send(Job {
            path: "file".into(),
            off: 0,
            size: data.len() as u64,
        })
        .unwrap();

        // Stop workers: close tx by dropping all senders, then join workers
        drop(tx);
        drop(res_tx);
        for h in workers {
            let _ = h.join();
        }

        // Now join collector after workers are done
        collector.join().unwrap();
        let v = recs.lock().unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].size, data.len() as u64);
    }
}
