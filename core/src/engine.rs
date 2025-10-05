use std::num::NonZeroUsize;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::thread;

use anyhow::{Context, Result};
use crossbeam_channel as chan;
use ring::digest::{Context as ShaCtx, SHA256};
use tracing::{debug, warn};

use crate::budget::ByteBudget;
use crate::config::EngineConfig;
use crate::progress::ProgressSink;
use crate::types::{
    ArchiveHandler, ArchiveReader, InlineStream, QueuedJob, Rec, WorkItem, WorkPayload,
};

pub struct Engine<P, B> {
    config: EngineConfig,
    sink: Arc<P>,
    budget: Arc<B>,
}

impl<P, B> Engine<P, B>
where
    P: ProgressSink,
    B: ByteBudget,
{
    pub fn new(config: EngineConfig, sink: P, budget: B) -> Self {
        Self {
            config,
            sink: Arc::new(sink),
            budget: Arc::new(budget),
        }
    }

    pub fn with_shared(config: EngineConfig, sink: Arc<P>, budget: Arc<B>) -> Self {
        Self {
            config,
            sink,
            budget,
        }
    }

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    pub fn run<R>(&self, mut reader: R) -> Result<Vec<Rec>>
    where
        R: ArchiveReader,
    {
        let queue_capacity = self.config.queue_capacity();
        let (job_tx, job_rx) = chan::bounded::<QueuedJob>(queue_capacity);
        let (res_tx, res_rx) = chan::unbounded::<Rec>();
        let io_bytes = Arc::new(AtomicU64::new(0));

        let worker_handles = spawn_worker_pool(
            self.config.threads(),
            self.config.chunk_bytes().get(),
            job_rx,
            res_tx.clone(),
            Arc::clone(&self.sink),
            Arc::clone(&self.budget),
            Arc::clone(&io_bytes),
        );

        let collector = spawn_collector(res_rx, Arc::clone(&self.sink));

        {
            let mut ctx = RunContext {
                sink: Arc::clone(&self.sink),
                budget: Arc::clone(&self.budget),
                job_tx: job_tx.clone(),
                res_tx: res_tx.clone(),
                window_bytes: self.config.window_bytes(),
                chunk_bytes: self.config.chunk_bytes().get(),
                discovered_bytes: 0,
                io_bytes: Arc::clone(&io_bytes),
            };
            reader.drive(&mut ctx)?;
        }

        drop(job_tx);
        drop(res_tx);

        for h in worker_handles {
            let _ = h.join();
        }

        let records = collector.join().expect("collector thread panicked");
        debug!(count = records.len(), "engine run complete");
        Ok(records)
    }
}

struct RunContext<P, B> {
    sink: Arc<P>,
    budget: Arc<B>,
    job_tx: chan::Sender<QueuedJob>,
    res_tx: chan::Sender<Rec>,
    window_bytes: u64,
    chunk_bytes: usize,
    discovered_bytes: u64,
    io_bytes: Arc<AtomicU64>,
}

impl<P, B> ArchiveHandler for RunContext<P, B>
where
    P: ProgressSink,
    B: ByteBudget,
{
    fn queue_item(&mut self, item: WorkItem, scanned_position: Option<u64>) -> Result<()> {
        self.discovered_bytes = self.discovered_bytes.saturating_add(item.size);
        self.sink.on_index_file_found(item.size);
        self.sink.on_total_discovered_set(self.discovered_bytes);
        if let Some(pos) = scanned_position {
            self.sink.on_archive_scanned(pos);
        }

        let reserve = match &item.payload {
            WorkPayload::FileSlice { .. } => self.window_bytes.min(item.size),
            WorkPayload::InMemory { .. } => item.size,
        };
        if reserve > 0 {
            self.budget.wait_for(reserve);
            let snap = self.budget.acquire(reserve);
            self.sink.on_queue_bytes(snap.used, snap.capacity);
        }

        self.job_tx
            .send(QueuedJob {
                work: item,
                reserved_bytes: reserve,
            })
            .context("send queued job")?;
        Ok(())
    }

    fn inline_item(&mut self, item: InlineStream<'_>, scanned_position: Option<u64>) -> Result<()> {
        let InlineStream { path, size, reader } = item;
        self.discovered_bytes = self.discovered_bytes.saturating_add(size);
        self.sink.on_index_file_found(size);
        self.sink.on_total_discovered_set(self.discovered_bytes);
        if let Some(pos) = scanned_position {
            self.sink.on_archive_scanned(pos);
        }
        hash_inline(
            path,
            size,
            reader,
            self.chunk_bytes,
            &self.io_bytes,
            &self.sink,
            &self.res_tx,
        )
    }

    fn non_file(&mut self, scanned_position: Option<u64>) -> Result<()> {
        if let Some(pos) = scanned_position {
            self.sink.on_archive_scanned(pos);
        }
        Ok(())
    }
}

fn hash_inline<P>(
    path: String,
    size_hint: u64,
    reader: &mut dyn std::io::Read,
    chunk_bytes: usize,
    io_bytes: &Arc<AtomicU64>,
    sink: &Arc<P>,
    res_tx: &chan::Sender<Rec>,
) -> Result<()>
where
    P: ProgressSink,
{
    let mut ctx = ShaCtx::new(&SHA256);
    let mut buf = vec![0u8; chunk_bytes.max(1)];
    let mut consumed = 0u64;
    loop {
        let read = reader
            .read(&mut buf)
            .with_context(|| format!("reading streaming payload for {path}"))?;
        if read == 0 {
            break;
        }
        ctx.update(&buf[..read]);
        consumed = consumed.saturating_add(read as u64);
        let total = io_bytes.fetch_add(read as u64, Ordering::Relaxed) + read as u64;
        sink.on_io_advanced(total);
    }
    let digest = ctx.finish();
    let rec = Rec {
        path,
        size: consumed.max(size_hint),
        hash_hex: hex::encode(digest.as_ref()),
    };
    res_tx.send(rec).ok();
    Ok(())
}

fn spawn_collector<P>(rx: chan::Receiver<Rec>, sink: Arc<P>) -> thread::JoinHandle<Vec<Rec>>
where
    P: ProgressSink,
{
    thread::spawn(move || {
        let mut recs = Vec::new();
        while let Ok(rec) = rx.recv() {
            sink.on_file_hashed();
            recs.push(rec);
        }
        recs
    })
}

fn spawn_worker_pool<P, B>(
    threads: NonZeroUsize,
    chunk_bytes: usize,
    rx: chan::Receiver<QueuedJob>,
    res_tx: chan::Sender<Rec>,
    sink: Arc<P>,
    budget: Arc<B>,
    io_bytes: Arc<AtomicU64>,
) -> Vec<thread::JoinHandle<()>>
where
    P: ProgressSink,
    B: ByteBudget,
{
    let mut workers = Vec::with_capacity(threads.get());
    for _ in 0..threads.get() {
        let rx = rx.clone();
        let res_tx = res_tx.clone();
        let sink = Arc::clone(&sink);
        let budget = Arc::clone(&budget);
        let io_bytes = Arc::clone(&io_bytes);
        workers.push(thread::spawn(move || {
            worker_loop(rx, res_tx, sink, budget, io_bytes, chunk_bytes)
        }));
    }
    workers
}

fn worker_loop<P, B>(
    rx: chan::Receiver<QueuedJob>,
    res_tx: chan::Sender<Rec>,
    sink: Arc<P>,
    budget: Arc<B>,
    io_bytes: Arc<AtomicU64>,
    chunk_bytes: usize,
) where
    P: ProgressSink,
    B: ByteBudget,
{
    let mut buf = vec![0u8; chunk_bytes.max(1)];
    while let Ok(job) = rx.recv() {
        let QueuedJob {
            work,
            mut reserved_bytes,
        } = job;
        debug!(path = %work.path, size = work.size, "worker received job");
        let mut ctx = ShaCtx::new(&SHA256);
        let mut success = true;
        match work.payload {
            WorkPayload::FileSlice { file, offset, .. } => {
                let mut pos = 0u64;
                while pos < work.size {
                    let want = std::cmp::min(chunk_bytes as u64, work.size - pos) as usize;
                    let read = read_file_slice(&file, offset + pos, &mut buf[..want]);
                    let read = match read {
                        Ok(n) => n,
                        Err(err) => {
                            warn!(
                                path = %work.path,
                                error = %err,
                                "read_at error; aborting job"
                            );
                            success = false;
                            break;
                        }
                    };
                    if read == 0 {
                        break;
                    }
                    ctx.update(&buf[..read]);
                    pos += read as u64;
                    release_reserved(&budget, &sink, &mut reserved_bytes, read as u64);
                    advance_io(&io_bytes, &sink, read as u64);
                }
            }
            WorkPayload::InMemory { data } => {
                let mut pos = 0usize;
                while pos < data.len() {
                    let end = std::cmp::min(pos + chunk_bytes, data.len());
                    ctx.update(&data[pos..end]);
                    let read = (end - pos) as u64;
                    pos = end;
                    release_reserved(&budget, &sink, &mut reserved_bytes, read);
                    advance_io(&io_bytes, &sink, read);
                }
            }
        }
        if reserved_bytes > 0 {
            let snap = budget.release(reserved_bytes);
            sink.on_queue_bytes(snap.used, snap.capacity);
        }
        if !success {
            continue;
        }
        let digest = ctx.finish();
        let rec = Rec {
            path: work.path,
            size: work.size,
            hash_hex: hex::encode(digest.as_ref()),
        };
        res_tx.send(rec).ok();
    }
}

fn release_reserved<P, B>(budget: &Arc<B>, sink: &Arc<P>, reserved: &mut u64, bytes: u64)
where
    P: ProgressSink,
    B: ByteBudget,
{
    if *reserved == 0 || bytes == 0 {
        return;
    }
    let release = (*reserved).min(bytes);
    *reserved -= release;
    let snap = budget.release(release);
    sink.on_queue_bytes(snap.used, snap.capacity);
}

fn advance_io<P>(io_bytes: &Arc<AtomicU64>, sink: &Arc<P>, delta: u64)
where
    P: ProgressSink,
{
    if delta == 0 {
        return;
    }
    let total = io_bytes.fetch_add(delta, Ordering::Relaxed) + delta;
    sink.on_io_advanced(total);
}

#[cfg(unix)]
fn read_file_slice(file: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::os::unix::fs::FileExt;
    file.read_at(buf, offset)
}

#[cfg(windows)]
fn read_file_slice(file: &std::fs::File, offset: u64, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::os::windows::fs::FileExt;
    file.seek_read(buf, offset)
}
