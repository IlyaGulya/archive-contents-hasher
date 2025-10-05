use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use atty::Stream;
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};

use corelib::ProgressSink;
use std::io::Read;

static TICKS_ENABLED: AtomicBool = AtomicBool::new(true);

#[allow(dead_code)]
pub fn set_ticks_enabled(enabled: bool) {
    TICKS_ENABLED.store(enabled, Ordering::Relaxed);
}

pub struct ProgressUi {
    _multi: MultiProgress,
    sink: Arc<IndicatifSink>,
}

impl ProgressUi {
    pub fn new(total_archive_bytes: u64) -> Self {
        let plain =
            std::env::var("ACH_PLAIN").ok().as_deref() == Some("1") || !atty::is(Stream::Stderr);
        let multi = if plain {
            MultiProgress::with_draw_target(ProgressDrawTarget::hidden())
        } else {
            MultiProgress::new()
        };

        let enable_ticks = TICKS_ENABLED.load(Ordering::Relaxed);

        let style_bytes_total = ProgressStyle::with_template(
            "{prefix:.bold} [{bar:40.cyan/blue}] {bytes:>9}/{total_bytes:<9}  {binary_bytes_per_sec}",
        )
        .unwrap()
        .progress_chars("##-");
        let style_files =
            ProgressStyle::with_template("{prefix:.bold} [{bar:40.green/black}] {pos}/{len} files")
                .unwrap()
                .progress_chars("##-");
        let style_index =
            ProgressStyle::with_template("{prefix:.bold} {spinner} {pos} files found").unwrap();
        let style_queue = ProgressStyle::with_template(
            "{prefix:.bold} [{bar:40.magenta/black}] {bytes:>9}/{total_bytes:<9}  {msg}",
        )
        .unwrap()
        .progress_chars("=>-");
        let style_archive = ProgressStyle::with_template(
            "{prefix:.bold} [{bar:40.blue/black}] {bytes:>9}/{total_bytes:<9}  {binary_bytes_per_sec}  ETA {eta}",
        )
        .unwrap()
        .progress_chars("##-");

        let pb_total = multi.add(ProgressBar::new(0));
        pb_total.set_style(style_bytes_total.clone());
        pb_total.set_prefix("Data hashed (bytes, of discovered)");
        pb_total.set_message("scanning… totals growing");
        if enable_ticks {
            pb_total.enable_steady_tick(Duration::from_millis(120));
        }

        let pb_files = multi.add(ProgressBar::new(0));
        pb_files.set_style(style_files.clone());
        pb_files.set_prefix("Files hashed (done / found)");
        pb_files.set_message("scanning… totals growing");
        if enable_ticks {
            pb_files.enable_steady_tick(Duration::from_millis(200));
        }

        let pb_index = multi.add(ProgressBar::new(0));
        pb_index.set_style(style_index);
        pb_index.set_prefix("Files found (during scan)");
        if enable_ticks {
            pb_index.enable_steady_tick(Duration::from_millis(250));
        }

        let pb_queue = multi.add(ProgressBar::new(0));
        pb_queue.set_style(style_queue);
        pb_queue.set_prefix("Staged in pipeline (bytes)");
        if enable_ticks {
            pb_queue.enable_steady_tick(Duration::from_millis(200));
        }

        let pb_archive = multi.add(ProgressBar::new(total_archive_bytes));
        pb_archive.set_style(style_archive);
        pb_archive.set_prefix("Scanning .tar (bytes through file)");
        if enable_ticks {
            pb_archive.enable_steady_tick(Duration::from_millis(200));
        }

        let inner = Arc::new(IndicatifInner {
            pb_total: pb_total.clone(),
            pb_files: pb_files.clone(),
            pb_index: pb_index.clone(),
            pb_queue: pb_queue.clone(),
            pb_archive: pb_archive.clone(),
            discovered_files: AtomicU64::new(0),
            discovered_bytes: AtomicU64::new(0),
        });
        let sink = Arc::new(IndicatifSink { inner });
        Self {
            _multi: multi,
            sink,
        }
    }

    pub fn sink(&self) -> Arc<IndicatifSink> {
        Arc::clone(&self.sink)
    }

    pub fn finish_success(&self, output: &Path) {
        self.sink.finish_success(output);
    }
}

struct IndicatifInner {
    pb_total: ProgressBar,
    pb_files: ProgressBar,
    pb_index: ProgressBar,
    pb_queue: ProgressBar,
    pb_archive: ProgressBar,
    discovered_files: AtomicU64,
    discovered_bytes: AtomicU64,
}

pub struct IndicatifSink {
    inner: Arc<IndicatifInner>,
}

pub struct ProgressReader<R> {
    inner: R,
    sink: Arc<IndicatifSink>,
    position: u64,
}

impl<R> ProgressReader<R> {
    pub fn new(inner: R, sink: Arc<IndicatifSink>) -> Self {
        Self {
            inner,
            sink,
            position: 0,
        }
    }
}

impl<R> Read for ProgressReader<R>
where
    R: Read,
{
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        if n > 0 {
            self.position = self.position.saturating_add(n as u64);
            self.sink.on_archive_scanned(self.position);
        }
        Ok(n)
    }
}

impl IndicatifSink {
    fn finish_success(&self, output: &Path) {
        self.inner.pb_total.finish_with_message("done");
        self.inner.pb_files.finish_with_message("done");
        self.inner.pb_index.finish_with_message("done");
        self.inner.pb_queue.finish_with_message("idle");
        self.inner.pb_archive.finish_with_message("done");
        eprintln!("Completed! Wrote {}.", output.display());
    }
}

impl ProgressSink for IndicatifSink {
    fn on_index_file_found(&self, bytes: u64) {
        let files = self
            .inner
            .discovered_files
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        self.inner.pb_index.inc(1);
        self.inner.pb_files.set_length(files);
        self.inner
            .discovered_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    fn on_archive_scanned(&self, bytes: u64) {
        let len = self.inner.pb_archive.length().unwrap_or(u64::MAX);
        self.inner.pb_archive.set_position(bytes.min(len));
    }

    fn on_total_discovered_set(&self, total: u64) {
        self.inner.pb_total.set_length(total);
    }

    fn on_io_advanced(&self, bytes_total: u64) {
        self.inner.pb_total.set_position(bytes_total);
    }

    fn on_queue_bytes(&self, used: u64, cap: u64) {
        self.inner.pb_queue.set_length(cap);
        self.inner.pb_queue.set_position(used.min(cap));
        if cap > 0 {
            let used_mib = used as f64 / (1024.0 * 1024.0);
            let cap_mib = cap as f64 / (1024.0 * 1024.0);
            self.inner
                .pb_queue
                .set_message(format!("{used_mib:.1}/{cap_mib:.1} MiB"));
        }
    }

    fn on_file_hashed(&self) {
        self.inner.pb_files.inc(1);
    }
}
