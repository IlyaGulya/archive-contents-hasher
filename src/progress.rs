use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

static TICKS_ENABLED: AtomicBool = AtomicBool::new(true);

pub fn set_ticks_enabled(enabled: bool) {
    TICKS_ENABLED.store(enabled, Ordering::Relaxed);
}

pub struct Progress {
    pub _mp: MultiProgress,
    pub pb_total: ProgressBar,
    pub pb_files: ProgressBar,
    pub pb_index: ProgressBar,
    pub pb_qbytes: ProgressBar,
    pub pb_archive: ProgressBar,
}

pub fn setup_progress(tar_bytes: u64) -> Progress {
    let plain =
        std::env::var("ACH_PLAIN").ok().as_deref() == Some("1") || !atty::is(atty::Stream::Stderr);
    let mp = if plain {
        MultiProgress::with_draw_target(ProgressDrawTarget::hidden())
    } else {
        MultiProgress::new()
    };
    let enable_ticks = TICKS_ENABLED.load(Ordering::Relaxed);

    // Data hashed (bytes, of discovered) — no ETA per request
    let style_bytes_total = ProgressStyle::with_template(
        "{prefix:.bold} [{bar:40.cyan/blue}] {bytes:>9}/{total_bytes:<9}  {binary_bytes_per_sec}",
    )
    .unwrap()
    .progress_chars("##-");

    // Files hashed (done / found)
    let style_files =
        ProgressStyle::with_template("{prefix:.bold} [{bar:40.green/black}] {pos}/{len} files")
            .unwrap()
            .progress_chars("##-");

    // Files found (during scan)
    let style_index =
        ProgressStyle::with_template("{prefix:.bold} {spinner} {pos} files found").unwrap();

    // Staged in pipeline (bytes)
    let style_qbytes = ProgressStyle::with_template(
        "{prefix:.bold} [{bar:40.magenta/black}] {bytes:>9}/{total_bytes:<9}  {msg}",
    )
    .unwrap()
    .progress_chars("=>-");

    // Scanning .tar (bytes through file) — with speed and ETA
    let style_archive = ProgressStyle::with_template(
        "{prefix:.bold} [{bar:40.blue/black}] {bytes:>9}/{total_bytes:<9}  {binary_bytes_per_sec}  ETA {eta}",
    )
    .unwrap()
    .progress_chars("##-");

    // Bars
    let pb_total = mp.add(ProgressBar::new(0));
    pb_total.set_style(style_bytes_total.clone());
    pb_total.set_prefix("Data hashed (bytes, of discovered)");
    pb_total.set_message("scanning… totals growing");
    if enable_ticks {
        pb_total.enable_steady_tick(Duration::from_millis(120));
    }

    let pb_files = mp.add(ProgressBar::new(0));
    pb_files.set_style(style_files.clone());
    pb_files.set_prefix("Files hashed (done / found)");
    pb_files.set_message("scanning… totals growing");
    if enable_ticks {
        pb_files.enable_steady_tick(Duration::from_millis(200));
    }

    let pb_index = mp.add(ProgressBar::new(0));
    pb_index.set_style(style_index.clone());
    pb_index.set_prefix("Files found (during scan)");
    if enable_ticks {
        pb_index.enable_steady_tick(Duration::from_millis(250));
    }

    let pb_qbytes = mp.add(ProgressBar::new(0));
    pb_qbytes.set_style(style_qbytes.clone());
    pb_qbytes.set_prefix("Staged in pipeline (bytes)");
    if enable_ticks {
        pb_qbytes.enable_steady_tick(Duration::from_millis(200));
    }

    let pb_archive = mp.add(ProgressBar::new(tar_bytes));
    pb_archive.set_style(style_archive);
    pb_archive.set_prefix("Scanning .tar (bytes through file)");
    if enable_ticks {
        pb_archive.enable_steady_tick(Duration::from_millis(200));
    }

    Progress {
        _mp: mp,
        pb_total,
        pb_files,
        pb_index,
        pb_qbytes,
        pb_archive,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_has_expected_prefixes_and_lengths() {
        let tar_bytes = 12345;
        let p = setup_progress(tar_bytes);
        assert_eq!(p.pb_total.length().unwrap_or(0), 0);
        assert_eq!(p.pb_files.length().unwrap_or(0), 0);
        assert_eq!(p.pb_index.length().unwrap_or(0), 0);
        assert_eq!(p.pb_qbytes.length().unwrap_or(0), 0);
        assert_eq!(p.pb_archive.length().unwrap_or(0), tar_bytes);

        assert_eq!(p.pb_total.prefix(), "Data hashed (bytes, of discovered)");
        assert_eq!(p.pb_files.prefix(), "Files hashed (done / found)");
        assert_eq!(p.pb_index.prefix(), "Files found (during scan)");
        assert_eq!(p.pb_qbytes.prefix(), "Staged in pipeline (bytes)");
        assert_eq!(p.pb_archive.prefix(), "Scanning .tar (bytes through file)");
    }
}
