mod args;
mod progress;

use std::fs::File;
use std::io::{self, Write};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use args::Args;
use clap::Parser;
use corelib::{
    AdaptiveBudget, Engine, EngineConfig, FixedBudget, Rec, StreamingTar, UncompressedTar,
};
use progress::{ProgressReader, ProgressUi};
use tracing::info;

fn main() -> Result<()> {
    let args = Args::parse();
    init_tracing(args.debug)?;

    let config = build_config(&args)?;
    let input_meta =
        std::fs::metadata(&args.input).with_context(|| format!("stat {}", args.input.display()))?;
    let progress = ProgressUi::new(input_meta.len());
    let sink = progress.sink();

    let recs = if let Some(mb) = args.queue_mem_mb {
        let bytes = mb * 1024 * 1024;
        info!(queue_mem_mb = mb, bytes, "using fixed queue budget");
        let budget = Arc::new(FixedBudget::new(bytes));
        run_with_budget(config, sink.clone(), budget, &args, input_meta.len())?
    } else {
        let budget = build_adaptive_budget(&args, config.chunk_bytes(), config.threads())?;
        run_with_budget(config, sink.clone(), budget, &args, input_meta.len())?
    };

    write_results_csv(&args.output, recs)?;
    progress.finish_success(&args.output);
    Ok(())
}

fn build_config(args: &Args) -> Result<EngineConfig> {
    let threads = args.threads_non_zero()?;
    let chunk_bytes = args.chunk_bytes_non_zero()?;
    let queue_mul = args.queue_mul_non_zero()?;
    let queue_window = args.queue_window_chunks_non_zero()?;
    EngineConfig::builder()
        .threads(threads)
        .chunk_bytes(chunk_bytes)
        .queue_depth_multiplier(queue_mul)
        .queue_window_chunks(queue_window)
        .small_file_threshold(args.small_file_threshold)
        .build()
}

fn build_adaptive_budget(
    args: &Args,
    chunk_bytes: NonZeroUsize,
    threads: NonZeroUsize,
) -> Result<Arc<AdaptiveBudget>> {
    let reserve = args.reserve_free_mb * 1024 * 1024;
    let chunk = chunk_bytes.get() as u64;
    let threads = threads.get() as u64;
    let floor = (threads * chunk * 2).max(64 * 1024 * 1024);
    let refresh = Duration::from_millis(args.mem_refresh_ms);
    let budget = AdaptiveBudget::new(reserve, refresh, floor)?;
    Ok(Arc::new(budget))
}

fn run_with_budget<B>(
    config: EngineConfig,
    sink: Arc<progress::IndicatifSink>,
    budget: Arc<B>,
    args: &Args,
    tar_bytes: u64,
) -> Result<Vec<Rec>>
where
    B: corelib::ByteBudget,
{
    let small_file_threshold = config.streaming().small_file_threshold;
    let engine = Engine::with_shared(config, Arc::clone(&sink), budget);
    let format = detect_format(&args.input);

    let file =
        File::open(&args.input).with_context(|| format!("opening {}", args.input.display()))?;

    match format {
        ArchiveFormat::Uncompressed => engine.run(UncompressedTar::new(file, tar_bytes)?),
        compressed => {
            let reader = ProgressReader::new(file, Arc::clone(&sink));
            let decoder: Box<dyn io::Read + Send> = match compressed {
                ArchiveFormat::Gzip => Box::new(flate2::read::GzDecoder::new(reader)),
                ArchiveFormat::Xz => Box::new(xz2::read::XzDecoder::new(reader)),
                ArchiveFormat::Bzip2 => Box::new(bzip2::read::BzDecoder::new(reader)),
                ArchiveFormat::Uncompressed => unreachable!(),
            };

            engine.run(StreamingTar::new(decoder, small_file_threshold))
        }
    }
}

fn write_results_csv(output: &Path, mut recs: Vec<Rec>) -> Result<()> {
    recs.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));

    let mut out: Box<dyn Write> = if output == Path::new("-") {
        Box::new(io::stdout().lock())
    } else {
        Box::new(File::create(output).with_context(|| format!("creating {}", output.display()))?)
    };

    let mut w = csv::WriterBuilder::new()
        .has_headers(false)
        .from_writer(&mut out);
    for rec in recs {
        w.write_record(&[rec.path, rec.size.to_string(), rec.hash_hex])?;
    }
    w.flush()?;
    drop(w);
    out.flush()?;
    Ok(())
}

fn init_tracing(debug: bool) -> Result<()> {
    let builder = tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_target(false)
        .with_env_filter(match debug {
            true => "debug",
            false => "info",
        });
    builder.try_init().ok();
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ArchiveFormat {
    Uncompressed,
    Gzip,
    Xz,
    Bzip2,
}

fn detect_format(path: &Path) -> ArchiveFormat {
    let lower = path
        .file_name()
        .and_then(|s| s.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    if lower.ends_with(".tar.gz") || lower.ends_with(".tgz") {
        ArchiveFormat::Gzip
    } else if lower.ends_with(".tar.xz") || lower.ends_with(".txz") {
        ArchiveFormat::Xz
    } else if lower.ends_with(".tar.bz2") || lower.ends_with(".tbz") || lower.ends_with(".tbz2") {
        ArchiveFormat::Bzip2
    } else {
        ArchiveFormat::Uncompressed
    }
}
