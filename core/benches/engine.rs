use std::fs::File;
use std::io::{Cursor, Write};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use bzip2::write::BzEncoder;
use bzip2::Compression as BzipCompression;
use corelib::{Engine, EngineConfig, FixedBudget, NullProgress, StreamingTar, UncompressedTar};
use criterion::{criterion_group, criterion_main, BatchSize, BenchmarkId, Criterion, Throughput};
use flate2::write::GzEncoder;
use flate2::Compression as GzipCompression;
use tempfile::TempDir;
use xz2::write::XzEncoder;

#[derive(Clone)]
struct FileSpec {
    path: String,
    size: usize,
    seed: u8,
}

impl FileSpec {
    fn new(path: String, size: usize, seed: u8) -> Self {
        Self { path, size, seed }
    }

    fn payload(&self) -> Vec<u8> {
        let mut buf = vec![0u8; self.size];
        for (idx, byte) in buf.iter_mut().enumerate() {
            *byte = self.seed.wrapping_add((idx % 251) as u8);
        }
        buf
    }
}

struct TarScenario {
    name: &'static str,
    files: Vec<FileSpec>,
}

impl TarScenario {
    fn total_payload_bytes(&self) -> u64 {
        self.files.iter().map(|f| f.size as u64).sum()
    }

    fn write_tar_to(&self, path: &Path) -> std::io::Result<()> {
        let tar_bytes = self.build_tar_bytes();
        std::fs::write(path, tar_bytes)
    }

    fn build_tar_bytes(&self) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for spec in &self.files {
            let data = spec.payload();
            let mut header = tar::Header::new_gnu();
            header.set_path(&spec.path).expect("sets tar path");
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append(&header, data.as_slice())
                .expect("writes tar entry");
        }
        builder.into_inner().expect("finalizes tar")
    }

    fn uncompressed_fixture(&self) -> UncompressedFixture {
        let dir = TempDir::new().expect("creates temp dir");
        let tar_path = dir.path().join("fixture.tar");
        self.write_tar_to(&tar_path).expect("writes tar fixture");
        let archive_bytes = std::fs::metadata(&tar_path)
            .expect("stats tar fixture")
            .len();
        UncompressedFixture {
            _dir: dir,
            path: tar_path,
            archive_bytes,
            payload_bytes: self.total_payload_bytes(),
        }
    }

    fn streaming_fixture(&self) -> StreamingFixture {
        let tar_bytes = self.build_tar_bytes();
        let payload_bytes = self.total_payload_bytes();
        StreamingFixture::new(tar_bytes, payload_bytes)
    }
}

struct UncompressedFixture {
    _dir: TempDir,
    path: PathBuf,
    archive_bytes: u64,
    payload_bytes: u64,
}

impl UncompressedFixture {
    fn path(&self) -> &Path {
        &self.path
    }

    fn archive_bytes(&self) -> u64 {
        self.archive_bytes
    }

    fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }
}

struct StreamingFixture {
    payload_bytes: u64,
    gzip: Vec<u8>,
    xz: Vec<u8>,
    bzip2: Vec<u8>,
}

impl StreamingFixture {
    fn new(tar_bytes: Vec<u8>, payload_bytes: u64) -> Self {
        let gzip = compress_gzip(&tar_bytes);
        let xz = compress_xz(&tar_bytes);
        let bzip2 = compress_bzip2(&tar_bytes);
        Self {
            payload_bytes,
            gzip,
            xz,
            bzip2,
        }
    }

    fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }
}

fn compress_gzip(data: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), GzipCompression::fast());
    enc.write_all(data).expect("write gzip");
    enc.finish().expect("finish gzip")
}

fn compress_xz(data: &[u8]) -> Vec<u8> {
    let mut enc = XzEncoder::new(Vec::new(), 4);
    enc.write_all(data).expect("write xz");
    enc.finish().expect("finish xz")
}

fn compress_bzip2(data: &[u8]) -> Vec<u8> {
    let mut enc = BzEncoder::new(Vec::new(), BzipCompression::best());
    enc.write_all(data).expect("write bzip2");
    enc.finish().expect("finish bzip2")
}

fn baseline_config() -> EngineConfig {
    EngineConfig::builder()
        .threads(NonZeroUsize::new(4).unwrap())
        .chunk_bytes(NonZeroUsize::new(128 * 1024).unwrap())
        .queue_depth_multiplier(NonZeroUsize::new(8).unwrap())
        .queue_window_chunks(NonZeroUsize::new(16).unwrap())
        .small_file_threshold(128 * 1024)
        .build()
        .unwrap()
}

fn build_engine() -> Engine<NullProgress, FixedBudget> {
    let config = baseline_config();
    let budget = FixedBudget::new(512 * 1024 * 1024);
    Engine::new(config, NullProgress, budget)
}

fn uncompressed_scenarios() -> Vec<TarScenario> {
    vec![
        TarScenario {
            name: "small_files",
            files: prefixed_specs("small", 512, 4 * 1024, 11),
        },
        TarScenario {
            name: "medium_files",
            files: prefixed_specs("medium", 128, 128 * 1024, 23),
        },
        TarScenario {
            name: "single_large",
            files: vec![FileSpec::new(
                "large/file.bin".to_string(),
                16 * 1024 * 1024,
                37,
            )],
        },
    ]
}

fn streaming_scenarios() -> Vec<TarScenario> {
    vec![
        TarScenario {
            name: "many_small",
            files: prefixed_specs("stream/small", 512, 2 * 1024, 7),
        },
        TarScenario {
            name: "mixed",
            files: {
                let mut files = prefixed_specs("stream/mixed/small", 256, 4 * 1024, 17);
                files.extend(prefixed_specs("stream/mixed/large", 32, 256 * 1024, 91));
                files
            },
        },
    ]
}

fn prefixed_specs(prefix: &str, count: usize, size: usize, seed_start: u8) -> Vec<FileSpec> {
    (0..count)
        .map(|idx| {
            let path = format!("{prefix}/file_{idx:05}.bin");
            let seed = seed_start.wrapping_add((idx % 251) as u8);
            FileSpec::new(path, size, seed)
        })
        .collect()
}

fn bench_uncompressed_engine(c: &mut Criterion) {
    let engine = build_engine();
    let scenarios = uncompressed_scenarios();
    let fixtures: Vec<(String, UncompressedFixture)> = scenarios
        .into_iter()
        .map(|scenario| {
            let fixture = scenario.uncompressed_fixture();
            (scenario.name.to_string(), fixture)
        })
        .collect();

    let mut group = c.benchmark_group("engine_uncompressed");
    for (name, fixture) in &fixtures {
        group.throughput(Throughput::Bytes(fixture.payload_bytes()));
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.iter_batched(
                || File::open(fixture.path()).expect("open tar fixture"),
                |file| {
                    let reader = UncompressedTar::new(file, fixture.archive_bytes())
                        .expect("build uncompressed reader");
                    let recs = engine.run(reader).expect("hash uncompressed archive");
                    std::hint::black_box(recs);
                },
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

fn bench_streaming_engine(c: &mut Criterion) {
    let engine = build_engine();
    let threshold = engine.config().streaming().small_file_threshold;
    let scenarios = streaming_scenarios();
    let fixtures: Vec<(String, StreamingFixture)> = scenarios
        .into_iter()
        .map(|scenario| {
            let fixture = scenario.streaming_fixture();
            (scenario.name.to_string(), fixture)
        })
        .collect();

    let mut group = c.benchmark_group("engine_streaming");
    for (name, fixture) in &fixtures {
        group.throughput(Throughput::Bytes(fixture.payload_bytes()));

        group.bench_function(BenchmarkId::new(name, "gzip"), |b| {
            b.iter_batched(
                || Cursor::new(fixture.gzip.as_slice()),
                |cursor| {
                    let decoder = flate2::read::GzDecoder::new(cursor);
                    let reader = StreamingTar::new(decoder, threshold);
                    let recs = engine.run(reader).expect("hash gzip stream");
                    std::hint::black_box(recs);
                },
                BatchSize::SmallInput,
            );
        });

        group.bench_function(BenchmarkId::new(name, "xz"), |b| {
            b.iter_batched(
                || Cursor::new(fixture.xz.as_slice()),
                |cursor| {
                    let decoder = xz2::read::XzDecoder::new(cursor);
                    let reader = StreamingTar::new(decoder, threshold);
                    let recs = engine.run(reader).expect("hash xz stream");
                    std::hint::black_box(recs);
                },
                BatchSize::SmallInput,
            );
        });

        group.bench_function(BenchmarkId::new(name, "bzip2"), |b| {
            b.iter_batched(
                || Cursor::new(fixture.bzip2.as_slice()),
                |cursor| {
                    let decoder = bzip2::read::BzDecoder::new(cursor);
                    let reader = StreamingTar::new(decoder, threshold);
                    let recs = engine.run(reader).expect("hash bzip2 stream");
                    std::hint::black_box(recs);
                },
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_uncompressed_engine, bench_streaming_engine);
criterion_main!(benches);
