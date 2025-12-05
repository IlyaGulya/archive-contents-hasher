use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use assert_cmd::Command;
use bzip2::Compression as BzipCompression;
use bzip2::write::BzEncoder;
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use flate2::Compression as GzipCompression;
use flate2::write::GzEncoder;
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

#[derive(Clone)]
struct TarScenario {
    name: &'static str,
    files: Vec<FileSpec>,
}

impl TarScenario {
    fn total_payload_bytes(&self) -> u64 {
        self.files.iter().map(|f| f.size as u64).sum()
    }

    fn tar_bytes(&self) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for spec in &self.files {
            let data = spec.payload();
            let mut header = tar::Header::new_gnu();
            header.set_path(&spec.path).expect("sets path");
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append(&header, data.as_slice())
                .expect("writes entry");
        }
        builder.into_inner().expect("finalizes tar")
    }
}

#[derive(Clone, Copy)]
enum ArchiveKind {
    Tar,
    TarGz,
    TarXz,
    TarBz2,
}

impl ArchiveKind {
    fn suffix(&self) -> &'static str {
        match self {
            ArchiveKind::Tar => "tar",
            ArchiveKind::TarGz => "tar.gz",
            ArchiveKind::TarXz => "tar.xz",
            ArchiveKind::TarBz2 => "tar.bz2",
        }
    }
}

struct CliFixture {
    name: String,
    input_path: PathBuf,
    payload_bytes: u64,
    _dir: TempDir,
}

impl CliFixture {
    fn new(scenario: TarScenario, kind: ArchiveKind) -> Self {
        let payload_bytes = scenario.total_payload_bytes();
        let tar_bytes = scenario.tar_bytes();
        let dir = TempDir::new().expect("creates cli fixture dir");
        let suffix = kind.suffix();
        let file_name = format!("fixture.{suffix}");
        let input_path = dir.path().join(file_name);
        match kind {
            ArchiveKind::Tar => std::fs::write(&input_path, tar_bytes).expect("write tar"),
            ArchiveKind::TarGz => {
                let gz = compress_gzip(&tar_bytes);
                std::fs::write(&input_path, gz).expect("write gzip");
            }
            ArchiveKind::TarXz => {
                let xz = compress_xz(&tar_bytes);
                std::fs::write(&input_path, xz).expect("write xz");
            }
            ArchiveKind::TarBz2 => {
                let bz = compress_bzip2(&tar_bytes);
                std::fs::write(&input_path, bz).expect("write bzip2");
            }
        }
        let name = format!("{}_{}", scenario.name, suffix);
        Self {
            name,
            input_path,
            payload_bytes,
            _dir: dir,
        }
    }

    fn payload_bytes(&self) -> u64 {
        self.payload_bytes
    }

    fn input_path(&self) -> &Path {
        &self.input_path
    }

    fn scratch(&self) -> &Path {
        self._dir.path()
    }
}

static OUTPUT_COUNTER: AtomicUsize = AtomicUsize::new(0);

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

fn prefixed_specs(prefix: &str, count: usize, size: usize, seed_start: u8) -> Vec<FileSpec> {
    (0..count)
        .map(|idx| {
            let path = format!("{prefix}/file_{idx:05}.bin");
            let seed = seed_start.wrapping_add((idx % 251) as u8);
            FileSpec::new(path, size, seed)
        })
        .collect()
}

fn cli_scenarios() -> Vec<TarScenario> {
    vec![
        TarScenario {
            name: "small",
            files: prefixed_specs("small", 512, 2 * 1024, 5),
        },
        TarScenario {
            name: "medium",
            files: {
                let mut files = prefixed_specs("medium/small", 256, 4 * 1024, 29);
                files.extend(prefixed_specs("medium/large", 32, 64 * 1024, 101));
                files
            },
        },
    ]
}

fn run_cli(input: &Path, output: &Path) {
    if output.exists() {
        std::fs::remove_file(output).expect("remove stale output");
    }
    let mut cmd = Command::cargo_bin("cli").expect("cli binary is built");
    cmd.env("ACH_PLAIN", "1");
    cmd.arg(input);
    cmd.arg(output);
    cmd.assert().success();
}

fn bench_cli_throughput(c: &mut Criterion) {
    let scenarios = cli_scenarios();
    let fixtures: Vec<CliFixture> = scenarios
        .into_iter()
        .flat_map(|scenario| {
            [
                ArchiveKind::Tar,
                ArchiveKind::TarGz,
                ArchiveKind::TarXz,
                ArchiveKind::TarBz2,
            ]
            .into_iter()
            .map(move |kind| CliFixture::new(scenario.clone(), kind))
        })
        .collect();

    let mut group = c.benchmark_group("cli_throughput");
    group.sample_size(20);
    group.measurement_time(Duration::from_secs(15));

    for fixture in &fixtures {
        group.throughput(Throughput::Bytes(fixture.payload_bytes()));
        group.bench_function(BenchmarkId::from_parameter(&fixture.name), |b| {
            b.iter_batched(
                || {
                    let id = OUTPUT_COUNTER.fetch_add(1, Ordering::Relaxed);
                    fixture.scratch().join(format!("bench-output-{id}.csv"))
                },
                |output_path| {
                    run_cli(fixture.input_path(), &output_path);
                    let _ = std::fs::remove_file(&output_path);
                },
                BatchSize::SmallInput,
            );
        });
    }
    group.finish();
}

criterion_group!(benches, bench_cli_throughput);
criterion_main!(benches);
