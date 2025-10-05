use assert_cmd::Command;
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::io::Write;
use tempfile::tempdir;

fn build_tar(path: &std::path::Path, files: &[(&str, &[u8])]) {
    let file = File::create(path).unwrap();
    let mut builder = tar::Builder::new(file);
    for (name, data) in files {
        let mut header = tar::Header::new_gnu();
        header.set_path(name).unwrap();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, *data).unwrap();
    }
    builder.finish().unwrap();
}

fn expected_csv(files: &[(&str, &[u8])]) -> Vec<(String, u64, String)> {
    let mut recs = Vec::new();
    for (path, data) in files {
        let mut ctx = ShaCtx::new(&SHA256);
        ctx.update(data);
        recs.push((
            path.to_string(),
            data.len() as u64,
            hex::encode(ctx.finish().as_ref()),
        ));
    }
    recs.sort_by(|a, b| a.0.cmp(&b.0));
    recs
}

#[test]
fn cli_hashes_uncompressed_tar() {
    let files = vec![
        ("a.txt", b"alpha".as_slice()),
        ("dir/b.txt", b"bravo".as_slice()),
    ];
    let tmp = tempdir().unwrap();
    let tar_path = tmp.path().join("input.tar");
    build_tar(&tar_path, &files);
    let out_path = tmp.path().join("out.csv");

    Command::cargo_bin("cli")
        .unwrap()
        .env("ACH_PLAIN", "1")
        .arg(tar_path.as_os_str())
        .arg(out_path.as_os_str())
        .assert()
        .success();

    let content = std::fs::read_to_string(&out_path).unwrap();
    let mut rows: Vec<(String, u64, String)> = content
        .lines()
        .map(|line| {
            let parts: Vec<&str> = line.split(',').collect();
            (
                parts[0].to_string(),
                parts[1].parse().unwrap(),
                parts[2].to_string(),
            )
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(rows, expected_csv(&files));
}

#[test]
fn cli_hashes_gzip_tar() {
    let files = vec![
        ("small.txt", b"hello".as_slice()),
        ("dir/large.bin", &[0x55; 2048][..]),
    ];
    let tmp = tempdir().unwrap();
    let tar_buf_path = tmp.path().join("input.tar");
    build_tar(&tar_buf_path, &files);
    let compressed_path = tmp.path().join("input.tar.gz");
    {
        let tar_data = std::fs::read(&tar_buf_path).unwrap();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&tar_data).unwrap();
        let compressed = encoder.finish().unwrap();
        std::fs::write(&compressed_path, compressed).unwrap();
    }
    let out_path = tmp.path().join("out.csv");

    Command::cargo_bin("cli")
        .unwrap()
        .env("ACH_PLAIN", "1")
        .arg(compressed_path.as_os_str())
        .arg(out_path.as_os_str())
        .assert()
        .success();

    let content = std::fs::read_to_string(&out_path).unwrap();
    let mut rows: Vec<(String, u64, String)> = content
        .lines()
        .map(|line| {
            let parts: Vec<&str> = line.split(',').collect();
            (
                parts[0].to_string(),
                parts[1].parse().unwrap(),
                parts[2].to_string(),
            )
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(rows, expected_csv(&files));
}
