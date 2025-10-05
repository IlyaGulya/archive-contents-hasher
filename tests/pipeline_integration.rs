use ach::args::Args;
use ach::logging::set_debug;
use ach::pipeline::{
    CountingReader, QueueBytesPolicy, index_tar_entries, init_queue_cap, open_input_file,
    process_streaming_archive, spawn_mem_worker_pool, spawn_result_collector, spawn_worker_pool,
    write_results_csv,
};
use ach::progress::{set_ticks_enabled, setup_progress};
use ach::types::{Job, MemJob, Rec};
use archive_contents_hasher as ach;
use clap::Parser;
use crossbeam_channel as chan;
use indicatif::ProgressBar;
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::io::{Cursor, Write};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tempfile::NamedTempFile;

fn disable_ticks() {
    set_ticks_enabled(false);
}

#[test]
fn open_input_ok() {
    disable_ticks();
    set_debug(true);
    let mut tf = NamedTempFile::new().unwrap();
    writeln!(tf, "hello").unwrap();
    let f = open_input_file(tf.path()).expect("open");
    let md = f.metadata().unwrap();
    assert!(md.len() >= 5);
}

fn sample_args_fixed_cap() -> Args {
    Args::try_parse_from([
        "prog",
        "in",
        "out",
        "--queue-mem-mb",
        "128",
        "--threads",
        "2",
        "--chunk-bytes",
        "1048576",
    ])
    .unwrap()
}

#[test]
fn init_queue_cap_sets_length_and_value() {
    disable_ticks();
    set_debug(true);
    let args = sample_args_fixed_cap();
    let pb = ProgressBar::new(0);
    let (cap, t) = init_queue_cap(&args, &pb);
    let _ = t.join();
    let v = cap.load(Ordering::Relaxed);
    assert!(v >= 64 * 1024 * 1024);
    assert_eq!(pb.length().unwrap_or(0), v);
}

#[test]
fn spawn_workers_hashes_file() {
    disable_ticks();
    set_debug(true);
    let mut tf = NamedTempFile::new().unwrap();
    let data = b"hello workers";
    tf.write_all(data).unwrap();
    let f = File::open(tf.path()).unwrap();
    let f = Arc::new(f);

    let (tx, rx) = chan::bounded::<Job>(1);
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

    let job_cost = std::cmp::min(data.len() as u64, 2 * 4);
    q_bytes.store(job_cost, Ordering::Relaxed);
    pb_qbytes.set_length(job_cost);
    pb_qbytes.set_position(job_cost);
    tx.send(Job {
        path: "file".into(),
        off: 0,
        size: data.len() as u64,
    })
    .unwrap();
    drop(res_tx);

    let rec = res_rx.recv_timeout(Duration::from_secs(2)).expect("result");
    assert_eq!(rec.size, data.len() as u64);

    let mut ctx = ShaCtx::new(&SHA256);
    ctx.update(data);
    let expected = hex::encode(ctx.finish().as_ref());
    assert_eq!(rec.hash_hex, expected);
    // Close tx to stop workers and join
    drop(tx);
    for h in workers {
        let _ = h.join();
    }
}

#[test]
fn spawn_result_collector_collects() {
    disable_ticks();
    set_debug(true);
    let (tx, rx) = chan::unbounded::<Rec>();
    let pb = ProgressBar::new(0);
    let recs = Arc::new(Mutex::new(Vec::new()));
    let h = spawn_result_collector(rx, pb.clone(), Arc::clone(&recs));
    tx.send(Rec {
        path: "a".into(),
        size: 1,
        hash_hex: "x".into(),
    })
    .unwrap();
    tx.send(Rec {
        path: "b".into(),
        size: 2,
        hash_hex: "y".into(),
    })
    .unwrap();
    drop(tx);
    let _ = h.join();
    let v = recs.lock().unwrap();
    assert_eq!(v.len(), 2);
    assert_eq!(pb.position(), 2);
}

#[test]
fn index_tar_entries_and_write_results_csv() {
    disable_ticks();
    set_debug(true);
    // Build a small tar with two files
    let tf = NamedTempFile::new().unwrap();
    {
        let file = File::create(tf.path()).unwrap();
        let mut builder = tar::Builder::new(file);

        let mut header = tar::Header::new_gnu();
        header.set_path("dir/").unwrap();
        header.set_entry_type(tar::EntryType::Directory);
        header.set_size(0);
        header.set_mode(0o755);
        header.set_cksum();
        builder.append(&header, &[][..]).unwrap();

        let data1 = b"one";
        let mut h1 = tar::Header::new_gnu();
        h1.set_path("a.txt").unwrap();
        h1.set_size(data1.len() as u64);
        h1.set_mode(0o644);
        h1.set_cksum();
        builder.append(&h1, &data1[..]).unwrap();

        let data2 = b"two-two";
        let mut h2 = tar::Header::new_gnu();
        h2.set_path("b/b.txt").unwrap();
        h2.set_size(data2.len() as u64);
        h2.set_mode(0o644);
        h2.set_cksum();
        builder.append(&h2, &data2[..]).unwrap();

        builder.finish().unwrap();
    }

    let tar_md = std::fs::metadata(tf.path()).unwrap();
    let tar_bytes = tar_md.len();

    let args = Args::try_parse_from(["prog", "in", "out"]).unwrap();
    let prog = setup_progress(tar_bytes);

    let (tx, rx) = chan::bounded::<Job>(10);

    let file = File::open(tf.path()).unwrap();
    let file_bytes_total = Arc::new(AtomicU64::new(0));
    let q_bytes = Arc::new(AtomicU64::new(0));
    let q_cap_bytes = Arc::new(AtomicU64::new(1 << 30)); // big cap

    let policy =
        QueueBytesPolicy::new(prog.pb_qbytes.clone(), q_bytes.clone(), q_cap_bytes.clone());
    index_tar_entries(
        &file,
        tar_bytes,
        &args,
        &tx,
        &prog,
        &file_bytes_total,
        &policy,
    )
    .expect("index");

    // Drain jobs
    let mut jobs = Vec::new();
    while let Ok(j) = rx.try_recv() {
        jobs.push(j);
    }
    assert_eq!(jobs.len(), 2);

    let total_sizes: u64 = jobs.iter().map(|j| j.size).sum();
    assert_eq!(prog.pb_total.length().unwrap_or(0), total_sizes);
    assert_eq!(prog.pb_files.length().unwrap_or(0), 2);

    // CSV writing order is path-sorted
    let tmp_out = NamedTempFile::new().unwrap();
    let out_path = tmp_out.path().to_path_buf();
    let recs = vec![
        Rec {
            path: "z.txt".into(),
            size: 1,
            hash_hex: "h1".into(),
        },
        Rec {
            path: "a.txt".into(),
            size: 2,
            hash_hex: "h2".into(),
        },
    ];
    write_results_csv(&out_path, recs).unwrap();
    let s = std::fs::read_to_string(&out_path).unwrap();
    let lines: Vec<&str> = s.trim().split('\n').collect();
    assert_eq!(lines[0], "a.txt,2,h2");
    assert_eq!(lines[1], "z.txt,1,h1");
}

#[test]
fn e2e_hash_tar_and_verify_csv() {
    disable_ticks();
    set_debug(true);

    // Build a set of files and their expected hashes
    let files: Vec<(&str, &[u8])> = vec![
        ("a.txt", b"alpha"),
        ("dir/b.txt", b"bravo"),
        ("dir/c.txt", b"charlie"),
    ];

    // Compute expected hashes
    let mut expected: Vec<(String, u64, String)> = Vec::new();
    for (p, data) in &files {
        let mut ctx = ShaCtx::new(&SHA256);
        ctx.update(data);
        let hex = hex::encode(ctx.finish().as_ref());
        expected.push((p.to_string(), data.len() as u64, hex));
    }
    expected.sort_by(|a, b| a.0.cmp(&b.0));

    // Build a tar archive containing those files
    let tar_file = NamedTempFile::new().unwrap();
    {
        let file = File::create(tar_file.path()).unwrap();
        let mut builder = tar::Builder::new(file);
        // include a dir entry explicitly
        let mut dir_header = tar::Header::new_gnu();
        dir_header.set_path("dir/").unwrap();
        dir_header.set_entry_type(tar::EntryType::Directory);
        dir_header.set_size(0);
        dir_header.set_mode(0o755);
        dir_header.set_cksum();
        builder.append(&dir_header, &[][..]).unwrap();
        for (p, data) in &files {
            let mut h = tar::Header::new_gnu();
            h.set_path(p).unwrap();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            builder.append(&h, &data[..]).unwrap();
        }
        builder.finish().unwrap();
    }

    // Prepare pipeline pieces
    let tar_md = std::fs::metadata(tar_file.path()).unwrap();
    let tar_bytes = tar_md.len();
    let args = Args::try_parse_from(["prog", "in", "out"]).unwrap();
    let p = setup_progress(tar_bytes);

    // Channels
    let (tx, rx) = chan::bounded::<Job>(16);
    let (res_tx, res_rx) = chan::unbounded::<Rec>();

    // IO and workers
    let f = File::open(tar_file.path()).unwrap();
    let f_arc = Arc::new(f);
    let io_bytes = Arc::new(AtomicU64::new(0));
    let q_bytes = Arc::new(AtomicU64::new(0));
    let workers = spawn_worker_pool(
        2,
        1024,
        2,
        rx,
        res_tx.clone(),
        f_arc.clone(),
        p.pb_total.clone(),
        p.pb_qbytes.clone(),
        io_bytes.clone(),
        q_bytes.clone(),
    );
    drop(res_tx);

    // Collector
    let recs_shared = Arc::new(Mutex::new(Vec::<Rec>::new()));
    let collector = spawn_result_collector(res_rx, p.pb_files.clone(), Arc::clone(&recs_shared));

    // Enqueue via indexer
    let q_cap_bytes = Arc::new(AtomicU64::new(1 << 30));
    let policy = QueueBytesPolicy::new(p.pb_qbytes.clone(), q_bytes.clone(), q_cap_bytes.clone());
    index_tar_entries(
        &f_arc,
        tar_bytes,
        &args,
        &tx,
        &p,
        &Arc::new(AtomicU64::new(0)),
        &policy,
    )
    .unwrap();
    drop(tx);

    // Join threads
    for h in workers {
        let _ = h.join();
    }
    let _ = collector.join();

    // Write CSV and verify
    let recs = Arc::try_unwrap(recs_shared).unwrap().into_inner().unwrap();
    let out = NamedTempFile::new().unwrap();
    write_results_csv(out.path(), recs).unwrap();
    let s = std::fs::read_to_string(out.path()).unwrap();
    let mut got: Vec<(String, u64, String)> = s
        .lines()
        .map(|line| {
            let parts: Vec<&str> = line.split(',').collect();
            (
                parts[0].to_string(),
                parts[1].parse::<u64>().unwrap(),
                parts[2].to_string(),
            )
        })
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));

    assert_eq!(got, expected);
}

#[derive(Clone, Copy)]
enum CompressionKind {
    Gzip,
    Xz,
    Bzip2,
}

impl CompressionKind {
    fn input_name(self) -> &'static str {
        match self {
            CompressionKind::Gzip => "input.tar.gz",
            CompressionKind::Xz => "input.tar.xz",
            CompressionKind::Bzip2 => "input.tar.bz2",
        }
    }

    fn encode(self, data: &[u8]) -> Vec<u8> {
        match self {
            CompressionKind::Gzip => {
                let mut enc =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                enc.write_all(data).unwrap();
                enc.finish().unwrap()
            }
            CompressionKind::Xz => {
                let mut enc = xz2::write::XzEncoder::new(Vec::new(), 6);
                enc.write_all(data).unwrap();
                enc.finish().unwrap()
            }
            CompressionKind::Bzip2 => {
                let mut enc = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::best());
                enc.write_all(data).unwrap();
                enc.finish().unwrap()
            }
        }
    }

    fn decoder(self, reader: CountingReader<std::fs::File>) -> Box<dyn std::io::Read> {
        match self {
            CompressionKind::Gzip => Box::new(flate2::read::GzDecoder::new(reader)),
            CompressionKind::Xz => Box::new(xz2::read::XzDecoder::new(reader)),
            CompressionKind::Bzip2 => Box::new(bzip2::read::BzDecoder::new(reader)),
        }
    }
}

#[test]
fn streaming_compressed_archives_hash_small_and_large_files() {
    disable_ticks();
    set_debug(true);

    struct FileCase {
        path: &'static str,
        data: Vec<u8>,
    }

    let files = vec![
        FileCase {
            path: "small.txt",
            data: b"hello".to_vec(),
        },
        FileCase {
            path: "dir/large.bin",
            data: vec![0xA5; 4096],
        },
    ];

    let mut expected: Vec<(String, u64, String)> = files
        .iter()
        .map(|f| {
            let mut ctx = ShaCtx::new(&SHA256);
            ctx.update(&f.data);
            (
                f.path.to_string(),
                f.data.len() as u64,
                hex::encode(ctx.finish().as_ref()),
            )
        })
        .collect();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    let total_size: u64 = expected.iter().map(|(_, sz, _)| *sz).sum();

    let mut tar_buf = Vec::new();
    {
        let mut builder = tar::Builder::new(&mut tar_buf);
        let mut dir_header = tar::Header::new_gnu();
        dir_header.set_path("dir/").unwrap();
        dir_header.set_entry_type(tar::EntryType::Directory);
        dir_header.set_size(0);
        dir_header.set_mode(0o755);
        dir_header.set_cksum();
        builder.append(&dir_header, &[][..]).unwrap();
        for file in &files {
            let mut header = tar::Header::new_gnu();
            header.set_path(file.path).unwrap();
            header.set_size(file.data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            let mut cursor = Cursor::new(&file.data[..]);
            builder.append(&header, &mut cursor).unwrap();
        }
        builder.finish().unwrap();
    }

    for kind in [
        CompressionKind::Gzip,
        CompressionKind::Xz,
        CompressionKind::Bzip2,
    ] {
        let compressed = kind.encode(&tar_buf);
        let tempdir = tempfile::tempdir().unwrap();
        let input_path = tempdir.path().join(kind.input_name());
        std::fs::write(&input_path, &compressed).unwrap();

        let args = Args::try_parse_from([
            "prog".into(),
            input_path.to_string_lossy().into_owned(),
            "-".into(),
            "--threads".into(),
            "2".into(),
            "--chunk-bytes".into(),
            "256".into(),
            "--queue-mem-mb".into(),
            "64".into(),
            "--small-file-threshold".into(),
            "256".into(),
        ])
        .unwrap();

        let compressed_bytes = std::fs::metadata(&input_path).unwrap().len();
        let p = setup_progress(compressed_bytes);

        let (res_tx, res_rx) = chan::unbounded::<Rec>();
        let io_bytes = Arc::new(AtomicU64::new(0));
        let q_bytes = Arc::new(AtomicU64::new(0));
        let file_bytes_total = Arc::new(AtomicU64::new(0));
        let (q_cap_bytes, cap_thread) = init_queue_cap(&args, &p.pb_qbytes);
        cap_thread.join().unwrap();
        let enqueue =
            QueueBytesPolicy::new(p.pb_qbytes.clone(), q_bytes.clone(), q_cap_bytes.clone());

        let capacity_items = args.threads * args.queue_mul;
        let (txm, rxm) = chan::bounded::<MemJob>(capacity_items);
        let mem_workers = spawn_mem_worker_pool(
            args.threads,
            args.chunk_bytes,
            rxm,
            res_tx.clone(),
            p.pb_total.clone(),
            p.pb_qbytes.clone(),
            io_bytes.clone(),
            q_bytes.clone(),
        );

        let recs_shared = Arc::new(Mutex::new(Vec::<Rec>::new()));
        let collector =
            spawn_result_collector(res_rx, p.pb_files.clone(), Arc::clone(&recs_shared));

        let f = open_input_file(&input_path).unwrap();
        let on_read = {
            let pb = p.pb_archive.clone();
            move |n: u64| {
                let cur = pb.position();
                let newp = cur.saturating_add(n);
                if newp <= pb.length().unwrap_or(u64::MAX) {
                    pb.set_position(newp);
                }
            }
        };
        let counting = CountingReader::new(f, Box::new(on_read));
        let decoder = kind.decoder(counting);
        let ar = tar::Archive::new(decoder);

        process_streaming_archive(
            ar,
            &args,
            &txm,
            &res_tx,
            &p,
            &file_bytes_total,
            &enqueue,
            &io_bytes,
        )
        .unwrap();

        drop(txm);
        for w in mem_workers {
            w.join().unwrap();
        }
        drop(res_tx);
        collector.join().unwrap();

        let mut recs = Arc::try_unwrap(recs_shared).unwrap().into_inner().unwrap();
        recs.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(
            recs.len(),
            expected.len(),
            "{} stream produced unexpected file count",
            kind.input_name()
        );
        for (rec, exp) in recs.iter().zip(expected.iter()) {
            assert_eq!(rec.path, exp.0);
            assert_eq!(rec.size, exp.1);
            assert_eq!(rec.hash_hex, exp.2);
        }

        assert_eq!(file_bytes_total.load(Ordering::Relaxed), total_size);
        assert_eq!(io_bytes.load(Ordering::Relaxed), total_size);
        assert_eq!(p.pb_index.position(), expected.len() as u64);
        assert_eq!(p.pb_total.length().unwrap_or(0), total_size);
        assert_eq!(p.pb_archive.position(), compressed_bytes);
    }
}
