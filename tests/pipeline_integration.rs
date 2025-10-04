use archive_contents_hasher as ach;
use ach::args::Args;
use ach::pipeline::{
    index_tar_entries, init_queue_cap, open_input_file, spawn_result_collector, spawn_worker_pool,
    write_results_csv, QueueBytesPolicy,
};
use ach::progress::setup_progress;
use ach::types::{Job, Rec};
use clap::Parser;
use crossbeam_channel as chan;
use indicatif::ProgressBar;
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::io::Write;
use std::sync::{atomic::{AtomicU64, Ordering}, Arc, Mutex};
use std::time::Duration;
use tempfile::NamedTempFile;

#[test]
fn open_input_ok() {
    let mut tf = NamedTempFile::new().unwrap();
    writeln!(tf, "hello").unwrap();
    let f = open_input_file(tf.path()).expect("open");
    let md = f.metadata().unwrap();
    assert!(md.len() >= 5);
}

fn sample_args_fixed_cap() -> Args {
    Args::try_parse_from([
        "prog","in","out","--queue-mem-mb","128","--threads","2","--chunk-bytes","1048576"
    ]).unwrap()
}

#[test]
fn init_queue_cap_sets_length_and_value() {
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

    let _workers = spawn_worker_pool(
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
    tx.send(Job { path: "file".into(), off: 0, size: data.len() as u64 }).unwrap();
    drop(res_tx);

    let rec = res_rx.recv_timeout(Duration::from_secs(2)).expect("result");
    assert_eq!(rec.size, data.len() as u64);

    let mut ctx = ShaCtx::new(&SHA256);
    ctx.update(data);
    let expected = hex::encode(ctx.finish().as_ref());
    assert_eq!(rec.hash_hex, expected);
}

#[test]
fn spawn_result_collector_collects() {
    let (tx, rx) = chan::unbounded::<Rec>();
    let pb = ProgressBar::new(0);
    let recs = Arc::new(Mutex::new(Vec::new()));
    let h = spawn_result_collector(rx, pb.clone(), Arc::clone(&recs));
    tx.send(Rec { path: "a".into(), size: 1, hash_hex: "x".into() }).unwrap();
    tx.send(Rec { path: "b".into(), size: 2, hash_hex: "y".into() }).unwrap();
    drop(tx);
    let _ = h.join();
    let v = recs.lock().unwrap();
    assert_eq!(v.len(), 2);
    assert_eq!(pb.position(), 2);
}

#[test]
fn index_tar_entries_and_write_results_csv() {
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

    let policy = QueueBytesPolicy::new(prog.pb_qbytes.clone(), q_bytes.clone(), q_cap_bytes.clone());
    index_tar_entries(
        &file,
        tar_bytes,
        &args,
        &tx,
        &prog,
        &file_bytes_total,
        &policy,
    ).expect("index");

    // Drain jobs
    let mut jobs = Vec::new();
    while let Ok(j) = rx.try_recv() { jobs.push(j); }
    assert_eq!(jobs.len(), 2);

    let total_sizes: u64 = jobs.iter().map(|j| j.size).sum();
    assert_eq!(prog.pb_total.length().unwrap_or(0), total_sizes);
    assert_eq!(prog.pb_files.length().unwrap_or(0), 2);

    // CSV writing order is path-sorted
    let tmp_out = NamedTempFile::new().unwrap();
    let out_path = tmp_out.path().to_path_buf();
    let recs = vec![
        Rec { path: "z.txt".into(), size: 1, hash_hex: "h1".into() },
        Rec { path: "a.txt".into(), size: 2, hash_hex: "h2".into() },
    ];
    write_results_csv(&out_path, recs).unwrap();
    let s = std::fs::read_to_string(&out_path).unwrap();
    let lines: Vec<&str> = s.trim().split('\n').collect();
    assert_eq!(lines[0], "a.txt,2,h2");
    assert_eq!(lines[1], "z.txt,1,h1");
}

