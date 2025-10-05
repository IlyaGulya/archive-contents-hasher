# archive-contents-hasher

Parallel SHA-256 hasher for the contents of an uncompressed `.tar` archive using random-access reads (pread/seek_read). Produces a compact CSV with one row per regular file: `path,size,sha256_hex`.

## Features
- Parallel hashing over a single `.tar` file using a worker pool.
- Random-access reads avoid linear re-scan; great for large tars on fast storage.
- Progress bars for data, files, index scan, queued bytes, and archive scan.
- Adaptive in-memory queue sized from available RAM (or set a fixed budget).
- CSV output sorted by path; write to a file or stdout.

## Install
- Prerequisite: Rust toolchain with Cargo installed.
- Build the release binary:

  ```bash
  cargo build --release
  # binary at: target/release/archive-contents-hasher
  ```

## Usage
```bash
archive-contents-hasher <INPUT.tar> <OUTPUT.csv>
# or write CSV to stdout
archive-contents-hasher <INPUT.tar> -
```

Options (defaults in parentheses):
- `--threads <N>`: number of worker threads (`num_cpus`).
- `--chunk-bytes <BYTES>`: per-worker read chunk size (4 MiB).
- `--queue-mul <N>`: channel capacity multiplier; items = `threads * queue_mul` (2).
- `--queue-window-chunks <N>`: per-job reserved chunks within the queue budget (8).
- `--reserve-free-mb <MiB>`: keep at least this much RAM free when auto-sizing (1024).
- `--queue-mem-mb <MiB>`: fixed queue byte budget; disables adaptive sizing.
- `--mem-refresh-ms <ms>`: refresh interval for adaptive sizing (1000).
- `--debug`: verbose debug logs to stderr. You can also set `ACH_DEBUG=1`.

Examples:
- Write CSV to a file: `archive-contents-hasher images.tar images.csv`
- Stream CSV to stdout: `archive-contents-hasher data.tar - | head`
- Cap in-flight memory to ~256 MiB: `archive-contents-hasher data.tar out.csv --queue-mem-mb 256`

## Output format (CSV)
- Columns: `path,size,sha256_hex`
- No header row.
- Rows are sorted by `path` before writing.
- `path` is normalized to drop a leading `./` if present.

## Progress bars
The tool displays multiple progress bars on stderr via `indicatif`:
- Data hashed (bytes, of discovered)
- Files hashed (done / found)
- Files found (during scan)
- Staged in pipeline (bytes) with an adaptive/fixed cap summary
- Scanning .tar (bytes through file) with speed and ETA

## How it works
- The indexer scans the `.tar` once using `tar::Archive::entries_with_seek`, enqueuing one job per regular file.
- Workers compute SHA-256 by reading file data directly from the tar using random-access (`pread` on Unix, `seek_read` on Windows).
- An adaptive queue bytes cap keeps total in-flight data under control; you can fix the cap via `--queue-mem-mb`.
- Results are collected and written as a path-sorted CSV.

## Performance tips
- Storage matters: Random I/O benefits from SSD/NVMe far more than HDD.
- Tune `--threads` for your CPU and I/O; more isn’t always faster.
- Increase `--chunk-bytes` for high-throughput storage; reduce for constrained memory.
- If the adaptive cap is too conservative, use `--queue-mem-mb` to set a fixed budget.

## Limitations
- Input must be an uncompressed `.tar` that supports seeking. Compressed tars (`.tar.gz`, `.tar.xz`, `.tar.bz2`) are not supported.
- Only regular files are hashed; directories and symlinks are skipped.
- Paths that are not valid UTF-8 are emitted as `<invalid-utf8>`.

## Testing
Run the test suite:
```bash
cargo test
```

## Exit status and logging
- Returns a non-zero exit code on errors (e.g., invalid args, I/O failures).
- Progress bars and debug logs are written to stderr; CSV goes to the specified file or stdout.

