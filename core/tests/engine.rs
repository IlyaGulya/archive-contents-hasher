use corelib::{EngineConfig, Rec};
use ring::digest::{Context as ShaCtx, SHA256};
use std::fs::File;
use std::num::NonZeroUsize;
use tempfile::NamedTempFile;

fn build_config() -> EngineConfig {
    EngineConfig::builder()
        .threads(NonZeroUsize::new(2).unwrap())
        .chunk_bytes(NonZeroUsize::new(1024).unwrap())
        .queue_depth_multiplier(NonZeroUsize::new(2).unwrap())
        .queue_window_chunks(NonZeroUsize::new(2).unwrap())
        .small_file_threshold(2048)
        .build()
        .unwrap()
}

fn build_tar(files: &[(&str, &[u8])]) -> NamedTempFile {
    let tf = NamedTempFile::new().unwrap();
    {
        let file = File::create(tf.path()).unwrap();
        let mut builder = tar::Builder::new(file);
        for (path, data) in files {
            let mut header = tar::Header::new_gnu();
            header.set_path(path).unwrap();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append(&header, *data).unwrap();
        }
        builder.finish().unwrap();
    }
    tf
}

fn expected_recs(files: &[(&str, &[u8])]) -> Vec<Rec> {
    let mut recs = Vec::new();
    for (path, data) in files {
        let mut ctx = ShaCtx::new(&SHA256);
        ctx.update(data);
        recs.push(Rec {
            path: path.to_string(),
            size: data.len() as u64,
            hash_hex: hex::encode(ctx.finish().as_ref()),
        });
    }
    recs.sort_by(|a, b| a.path.cmp(&b.path));
    recs
}

mod test {
    use crate::{build_config, build_tar, expected_recs};
    use corelib::{Engine, FixedBudget, NullProgress, StreamingTar, UncompressedTar};
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::fs::File;
    use std::io::{Cursor, Write};
    use tempfile::NamedTempFile;

    #[test]
    fn engine_hashes_uncompressed_tar() {
        let files = vec![("a.txt", b"alpha".as_slice()), ("b/b.txt", b"bravo")];
        let tar_file = build_tar(&files);
        let metadata = std::fs::metadata(tar_file.path()).unwrap();
        let config = build_config();
        let engine = Engine::new(config, NullProgress, FixedBudget::new(8 * 1024 * 1024));
        let reader =
            UncompressedTar::new(File::open(tar_file.path()).unwrap(), metadata.len()).unwrap();
        let mut recs = engine.run(reader).unwrap();
        recs.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(recs, expected_recs(&files));
    }

    #[test]
    fn engine_hashes_streaming_gzip_tar() {
        let files = vec![
            ("small.txt", b"hello".as_slice()),
            ("dir/large.bin", &[0xA5; 4096][..]),
        ];
        let mut tar_buf = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_buf);
            for (path, data) in &files {
                let mut header = tar::Header::new_gnu();
                header.set_path(path).unwrap();
                header.set_size(data.len() as u64);
                header.set_mode(0o644);
                header.set_cksum();
                builder.append(&header, &mut Cursor::new(*data)).unwrap();
            }
            builder.finish().unwrap();
        }

        let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&tar_buf).unwrap();
        let compressed = encoder.finish().unwrap();
        let tf = NamedTempFile::new().unwrap();
        std::fs::write(tf.path(), &compressed).unwrap();

        let config = build_config();
        let engine = Engine::new(config, NullProgress, FixedBudget::new(8 * 1024 * 1024));
        let decoder = flate2::read::GzDecoder::new(File::open(tf.path()).unwrap());
        let reader = StreamingTar::new(decoder, 1024);
        let mut recs = engine.run(reader).unwrap();
        recs.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(recs, expected_recs(&files));
    }
}
