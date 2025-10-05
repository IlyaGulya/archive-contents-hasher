use anyhow::{Context, Result};
use std::fs::File;
use std::io;

use crate::types::Rec;

pub fn open_input_file(path: &std::path::Path) -> Result<File> {
    Ok(File::open(path).with_context(|| format!("opening {}", path.display()))?)
}

pub fn write_results_csv(output: &std::path::Path, mut recs: Vec<Rec>) -> Result<()> {
    recs.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));

    let mut out: Box<dyn io::Write> = if output.as_os_str() == "-" {
        Box::new(io::stdout().lock())
    } else {
        Box::new(File::create(output).with_context(|| format!("creating {}", output.display()))?)
    };

    let mut w = csv::WriterBuilder::new()
        .has_headers(false)
        .from_writer(&mut out);
    for r in recs {
        w.write_record(&[r.path, r.size.to_string(), r.hash_hex])?;
    }
    w.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn open_and_stat_temp_file() {
        let tf = NamedTempFile::new().unwrap();
        let f = open_input_file(tf.path()).unwrap();
        let md = f.metadata().unwrap();
        assert!(md.is_file());
    }

    #[test]
    fn write_results_csv_sorts_by_path() {
        let tf = NamedTempFile::new().unwrap();
        let out_path = tf.path().to_path_buf();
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
}
