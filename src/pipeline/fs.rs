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

    let mut w = csv::WriterBuilder::new().has_headers(false).from_writer(&mut out);
    for r in recs {
        w.write_record(&[r.path, r.size.to_string(), r.hash_hex])?;
    }
    w.flush()?;
    Ok(())
}

