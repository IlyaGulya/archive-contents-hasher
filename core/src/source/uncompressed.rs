use std::fs::File;
use std::sync::Arc;

use anyhow::{Context, Result};
use tracing::warn;

use crate::types::{ArchiveHandler, ArchiveReader, WorkItem, WorkPayload};

pub struct UncompressedTar {
    archive: tar::Archive<File>,
    shared_file: Arc<File>,
    total_bytes: u64,
}

impl UncompressedTar {
    pub fn new(file: File, total_bytes: u64) -> Result<Self> {
        let file_for_archive = file
            .try_clone()
            .context("cloning file handle for tar reader")?;
        let shared_file = Arc::new(file);
        Ok(Self {
            archive: tar::Archive::new(file_for_archive),
            shared_file,
            total_bytes,
        })
    }
}

fn entry_path(entry: &tar::Entry<'_, File>) -> String {
    entry
        .path()
        .ok()
        .and_then(|p| p.into_owned().into_os_string().into_string().ok())
        .map(|mut s| {
            if s.starts_with("./") {
                s.drain(..2);
            }
            s
        })
        .unwrap_or_else(|| "<invalid-utf8>".to_string())
}

impl ArchiveReader for UncompressedTar {
    fn drive<H: ArchiveHandler>(&mut self, handler: &mut H) -> Result<()>
    where
        H: ArchiveHandler,
    {
        let mut entries = self.archive.entries_with_seek()?;
        while let Some(next) = entries.next() {
            let entry = match next {
                Ok(e) => e,
                Err(err) => {
                    warn!(error = %err, "skipping tar entry due to error");
                    handler.non_file(None)?;
                    continue;
                }
            };
            let header = entry.header().clone();
            let data_off = entry.raw_file_position();
            let size = header.size().unwrap_or(0);
            let padded = ((size + 511) / 512) * 512;
            let scanned = (data_off.saturating_add(padded)).min(self.total_bytes);
            if !header.entry_type().is_file() {
                handler.non_file(Some(scanned))?;
                continue;
            }
            let path = entry_path(&entry);
            let item = WorkItem {
                path,
                size,
                payload: WorkPayload::FileSlice {
                    file: Arc::clone(&self.shared_file),
                    offset: data_off,
                    len: size,
                },
            };
            handler.queue_item(item, Some(scanned))?;
        }
        Ok(())
    }
}
