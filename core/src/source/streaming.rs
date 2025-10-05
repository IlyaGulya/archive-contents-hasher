use std::io::Read;
use std::sync::Arc;

use anyhow::{Context, Result};
use tracing::warn;

use crate::types::{ArchiveHandler, ArchiveReader, InlineStream, WorkItem, WorkPayload};

pub struct StreamingTar<R: Read> {
    archive: tar::Archive<R>,
    small_file_threshold: usize,
}

impl<R: Read> StreamingTar<R> {
    pub fn new(reader: R, small_file_threshold: usize) -> Self {
        Self {
            archive: tar::Archive::new(reader),
            small_file_threshold,
        }
    }
}

fn entry_path(entry: &tar::Entry<'_, impl Read>) -> String {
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

impl<R> ArchiveReader for StreamingTar<R>
where
    R: Read + Send,
{
    fn drive<H: ArchiveHandler>(&mut self, handler: &mut H) -> Result<()>
    where
        H: ArchiveHandler,
    {
        let mut entries = self.archive.entries()?;
        while let Some(next) = entries.next() {
            let mut entry = match next {
                Ok(e) => e,
                Err(err) => {
                    warn!(error = %err, "skipping tar entry due to error");
                    handler.non_file(None)?;
                    continue;
                }
            };
            let header = entry.header().clone();
            if !header.entry_type().is_file() {
                handler.non_file(None)?;
                continue;
            }
            let path = entry_path(&entry);
            let size = header.size().unwrap_or(0);
            if size > 0 && (size as usize) <= self.small_file_threshold {
                let mut buf = Vec::with_capacity(size as usize);
                entry
                    .read_to_end(&mut buf)
                    .with_context(|| format!("reading {path} from streaming archive"))?;
                let len = buf.len() as u64;
                let item = WorkItem {
                    path,
                    size: len,
                    payload: WorkPayload::InMemory {
                        data: Arc::new(buf),
                    },
                };
                handler.queue_item(item, None)?;
            } else {
                let size = header.size().unwrap_or(0);
                let inline_reader = InlineStream {
                    path,
                    size,
                    reader: &mut entry,
                };
                handler.inline_item(inline_reader, None)?;
            }
        }
        Ok(())
    }
}
