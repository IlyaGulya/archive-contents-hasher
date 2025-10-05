use anyhow::Result;
use std::fs::File;
use std::io::Read;
use std::sync::Arc;

/// Output record representing the hashed contents of an archive entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rec {
    pub path: String,
    pub size: u64,
    pub hash_hex: String,
}

/// Work scheduled onto the hashing worker pool.
#[derive(Debug)]
pub struct WorkItem {
    pub path: String,
    pub size: u64,
    pub payload: WorkPayload,
}

/// Payload variants for hashing work.
#[derive(Debug)]
pub enum WorkPayload {
    /// Random-access slice stored on disk.
    FileSlice {
        file: Arc<File>,
        offset: u64,
        len: u64,
    },
    /// Fully buffered contents kept in memory.
    InMemory { data: Arc<Vec<u8>> },
}

/// Job structure sent to worker threads including queue reservation metadata.
#[derive(Debug)]
pub struct QueuedJob {
    pub work: WorkItem,
    pub reserved_bytes: u64,
}

/// Streaming entry that must be hashed inline because random access is not possible.
pub struct InlineStream<'a> {
    pub path: String,
    pub size: u64,
    pub reader: &'a mut dyn Read,
}

/// Trait implemented by archive readers to drive the engine.
pub trait ArchiveReader {
    fn drive<H: ArchiveHandler>(&mut self, handler: &mut H) -> Result<()>;
}

/// Callback interface satisfied by the engine to consume archive entries.
pub trait ArchiveHandler {
    fn queue_item(&mut self, item: WorkItem, scanned_position: Option<u64>) -> Result<()>;

    fn inline_item(&mut self, item: InlineStream<'_>, scanned_position: Option<u64>) -> Result<()>;

    fn non_file(&mut self, scanned_position: Option<u64>) -> Result<()>;
}
