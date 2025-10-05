/// UI-agnostic callbacks used by the engine to surface progress events.
pub trait ProgressSink: Send + Sync + 'static {
    fn on_index_file_found(&self, _bytes: u64) {}
    fn on_archive_scanned(&self, _bytes: u64) {}
    fn on_total_discovered_set(&self, _total: u64) {}
    fn on_io_advanced(&self, _bytes_total: u64) {}
    fn on_queue_bytes(&self, _used: u64, _cap: u64) {}
    fn on_file_hashed(&self) {}
}

/// Default no-op progress sink.
pub struct NullProgress;

impl ProgressSink for NullProgress {}
