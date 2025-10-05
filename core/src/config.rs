use std::num::NonZeroUsize;

use anyhow::{Result, bail};

/// Streaming configuration options used when sequentially decoding compressed archives.
#[derive(Debug, Clone)]
pub struct StreamingConfig {
    pub small_file_threshold: usize,
}

impl StreamingConfig {
    pub fn new(small_file_threshold: usize) -> Result<Self> {
        if small_file_threshold == 0 {
            bail!("small_file_threshold must be greater than zero");
        }
        Ok(Self {
            small_file_threshold,
        })
    }
}

/// Queue sizing parameters shared across all queue policies.
#[derive(Debug, Clone)]
pub struct QueueParams {
    pub depth_multiplier: NonZeroUsize,
    pub window_chunks: NonZeroUsize,
}

impl QueueParams {
    pub fn window_bytes(&self, chunk_bytes: NonZeroUsize) -> u64 {
        self.window_chunks.get() as u64 * chunk_bytes.get() as u64
    }

    pub fn queue_capacity(&self, threads: NonZeroUsize) -> usize {
        threads.get() * self.depth_multiplier.get()
    }
}

/// Engine configuration aggregated through the builder.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    threads: NonZeroUsize,
    chunk_bytes: NonZeroUsize,
    queue: QueueParams,
    streaming: StreamingConfig,
}

impl EngineConfig {
    pub fn builder() -> EngineConfigBuilder {
        EngineConfigBuilder::default()
    }

    pub fn threads(&self) -> NonZeroUsize {
        self.threads
    }

    pub fn chunk_bytes(&self) -> NonZeroUsize {
        self.chunk_bytes
    }

    pub fn queue(&self) -> &QueueParams {
        &self.queue
    }

    pub fn streaming(&self) -> &StreamingConfig {
        &self.streaming
    }

    pub fn queue_capacity(&self) -> usize {
        self.queue.queue_capacity(self.threads)
    }

    pub fn window_bytes(&self) -> u64 {
        self.queue.window_bytes(self.chunk_bytes)
    }
}

#[derive(Default)]
pub struct EngineConfigBuilder {
    threads: Option<NonZeroUsize>,
    chunk_bytes: Option<NonZeroUsize>,
    queue_depth_multiplier: Option<NonZeroUsize>,
    queue_window_chunks: Option<NonZeroUsize>,
    small_file_threshold: Option<usize>,
}

impl EngineConfigBuilder {
    pub fn threads(mut self, threads: NonZeroUsize) -> Self {
        self.threads = Some(threads);
        self
    }

    pub fn chunk_bytes(mut self, chunk_bytes: NonZeroUsize) -> Self {
        self.chunk_bytes = Some(chunk_bytes);
        self
    }

    pub fn queue_depth_multiplier(mut self, depth_multiplier: NonZeroUsize) -> Self {
        self.queue_depth_multiplier = Some(depth_multiplier);
        self
    }

    pub fn queue_window_chunks(mut self, window_chunks: NonZeroUsize) -> Self {
        self.queue_window_chunks = Some(window_chunks);
        self
    }

    pub fn small_file_threshold(mut self, threshold: usize) -> Self {
        self.small_file_threshold = Some(threshold);
        self
    }

    pub fn build(self) -> Result<EngineConfig> {
        let threads = self
            .threads
            .ok_or_else(|| anyhow::anyhow!("threads is required"))?;
        let chunk_bytes = self
            .chunk_bytes
            .ok_or_else(|| anyhow::anyhow!("chunk_bytes is required"))?;
        let depth_multiplier = self
            .queue_depth_multiplier
            .ok_or_else(|| anyhow::anyhow!("queue_depth_multiplier is required"))?;
        let window_chunks = self
            .queue_window_chunks
            .ok_or_else(|| anyhow::anyhow!("queue_window_chunks is required"))?;
        let small_file_threshold = self.small_file_threshold.unwrap_or(1024 * 1024);
        let streaming = StreamingConfig::new(small_file_threshold)?;
        Ok(EngineConfig {
            threads,
            chunk_bytes,
            queue: QueueParams {
                depth_multiplier,
                window_chunks,
            },
            streaming,
        })
    }
}
