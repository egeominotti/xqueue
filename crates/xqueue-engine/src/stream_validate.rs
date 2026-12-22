//! Job stream constants and input validation matching `bunqueue-ref/src/domain/types/jobStream.ts`.

use std::collections::VecDeque;
use tokio::sync::broadcast;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{JobStreamChunk, JobStreamSnapshot};

#[derive(Debug, Clone)]
pub enum JobStreamMessage {
    Chunk {
        job_id: String,
        chunk: JobStreamChunk,
    },
    End {
        job_id: String,
        state: String,
        result: Option<serde_json::Value>,
        error: Option<String>,
        truncated: bool,
    },
}

pub const MAX_STREAM_EVENT_LENGTH: usize = 64;
pub const MAX_STREAM_CHUNK_BYTES: usize = 64 * 1024;
pub const MAX_CHUNKS_PER_JOB: usize = 1_024;
pub const MAX_STREAM_BYTES_PER_JOB: usize = 2 * 1024 * 1024;
pub const MAX_TRACKED_STREAMS: usize = 10_000;
pub const STREAM_CLOSED_TTL_MS: i64 = 5 * 60 * 1_000;

/// Validate and normalize a stream event name (`bunqueue-ref/src/domain/types/jobStream.ts:61-76`).
pub fn normalize_stream_event(raw: &str) -> XResult<String> {
    if raw.contains('\r') || raw.contains('\n') || raw.contains('\0') {
        return Err(XQueueError::validation(
            "Stream event name cannot contain CR, LF, or NUL characters",
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_STREAM_EVENT_LENGTH {
        return Err(XQueueError::validation(format!(
            "Stream event name must be 1 to {MAX_STREAM_EVENT_LENGTH} characters"
        )));
    }
    if trimmed == "done" {
        return Err(XQueueError::validation(
            "Stream event name \"done\" is reserved",
        ));
    }
    Ok(trimmed.to_string())
}

pub(crate) struct StoredChunk {
    pub(crate) chunk: JobStreamChunk,
    pub(crate) bytes: usize,
}

pub(crate) struct JobStreamState {
    pub(crate) next_seq: u64,
    pub(crate) total_bytes: usize,
    pub(crate) chunks: VecDeque<StoredChunk>,
    pub(crate) closed: bool,
    pub(crate) closed_at: Option<i64>,
    pub(crate) state: Option<String>,
    pub(crate) result: Option<serde_json::Value>,
    pub(crate) error: Option<String>,
    pub(crate) tx: broadcast::Sender<JobStreamMessage>,
    pub(crate) updated_at: i64,
}

impl JobStreamState {
    pub(crate) fn new(now: i64) -> Self {
        let (tx, _) = broadcast::channel(128);
        Self {
            next_seq: 0,
            total_bytes: 0,
            chunks: VecDeque::new(),
            closed: false,
            closed_at: None,
            state: None,
            result: None,
            error: None,
            tx,
            updated_at: now,
        }
    }

    pub(crate) fn is_expired(&self, now: i64) -> bool {
        self.closed
            && self
                .closed_at
                .is_some_and(|t| now.saturating_sub(t) > STREAM_CLOSED_TTL_MS)
    }

    pub(crate) fn reset_open(&mut self) {
        self.closed = false;
        self.closed_at = None;
        self.state = None;
        self.result = None;
        self.error = None;
    }

    pub(crate) fn build_snapshot(&self, after_seq: u64, limit: Option<usize>) -> JobStreamSnapshot {
        let iter = self
            .chunks
            .iter()
            .filter(|c| c.chunk.seq > after_seq)
            .map(|c| c.chunk.clone());
        let chunks: Vec<JobStreamChunk> = match limit {
            Some(cap) => iter.take(cap).collect(),
            None => iter.collect(),
        };
        let truncated = chunks.first().is_some_and(|c| c.seq > after_seq + 1);
        JobStreamSnapshot {
            chunks,
            closed: self.closed,
            state: self.state.clone(),
            result: self.result.clone(),
            error: self.error.clone(),
            truncated,
        }
    }
}

/// Validate chunk JSON payload size against the 64 KiB cap and return its UTF-8 byte length.
pub fn validate_stream_chunk_bytes(data: &serde_json::Value) -> XResult<usize> {
    let bytes = serde_json::to_vec(data)
        .map_err(|_| XQueueError::validation("Stream chunk data must be JSON-serializable"))?
        .len();
    if bytes > MAX_STREAM_CHUNK_BYTES {
        return Err(XQueueError::validation(format!(
            "Stream chunk data ({bytes} bytes) exceeds maximum {MAX_STREAM_CHUNK_BYTES} bytes"
        )));
    }
    Ok(bytes)
}
