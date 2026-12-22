//! Job stream constants and input validation matching `bunqueue-ref/src/domain/types/jobStream.ts`.

use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::JobStreamChunk;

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
