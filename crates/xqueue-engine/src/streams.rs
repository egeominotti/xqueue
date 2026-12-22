//! Live worker-to-client SSE/TCP job streaming (`job.stream()`, `StreamChunk`,
//! `GetJobStream`, `SubscribeJobStream`) with `Last-Event-ID` / `afterSeq` replay,
//! byte/chunk caps, dynamic `truncated` detection, retry reopen, and 5-minute closed TTL.

pub use crate::stream_validate::{
    JobStreamMessage, MAX_CHUNKS_PER_JOB, MAX_STREAM_BYTES_PER_JOB, MAX_STREAM_CHUNK_BYTES,
    MAX_STREAM_EVENT_LENGTH, MAX_TRACKED_STREAMS, STREAM_CLOSED_TTL_MS, normalize_stream_event,
    validate_stream_chunk_bytes,
};
use ahash::AHashMap;
use parking_lot::RwLock;
use std::collections::VecDeque;
use tokio::sync::broadcast;
use xqueue_core::{JobStreamChunk, JobStreamSnapshot, now_ms};

struct StoredChunk {
    chunk: JobStreamChunk,
    bytes: usize,
}

struct JobStreamState {
    next_seq: u64,
    total_bytes: usize,
    chunks: VecDeque<StoredChunk>,
    closed: bool,
    closed_at: Option<i64>,
    state: Option<String>,
    result: Option<serde_json::Value>,
    error: Option<String>,
    tx: broadcast::Sender<JobStreamMessage>,
    updated_at: i64,
}

impl JobStreamState {
    fn new(now: i64) -> Self {
        let (tx, _) = broadcast::channel(512);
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

    fn is_expired(&self, now: i64) -> bool {
        self.closed
            && self
                .closed_at
                .is_some_and(|t| now.saturating_sub(t) > STREAM_CLOSED_TTL_MS)
    }

    fn reset_open(&mut self) {
        self.closed = false;
        self.closed_at = None;
        self.state = None;
        self.result = None;
        self.error = None;
    }

    fn build_snapshot(&self, after_seq: u64, limit: Option<usize>) -> JobStreamSnapshot {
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

pub struct JobStreamManager {
    streams: RwLock<AHashMap<String, JobStreamState>>,
}

impl Default for JobStreamManager {
    fn default() -> Self {
        Self::new()
    }
}

impl JobStreamManager {
    pub fn new() -> Self {
        Self {
            streams: RwLock::new(AHashMap::new()),
        }
    }

    /// Append a chunk for an active job and notify live subscribers.
    pub fn append_chunk(
        &self,
        job_id: &str,
        event: String,
        data: serde_json::Value,
    ) -> JobStreamChunk {
        let byte_size = serde_json::to_vec(&data).map(|v| v.len()).unwrap_or(0);
        self.append_chunk_with_bytes(job_id, event, data, byte_size)
    }

    pub fn append_chunk_with_bytes(
        &self,
        job_id: &str,
        event: String,
        data: serde_json::Value,
        byte_size: usize,
    ) -> JobStreamChunk {
        let now = now_ms();
        let mut map = self.streams.write();
        if map.len() >= MAX_TRACKED_STREAMS && !map.contains_key(job_id) {
            let victim = map
                .iter()
                .find(|(_, s)| s.is_expired(now))
                .or_else(|| map.iter().filter(|(_, s)| s.closed).min_by_key(|(_, s)| s.updated_at))
                .or_else(|| map.iter().min_by_key(|(_, s)| s.updated_at))
                .map(|(k, _)| k.clone());
            if let Some(k) = victim {
                map.remove(&k);
            }
        }
        let st = map
            .entry(job_id.to_string())
            .or_insert_with(|| JobStreamState::new(now));
        if st.closed {
            st.reset_open();
        }
        st.next_seq += 1;
        let chunk = JobStreamChunk {
            seq: st.next_seq,
            event,
            data,
            timestamp: now,
        };
        st.total_bytes = st.total_bytes.saturating_add(byte_size);
        st.chunks.push_back(StoredChunk {
            chunk: chunk.clone(),
            bytes: byte_size,
        });
        while st.chunks.len() > 1
            && (st.chunks.len() > MAX_CHUNKS_PER_JOB || st.total_bytes > MAX_STREAM_BYTES_PER_JOB)
        {
            if let Some(evicted) = st.chunks.pop_front() {
                st.total_bytes = st.total_bytes.saturating_sub(evicted.bytes);
            }
        }
        st.updated_at = now;
        let _ = st.tx.send(JobStreamMessage::Chunk {
            job_id: job_id.to_string(),
            chunk: chunk.clone(),
        });
        chunk
    }

    /// Reopen a closed stream when a failed job is retried or requeued.
    pub fn reopen_stream(&self, job_id: &str) {
        if let Some(st) = self.streams.write().get_mut(job_id)
            && st.closed
        {
            st.reset_open();
        }
    }

    /// Mark a job stream terminal and broadcast `streamEnd`.
    pub fn close_stream(
        &self,
        job_id: &str,
        state: &str,
        result: Option<serde_json::Value>,
        error: Option<String>,
    ) {
        let now = now_ms();
        let mut map = self.streams.write();
        let st = map
            .entry(job_id.to_string())
            .or_insert_with(|| JobStreamState::new(now));
        if st.closed {
            return;
        }
        st.closed = true;
        st.closed_at = Some(now);
        st.state = Some(state.to_string());
        st.result = result.clone();
        st.error = error.clone();
        st.updated_at = now;
        let _ = st.tx.send(JobStreamMessage::End {
            job_id: job_id.to_string(),
            state: state.to_string(),
            result,
            error,
            truncated: false,
        });
    }

    pub fn get_snapshot(&self, job_id: &str, after_seq: u64, limit: usize) -> JobStreamSnapshot {
        let cap = limit.clamp(1, MAX_CHUNKS_PER_JOB);
        let now = now_ms();
        let mut map = self.streams.write();
        if map.get(job_id).is_some_and(|s| s.is_expired(now)) {
            map.remove(job_id);
        }
        match map.get(job_id) {
            Some(st) => st.build_snapshot(after_seq, Some(cap)),
            None => JobStreamSnapshot {
                chunks: Vec::new(),
                closed: false,
                state: None,
                result: None,
                error: None,
                truncated: false,
            },
        }
    }

    /// Atomically subscribe and capture replay chunks (`seq > after_seq`) before live arrivals.
    pub fn subscribe(
        &self,
        job_id: &str,
        after_seq: u64,
        known_terminal_state: Option<(String, Option<serde_json::Value>, Option<String>)>,
    ) -> (JobStreamSnapshot, Option<broadcast::Receiver<JobStreamMessage>>) {
        let now = now_ms();
        let mut map = self.streams.write();
        if map.get(job_id).is_some_and(|s| s.is_expired(now)) {
            map.remove(job_id);
        }
        if let Some((term_state, res, err)) = known_terminal_state {
            if let Some(st) = map.get_mut(job_id) {
                if !st.closed {
                    st.closed = true;
                    st.closed_at = Some(now);
                    st.state = Some(term_state);
                    st.result = res;
                    st.error = err;
                }
                return (st.build_snapshot(after_seq, None), None);
            }
            return (
                JobStreamSnapshot {
                    chunks: Vec::new(),
                    closed: true,
                    state: Some(term_state),
                    result: res,
                    error: err,
                    truncated: false,
                },
                None,
            );
        }
        let st = map
            .entry(job_id.to_string())
            .or_insert_with(|| JobStreamState::new(now));
        let snap = st.build_snapshot(after_seq, None);
        let rx = if st.closed {
            None
        } else {
            Some(st.tx.subscribe())
        };
        (snap, rx)
    }

    /// Prune closed streams whose 5-minute TTL has expired.
    pub fn prune_expired(&self, now: i64) -> usize {
        let mut map = self.streams.write();
        let before = map.len();
        map.retain(|_, st| !st.is_expired(now));
        before.saturating_sub(map.len())
    }

    pub fn remove(&self, job_id: &str) {
        self.streams.write().remove(job_id);
    }

    pub fn len(&self) -> usize {
        self.streams.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
