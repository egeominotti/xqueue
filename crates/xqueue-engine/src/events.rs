//! Event broadcasting, bounded per-queue `QueueEventRing` (`lastEventId` replay),
//! and `QueueTelemetryJournal` (continuous 1-minute metric buckets).

use crate::events_metrics::QueueMetricSeries;
use ahash::AHashMap;
use parking_lot::RwLock;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::broadcast;
use xqueue_core::{JobEvent, QueueMetricsResponse, now_ms, shard_index};

const DEFAULT_RING_CAPACITY: usize = 1_000;
const RING_SHARDS: usize = 32;

struct QueueEventRing {
    events: VecDeque<JobEvent>,
    max_len: usize,
    total_events: u64,
}

impl QueueEventRing {
    fn new(max_len: usize) -> Self {
        Self {
            events: VecDeque::new(),
            max_len: max_len.max(1),
            total_events: 0,
        }
    }

    fn push(&mut self, ev: JobEvent) {
        self.total_events += 1;
        if self.events.len() >= self.max_len {
            self.events.pop_front();
        }
        self.events.push_back(ev);
    }

    fn trim(&mut self, max_len: usize) -> usize {
        let mut removed = 0;
        while self.events.len() > max_len {
            self.events.pop_front();
            removed += 1;
        }
        removed
    }

    fn since(&self, last_event_id: &str) -> Vec<JobEvent> {
        if last_event_id == "$" {
            return Vec::new();
        }
        if last_event_id.is_empty() || last_event_id == "0-0" || last_event_id == "0" {
            return self.events.iter().cloned().collect();
        }
        let Some(target) = parse_event_id(last_event_id) else {
            return Vec::new();
        };
        self.events
            .iter()
            .filter(|ev| {
                let Some(cur) = ev.event_id.as_deref().and_then(parse_event_id) else {
                    return false;
                };
                match (cur, target) {
                    ((Some(ct), cs), (Some(tt), ts)) => ct > tt || (ct == tt && cs > ts),
                    ((_, cs), (None, ts)) => cs > ts,
                    ((None, _), (Some(_), _)) => false,
                }
            })
            .cloned()
            .collect()
    }
}

fn parse_event_id(id: &str) -> Option<(Option<i64>, u64)> {
    if let Some((ts, seq)) = id.split_once('-') {
        if ts.is_empty() || seq.is_empty() || !ts.bytes().all(|b| b.is_ascii_digit()) || !seq.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        return Some((Some(ts.parse().ok()?), seq.parse().ok()?));
    }
    if !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()) {
        return Some((None, id.parse().ok()?));
    }
    None
}

pub struct EventsManager {
    tx: broadcast::Sender<JobEvent>,
    seq: AtomicU64,
    rings: [RwLock<AHashMap<String, QueueEventRing>>; RING_SHARDS],
    completed_metrics: RwLock<AHashMap<String, QueueMetricSeries>>,
    failed_metrics: RwLock<AHashMap<String, QueueMetricSeries>>,
}

impl Default for EventsManager {
    fn default() -> Self {
        Self::new()
    }
}

impl EventsManager {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(8_192);
        Self {
            tx,
            seq: AtomicU64::new(0),
            rings: std::array::from_fn(|_| RwLock::new(AHashMap::new())),
            completed_metrics: RwLock::new(AHashMap::new()),
            failed_metrics: RwLock::new(AHashMap::new()),
        }
    }

    #[inline]
    fn ring_shard(&self, queue: &str) -> &RwLock<AHashMap<String, QueueEventRing>> {
        &self.rings[shard_index(queue, RING_SHARDS)]
    }

    pub fn subscribe(&self) -> broadcast::Receiver<JobEvent> {
        self.tx.subscribe()
    }

    pub fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }

    /// Emit an event, stamping a monotonic `eventId = "{ts}-{seq}"`, recording into the queue's
    /// replay ring, and fanning out to live subscribers.
    pub fn emit(&self, mut event: JobEvent) -> JobEvent {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if event.timestamp == 0 {
            event.timestamp = now_ms();
        }
        event.event_id = Some(format!("{}-{seq}", event.timestamp));

        {
            let mut rings = self.ring_shard(&event.queue).write();
            if let Some(ring) = rings.get_mut(&event.queue) {
                ring.push(event.clone());
            } else {
                let mut ring = QueueEventRing::new(DEFAULT_RING_CAPACITY);
                ring.push(event.clone());
                rings.insert(event.queue.clone(), ring);
            }
        }

        if self.tx.receiver_count() > 0 {
            let _ = self.tx.send(event.clone());
        }
        event
    }

    /// Zero-clone fast path when caller does not need the emitted `JobEvent` back.
    pub fn emit_discard(&self, mut event: JobEvent) {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if event.timestamp == 0 {
            event.timestamp = now_ms();
        }
        event.event_id = Some(format!("{}-{seq}", event.timestamp));

        let has_subs = self.tx.receiver_count() > 0;
        let for_tx = if has_subs { Some(event.clone()) } else { None };
        {
            let mut rings = self.ring_shard(&event.queue).write();
            if let Some(ring) = rings.get_mut(&event.queue) {
                ring.push(event);
            } else {
                let q = event.queue.clone();
                let mut ring = QueueEventRing::new(DEFAULT_RING_CAPACITY);
                ring.push(event);
                rings.insert(q, ring);
            }
        }
        if let Some(ev) = for_tx {
            let _ = self.tx.send(ev);
        }
    }

    /// Single-lock batch event emission for a single queue (`PUSHB`/`PULLB` hot path).
    pub fn emit_batch_discard(&self, queue: &str, events: Vec<JobEvent>) {
        if events.is_empty() {
            return;
        }
        let base_seq = self.seq.fetch_add(events.len() as u64, Ordering::Relaxed) + 1;
        let has_subs = self.tx.receiver_count() > 0;
        let mut to_broadcast = if has_subs {
            Some(Vec::with_capacity(events.len()))
        } else {
            None
        };
        {
            let mut rings = self.ring_shard(queue).write();
            if let Some(ring) = rings.get_mut(queue) {
                push_batch_to_ring(ring, events, base_seq, &mut to_broadcast);
            } else {
                let mut ring = QueueEventRing::new(DEFAULT_RING_CAPACITY);
                push_batch_to_ring(&mut ring, events, base_seq, &mut to_broadcast);
                rings.insert(queue.to_string(), ring);
            }
        }
        if let Some(batch) = to_broadcast {
            for ev in batch {
                let _ = self.tx.send(ev);
            }
        }
    }

    pub fn get_events_since(&self, queue: &str, last_event_id: &str) -> Vec<JobEvent> {
        let rings = self.ring_shard(queue).read();
        rings
            .get(queue)
            .map(|r| r.since(last_event_id))
            .unwrap_or_default()
    }

    pub fn trim_events(&self, queue: &str, max_length: usize) -> usize {
        let mut rings = self.ring_shard(queue).write();
        rings
            .get_mut(queue)
            .map(|r| r.trim(max_length))
            .unwrap_or(0)
    }

    pub fn record_completed_metric(&self, queue: &str, ts_ms: i64) {
        self.record_completed_metric_n(queue, ts_ms, 1);
    }

    pub fn record_completed_metric_n(&self, queue: &str, ts_ms: i64, count: u64) {
        let mut map = self.completed_metrics.write();
        if let Some(s) = map.get_mut(queue) {
            s.record_n(ts_ms, count);
        } else {
            map.entry(queue.to_string()).or_default().record_n(ts_ms, count);
        }
    }

    pub fn record_failed_metric(&self, queue: &str, ts_ms: i64) {
        let mut map = self.failed_metrics.write();
        if let Some(s) = map.get_mut(queue) {
            s.record(ts_ms);
        } else {
            map.entry(queue.to_string()).or_default().record(ts_ms);
        }
    }

    pub fn get_queue_metrics(
        &self,
        queue: &str,
        metric_type: &str,
        start: usize,
        end: i64,
    ) -> QueueMetricsResponse {
        let now = now_ms();
        let map = if metric_type == "failed" {
            self.failed_metrics.read()
        } else {
            self.completed_metrics.read()
        };
        map.get(queue)
            .map(|s| s.query(start, end, now))
            .unwrap_or_default()
    }

    pub fn clear_queue(&self, queue: &str) {
        self.ring_shard(queue).write().remove(queue);
        self.completed_metrics.write().remove(queue);
        self.failed_metrics.write().remove(queue);
    }
}

fn push_batch_to_ring(
    ring: &mut QueueEventRing,
    mut events: Vec<JobEvent>,
    base_seq: u64,
    to_broadcast: &mut Option<Vec<JobEvent>>,
) {
    for (i, ev) in events.iter_mut().enumerate() {
        if ev.timestamp == 0 {
            ev.timestamp = now_ms();
        }
        ev.event_id = Some(format!("{}-{}", ev.timestamp, base_seq + i as u64));
    }
    for ev in events {
        if let Some(out) = to_broadcast.as_mut() {
            out.push(ev.clone());
        }
        ring.push(ev);
    }
}
