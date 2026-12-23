//! Event broadcasting, bounded per-queue `QueueEventRing` (`lastEventId` replay),
//! and `QueueTelemetryJournal` (continuous 1-minute metric buckets).

use crate::events_compact::{CompactEvent, QueueEventRing, RingEvent};
use crate::events_metrics::QueueMetricSeries;
use ahash::AHashMap;
use parking_lot::RwLock;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::broadcast;
use xqueue_core::{JobEvent, QueueMetricsResponse, SymbolInterner, now_ms, shard_index};

const DEFAULT_RING_CAPACITY: usize = 1_000;
const RING_SHARDS: usize = 32;

pub struct EventsManager {
    tx: broadcast::Sender<JobEvent>,
    seq: AtomicU64,
    interner: Option<Arc<SymbolInterner>>,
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
        Self::create(None)
    }

    pub fn with_interner(interner: Arc<SymbolInterner>) -> Self {
        Self::create(Some(interner))
    }

    fn create(interner: Option<Arc<SymbolInterner>>) -> Self {
        let (tx, _) = broadcast::channel(8_192);
        Self {
            tx,
            seq: AtomicU64::new(0),
            interner,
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

    pub fn emit(&self, mut event: JobEvent) -> JobEvent {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if event.timestamp == 0 {
            event.timestamp = now_ms();
        }
        event.event_id = Some(format!("{}-{seq}", event.timestamp));

        {
            let mut rings = self.ring_shard(&event.queue).write();
            if let Some(ring) = rings.get_mut(&event.queue) {
                ring.push(RingEvent::Full(Box::new(event.clone())));
            } else {
                let mut ring = QueueEventRing::new(DEFAULT_RING_CAPACITY);
                ring.push(RingEvent::Full(Box::new(event.clone())));
                rings.insert(event.queue.clone(), ring);
            }
        }
        if self.tx.receiver_count() > 0 {
            let _ = self.tx.send(event.clone());
        }
        event
    }

    pub fn emit_discard(&self, mut event: JobEvent) {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if event.timestamp == 0 {
            event.timestamp = now_ms();
        }
        event.event_id = Some(format!("{}-{seq}", event.timestamp));

        let for_tx = (self.tx.receiver_count() > 0).then(|| event.clone());
        {
            let mut rings = self.ring_shard(&event.queue).write();
            if let Some(ring) = rings.get_mut(&event.queue) {
                ring.push(RingEvent::Full(Box::new(event)));
            } else {
                let q = event.queue.clone();
                let mut ring = QueueEventRing::new(DEFAULT_RING_CAPACITY);
                ring.push(RingEvent::Full(Box::new(event)));
                rings.insert(q, ring);
            }
        }
        if let Some(ev) = for_tx {
            let _ = self.tx.send(ev);
        }
    }

    /// Zero-String single compact event emission (materializes only when subscribers exist).
    pub fn emit_compact_one(&self, queue: &str, mut ev: CompactEvent) {
        ev.seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        if ev.timestamp == 0 {
            ev.timestamp = now_ms();
        }
        let for_tx = (self.tx.receiver_count() > 0)
            .then(|| ev.materialize(queue, self.interner.as_deref()));
        {
            let mut rings = self.ring_shard(queue).write();
            if let Some(ring) = rings.get_mut(queue) {
                ring.push(RingEvent::Compact(ev));
            } else {
                let mut ring = QueueEventRing::new(DEFAULT_RING_CAPACITY);
                ring.push(RingEvent::Compact(ev));
                rings.insert(queue.to_string(), ring);
            }
        }
        if let Some(full) = for_tx {
            let _ = self.tx.send(full);
        }
    }

    /// Zero-String single-lock batch compact event emission (`PUSHB`/`PULLB`/`ACKB` hot paths).
    pub fn emit_compact_batch(&self, queue: &str, mut events: Vec<CompactEvent>) {
        if events.is_empty() {
            return;
        }
        let base_seq = self.seq.fetch_add(events.len() as u64, Ordering::Relaxed) + 1;
        for (i, ev) in events.iter_mut().enumerate() {
            ev.seq = base_seq + i as u64;
        }
        let has_subs = self.tx.receiver_count() > 0;
        let to_broadcast = if has_subs {
            let int = self.interner.as_deref();
            Some(events.iter().map(|e| e.materialize(queue, int)).collect::<Vec<_>>())
        } else {
            None
        };
        {
            let mut rings = self.ring_shard(queue).write();
            let ring = match rings.get_mut(queue) {
                Some(r) => r,
                None => rings
                    .entry(queue.to_string())
                    .or_insert_with(|| QueueEventRing::new(DEFAULT_RING_CAPACITY)),
            };
            for ev in events {
                ring.push(RingEvent::Compact(ev));
            }
        }
        if let Some(batch) = to_broadcast {
            for ev in batch {
                let _ = self.tx.send(ev);
            }
        }
    }

    pub fn emit_batch_discard(&self, queue: &str, mut events: Vec<JobEvent>) {
        if events.is_empty() {
            return;
        }
        let base_seq = self.seq.fetch_add(events.len() as u64, Ordering::Relaxed) + 1;
        for (i, ev) in events.iter_mut().enumerate() {
            if ev.timestamp == 0 {
                ev.timestamp = now_ms();
            }
            ev.event_id = Some(format!("{}-{}", ev.timestamp, base_seq + i as u64));
        }
        let has_subs = self.tx.receiver_count() > 0;
        let mut to_broadcast = has_subs.then(|| Vec::with_capacity(events.len()));
        {
            let mut rings = self.ring_shard(queue).write();
            let ring = match rings.get_mut(queue) {
                Some(r) => r,
                None => rings
                    .entry(queue.to_string())
                    .or_insert_with(|| QueueEventRing::new(DEFAULT_RING_CAPACITY)),
            };
            for ev in events {
                if let Some(out) = to_broadcast.as_mut() {
                    out.push(ev.clone());
                }
                ring.push(RingEvent::Full(Box::new(ev)));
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
            .map(|r| r.since(queue, last_event_id, self.interner.as_deref()))
            .unwrap_or_default()
    }

    pub fn trim_events(&self, queue: &str, max_length: usize) -> usize {
        let mut rings = self.ring_shard(queue).write();
        rings.get_mut(queue).map(|r| r.trim(max_length)).unwrap_or(0)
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

    pub fn get_queue_metrics(&self, queue: &str, metric_type: &str, start: usize, end: i64) -> QueueMetricsResponse {
        let now = now_ms();
        let map = if metric_type == "failed" { &self.failed_metrics } else { &self.completed_metrics };
        map.read().get(queue).map(|s| s.query(start, end, now)).unwrap_or_default()
    }

    pub fn clear_queue(&self, queue: &str) {
        self.ring_shard(queue).write().remove(queue);
        self.completed_metrics.write().remove(queue);
        self.failed_metrics.write().remove(queue);
    }
}
