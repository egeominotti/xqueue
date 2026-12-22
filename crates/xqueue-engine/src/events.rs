//! Event broadcasting, bounded per-queue `QueueEventRing` (`lastEventId` replay),
//! and `QueueTelemetryJournal` (continuous 1-minute metric buckets).

use ahash::AHashMap;
use parking_lot::RwLock;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::broadcast;
use xqueue_core::{JobEvent, QueueMetricsMeta, QueueMetricsResponse, now_ms};

const DEFAULT_RING_CAPACITY: usize = 1_000;
const MAX_METRIC_BUCKETS: usize = 20_160; // 14 days of 1-minute buckets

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

#[derive(Default)]
struct QueueMetricSeries {
    total_count: u64,
    prev_ts: i64,
    prev_count: u64,
    /// `minute_epoch -> count`
    buckets: std::collections::BTreeMap<i64, u64>,
}

impl QueueMetricSeries {
    fn record(&mut self, ts_ms: i64) {
        let minute = ts_ms / 60_000;
        self.total_count += 1;
        self.prev_ts = ts_ms;
        let bucket_count = {
            let entry = self.buckets.entry(minute).or_insert(0);
            *entry += 1;
            *entry
        };
        self.prev_count = bucket_count;
        while self.buckets.len() > MAX_METRIC_BUCKETS {
            if let Some(&oldest) = self.buckets.keys().next() {
                self.buckets.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn query(&self, start: usize, end: i64, now_ts_ms: i64) -> QueueMetricsResponse {
        let meta = QueueMetricsMeta {
            count: self.total_count,
            prev_ts: self.prev_ts,
            prev_count: self.prev_count,
        };
        if self.buckets.is_empty() {
            return QueueMetricsResponse {
                meta,
                data: Vec::new(),
                count: 0,
            };
        }
        let newest_min = (*self.buckets.keys().next_back().unwrap()).max(now_ts_ms / 60_000);
        let oldest_min = *self.buckets.keys().next().unwrap();
        let total_span = ((newest_min - oldest_min + 1).max(0) as usize).min(MAX_METRIC_BUCKETS);

        // Newest-first continuous 1-minute series with 0-filled gaps
        let mut full = Vec::with_capacity(total_span);
        for offset in 0..total_span {
            let m = newest_min - (offset as i64);
            full.push(*self.buckets.get(&m).unwrap_or(&0));
        }
        let pre_count = full.len();
        if start >= pre_count {
            return QueueMetricsResponse {
                meta,
                data: Vec::new(),
                count: pre_count,
            };
        }
        let end_idx = if end < 0 {
            let e = pre_count as i64 + end;
            if e < 0 {
                return QueueMetricsResponse {
                    meta,
                    data: Vec::new(),
                    count: pre_count,
                };
            }
            (e as usize).min(pre_count - 1)
        } else {
            (end as usize).min(pre_count - 1)
        };
        if end_idx < start {
            return QueueMetricsResponse {
                meta,
                data: Vec::new(),
                count: pre_count,
            };
        }
        QueueMetricsResponse {
            meta,
            data: full[start..=end_idx].to_vec(),
            count: pre_count,
        }
    }
}

pub struct EventsManager {
    tx: broadcast::Sender<JobEvent>,
    seq: AtomicU64,
    rings: RwLock<AHashMap<String, QueueEventRing>>,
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
            rings: RwLock::new(AHashMap::new()),
            completed_metrics: RwLock::new(AHashMap::new()),
            failed_metrics: RwLock::new(AHashMap::new()),
        }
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
        let eid = format!("{}-{seq}", event.timestamp);
        event.event_id = Some(eid);

        {
            let mut rings = self.rings.write();
            rings
                .entry(event.queue.clone())
                .or_insert_with(|| QueueEventRing::new(DEFAULT_RING_CAPACITY))
                .push(event.clone());
        }

        let _ = self.tx.send(event.clone());
        event
    }

    pub fn get_events_since(&self, queue: &str, last_event_id: &str) -> Vec<JobEvent> {
        let rings = self.rings.read();
        rings
            .get(queue)
            .map(|r| r.since(last_event_id))
            .unwrap_or_default()
    }

    pub fn trim_events(&self, queue: &str, max_length: usize) -> usize {
        let mut rings = self.rings.write();
        rings
            .get_mut(queue)
            .map(|r| r.trim(max_length))
            .unwrap_or(0)
    }

    pub fn record_completed_metric(&self, queue: &str, ts_ms: i64) {
        self.completed_metrics
            .write()
            .entry(queue.to_string())
            .or_default()
            .record(ts_ms);
    }

    pub fn record_failed_metric(&self, queue: &str, ts_ms: i64) {
        self.failed_metrics
            .write()
            .entry(queue.to_string())
            .or_default()
            .record(ts_ms);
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
        self.rings.write().remove(queue);
        self.completed_metrics.write().remove(queue);
        self.failed_metrics.write().remove(queue);
    }
}
