//! Continuous 1-minute metric buckets (`QueueTelemetryJournal`) for completed/failed jobs.

use xqueue_core::{QueueMetricsMeta, QueueMetricsResponse};

const MAX_METRIC_BUCKETS: usize = 20_160; // 14 days of 1-minute buckets

#[derive(Default)]
pub(crate) struct QueueMetricSeries {
    total_count: u64,
    prev_ts: i64,
    prev_count: u64,
    /// `minute_epoch -> count`
    buckets: std::collections::BTreeMap<i64, u64>,
}

impl QueueMetricSeries {
    pub(crate) fn record(&mut self, ts_ms: i64) {
        self.record_n(ts_ms, 1);
    }

    pub(crate) fn record_n(&mut self, ts_ms: i64, count: u64) {
        if count == 0 {
            return;
        }
        let minute = ts_ms / 60_000;
        self.total_count += count;
        self.prev_ts = ts_ms;
        let bucket_count = {
            let entry = self.buckets.entry(minute).or_insert(0);
            *entry += count;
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

    pub(crate) fn query(&self, start: usize, end: i64, now_ts_ms: i64) -> QueueMetricsResponse {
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
