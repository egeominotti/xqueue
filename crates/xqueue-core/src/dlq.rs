//! Dead Letter Queue shard with filtering, stats, auto-retry exponential backoff, and age/size purging.

use crate::id::CompactJobId;
use crate::types::{DlqConfig, DlqEntry, DlqFilter, DlqStats, FailureReason};
use ahash::AHashMap;
use std::collections::{BTreeMap, VecDeque};

const ALL_FAILURE_REASONS: [FailureReason; 7] = [
    FailureReason::ExplicitFail,
    FailureReason::MaxAttemptsExceeded,
    FailureReason::Timeout,
    FailureReason::Stalled,
    FailureReason::TtlExpired,
    FailureReason::WorkerLost,
    FailureReason::Unknown,
];

/// Build an empty `DlqStats` with all 7 `FailureReason` keys initialized to 0 and `by_queue`.
pub fn empty_dlq_stats(queue: &str) -> DlqStats {
    let by_reason = ALL_FAILURE_REASONS.iter().map(|r| (r.as_str().to_string(), 0)).collect();
    let mut by_queue = BTreeMap::new();
    if !queue.is_empty() {
        by_queue.insert(queue.to_string(), 0);
    }
    DlqStats { total: 0, by_reason, by_queue, pending_retry: 0, expired: 0, oldest_entry: None, newest_entry: None }
}

/// Per-queue Dead Letter Queue container.
#[derive(Debug, Clone)]
pub struct QueueDlq {
    entries: VecDeque<DlqEntry>,
    by_id: AHashMap<CompactJobId, usize>,
    pub config: DlqConfig,
}

impl Default for QueueDlq {
    fn default() -> Self {
        Self::new(DlqConfig::default())
    }
}

impl QueueDlq {
    pub fn new(config: DlqConfig) -> Self {
        Self {
            entries: VecDeque::new(),
            by_id: AHashMap::new(),
            config,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn contains(&self, id: &CompactJobId) -> bool {
        self.by_id.contains_key(id)
    }

    pub fn get(&self, id: &CompactJobId) -> Option<&DlqEntry> {
        let &idx = self.by_id.get(id)?;
        self.entries.get(idx)
    }

    /// Push a new entry into DLQ, applying `max_entries` cap (oldest evicted first).
    pub fn push(&mut self, mut entry: DlqEntry) -> Option<CompactJobId> {
        // Compute auto-retry and expiry timestamps from config if not already set.
        if entry.expires_at.is_none()
            && let Some(max_age) = self.config.max_age
            && max_age > 0
        {
            entry.expires_at = Some(entry.entered_at.saturating_add(max_age));
        }
        if entry.next_retry_at.is_none()
            && self.config.auto_retry
            && entry.retry_count < self.config.max_auto_retries
        {
            let mult = 1i64 << entry.retry_count.min(30);
            let delay = self.config.auto_retry_interval.saturating_mul(mult);
            entry.next_retry_at = Some(entry.entered_at.saturating_add(delay));
        }

        // Deduplicate by job ID if already present.
        if self.by_id.contains_key(&entry.job.id) {
            self.remove(&entry.job.id);
        }

        let mut evicted = None;
        if self.config.max_entries > 0 && self.entries.len() >= self.config.max_entries {
            if let Some(old) = self.entries.pop_front() {
                evicted = Some(old.job.id);
                self.rebuild_index();
            }
        }
        let idx = self.entries.len();
        self.by_id.insert(entry.job.id.clone(), idx);
        self.entries.push_back(entry);
        evicted
    }

    pub fn remove(&mut self, id: &CompactJobId) -> Option<DlqEntry> {
        let idx = self.by_id.remove(id)?;
        let entry = self.entries.remove(idx)?;
        self.rebuild_index();
        Some(entry)
    }

    pub fn clear(&mut self) -> Vec<DlqEntry> {
        self.by_id.clear();
        self.entries.drain(..).collect()
    }

    pub fn list(&self, filter: Option<&DlqFilter>, now: i64) -> Vec<DlqEntry> {
        let mut matched: Vec<&DlqEntry> = self
            .entries
            .iter()
            .filter(|e| matches_filter(e, filter, now))
            .collect();
        if let Some(f) = filter {
            let offset = f.offset.unwrap_or(0);
            if offset >= matched.len() {
                return Vec::new();
            }
            matched = matched.split_off(offset);
            if let Some(limit) = f.limit {
                matched.truncate(limit);
            }
        }
        matched.into_iter().cloned().collect()
    }

    pub fn stats(&self, now: i64) -> DlqStats {
        self.stats_for_queue("", now)
    }

    pub fn stats_for_queue(&self, queue: &str, now: i64) -> DlqStats {
        let mut out = empty_dlq_stats(queue);
        out.total = self.entries.len();
        if !queue.is_empty() {
            out.by_queue.insert(queue.to_string(), self.entries.len());
        }
        for e in &self.entries {
            *out.by_reason.entry(e.reason.as_str().to_string()).or_insert(0) += 1;
            if e.next_retry_at.is_some_and(|t| t <= now)
                && e.retry_count < self.config.max_auto_retries
            {
                out.pending_retry += 1;
            }
            if matches!(e.expires_at, Some(exp) if now >= exp) {
                out.expired += 1;
            }
            out.oldest_entry = Some(out.oldest_entry.map_or(e.entered_at, |o| o.min(e.entered_at)));
            out.newest_entry = Some(out.newest_entry.map_or(e.entered_at, |n| n.max(e.entered_at)));
        }
        out
    }

    /// Pop all entries whose `next_retry_at <= now` for automatic DLQ retry.
    pub fn take_due_auto_retries(&mut self, now: i64) -> Vec<DlqEntry> {
        if !self.config.auto_retry {
            return Vec::new();
        }
        let mut due = Vec::new();
        let mut kept = VecDeque::with_capacity(self.entries.len());
        for mut e in self.entries.drain(..) {
            if e.retry_count < self.config.max_auto_retries
                && matches!(e.next_retry_at, Some(t) if t <= now)
            {
                e.retry_count += 1;
                e.last_retry_at = Some(now);
                let mult = 1i64 << e.retry_count.saturating_sub(1).min(30);
                e.next_retry_at = if e.retry_count < self.config.max_auto_retries {
                    Some(now.saturating_add(self.config.auto_retry_interval.saturating_mul(mult)))
                } else {
                    None
                };
                due.push(e);
            } else {
                kept.push_back(e);
            }
        }
        self.entries = kept;
        self.rebuild_index();
        due
    }

    /// Purge entries past `expires_at <= now`. Returns purged job IDs.
    pub fn purge_expired(&mut self, now: i64) -> Vec<CompactJobId> {
        let mut purged = Vec::new();
        let mut kept = VecDeque::with_capacity(self.entries.len());
        for e in self.entries.drain(..) {
            if matches!(e.expires_at, Some(exp) if now >= exp) {
                purged.push(e.job.id);
            } else {
                kept.push_back(e);
            }
        }
        self.entries = kept;
        if !purged.is_empty() {
            self.rebuild_index();
        }
        purged
    }

    pub fn take_matching(&mut self, filter: Option<&DlqFilter>, limit: Option<usize>, now: i64) -> Vec<DlqEntry> {
        let mut taken = Vec::new();
        let mut kept = VecDeque::with_capacity(self.entries.len());
        let cap = limit.unwrap_or(usize::MAX);
        for e in self.entries.drain(..) {
            if taken.len() < cap && matches_filter(&e, filter, now) {
                taken.push(e);
            } else {
                kept.push_back(e);
            }
        }
        self.entries = kept;
        if !taken.is_empty() {
            self.rebuild_index();
        }
        taken
    }

    pub fn iter(&self) -> impl Iterator<Item = &DlqEntry> {
        self.entries.iter()
    }

    fn rebuild_index(&mut self) {
        self.by_id.clear();
        for (i, e) in self.entries.iter().enumerate() {
            self.by_id.insert(e.job.id.clone(), i);
        }
    }
}

fn matches_filter(entry: &DlqEntry, filter: Option<&DlqFilter>, now: i64) -> bool {
    let Some(f) = filter else { return true };
    if f.reason.is_some_and(|r| entry.reason != r) {
        return false;
    }
    if f.older_than.is_some_and(|o| entry.entered_at >= o) {
        return false;
    }
    if f.newer_than.is_some_and(|n| entry.entered_at <= n) {
        return false;
    }
    if f.retriable.is_some_and(|ret| entry.next_retry_at.is_some() != ret) {
        return false;
    }
    if f.expired.is_some_and(|exp| matches!(entry.expires_at, Some(e) if now >= e) != exp) {
        return false;
    }
    true
}

/// Create a `DlqEntry` with default attempt record.
pub fn build_dlq_entry(
    job: crate::types::Job,
    reason: FailureReason,
    error: Option<String>,
    now: i64,
    attempts: Vec<crate::types::AttemptRecord>,
) -> DlqEntry {
    DlqEntry {
        job,
        entered_at: now,
        reason,
        error,
        attempts,
        retry_count: 0,
        last_retry_at: None,
        next_retry_at: None,
        expires_at: None,
    }
}
