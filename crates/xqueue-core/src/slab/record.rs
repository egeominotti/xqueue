pub use super::extras::JobExtras;
use super::inline_buf::CompactBytes;
use crate::id::{CompactJobId, GroupSym, NameId, QueueId, TagId};
use crate::types::{JobState, JobTimelineEntry, KeepJobsPolicy, MAX_TIMELINE_ENTRIES};

/// Bit-packed boolean flags on `JobRecord` (4 bytes instead of 16+ JS slots).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct JobFlags(pub u32);

impl JobFlags {
    pub const LIFO: u32 = 1 << 0;
    pub const REMOVE_ON_COMPLETE: u32 = 1 << 1;
    pub const REMOVE_ON_FAIL: u32 = 1 << 2;
    pub const DURABLE: u32 = 1 << 3;
    pub const FAIL_PARENT_ON_FAILURE: u32 = 1 << 4;
    pub const REMOVE_DEP_ON_FAILURE: u32 = 1 << 5;
    pub const CONTINUE_PARENT_ON_FAILURE: u32 = 1 << 6;
    pub const IGNORE_DEP_ON_FAILURE: u32 = 1 << 7;
    pub const DEDUP_EXTEND: u32 = 1 << 8;
    pub const DEDUP_REPLACE: u32 = 1 << 9;
    pub const DEDUP_KEEP_LAST_IF_ACTIVE: u32 = 1 << 10;
    pub const DEDUP_RESCHEDULE: u32 = 1 << 11;
    pub const MANUALLY_PARKED: u32 = 1 << 12;
    pub const HAS_EXPLICIT_TIMELINE: u32 = 1 << 13;

    #[inline]
    pub const fn has(self, mask: u32) -> bool {
        (self.0 & mask) != 0
    }

    #[inline]
    pub fn set(&mut self, mask: u32, val: bool) {
        if val {
            self.0 |= mask;
        } else {
            self.0 &= !mask;
        }
    }
}

/// Sentinel index meaning "not linked / not present in heap or temporal list".
pub const UNLINKED: u32 = u32::MAX;

/// Flat, cache-aligned hot job record (144 bytes inline, zero `Box<JobExtras>` across
/// normal `PUSH -> PULL -> ACK` lifecycle, payload <= 22B zero-alloc!).
#[derive(Debug, Clone)]
pub struct JobRecord {
    pub id: CompactJobId,
    pub data_msgpack: CompactBytes,
    pub priority: f64,
    pub created_at: i64,
    pub run_at: i64,
    pub queue: QueueId,
    pub name: NameId,
    pub group_sym: u32,        // UNLINKED = ungrouped
    pub processed_by_sym: u32, // UNLINKED = none or in extras
    pub flags: JobFlags,
    pub backoff_ms: u32,
    pub started_delta_ms: u32,   // UNLINKED = none or in extras; else created_at + delta
    pub completed_delta_ms: u32, // UNLINKED = none or in extras; else created_at + delta
    pub heartbeat_delta_ms: u32, // UNLINKED = in extras; else created_at + delta
    pub heap_pos: u32,           // position in ready or group heap (UNLINKED if absent)
    pub delayed_pos: u32,        // position in delayed heap (UNLINKED if absent)
    pub prev_temporal: u32,      // intrusive O(1) temporal list prev slot index
    pub next_temporal: u32,      // intrusive O(1) temporal list next slot index
    pub attempts: u16,
    pub max_attempts: u16,
    pub stall_count: u16,
    pub attempts_started: u16,   // u16::MAX = check extras.attempts_started
    pub progress: u8,
    pub state: JobState,
    pub extras: Option<Box<JobExtras>>,
}

impl JobRecord {
    #[inline]
    pub fn extras_mut(&mut self) -> &mut JobExtras {
        let created = self.created_at;
        self.extras
            .get_or_insert_with(|| Box::new(JobExtras::new(created)))
    }

    #[inline]
    pub fn max_attempts_u32(&self) -> u32 {
        self.extras
            .as_deref()
            .and_then(|e| e.max_attempts_overflow)
            .unwrap_or(self.max_attempts as u32)
    }

    #[inline]
    pub fn backoff_f64(&self) -> f64 {
        self.extras
            .as_deref()
            .and_then(|e| e.backoff_overflow)
            .unwrap_or(self.backoff_ms as f64)
    }

    pub fn set_backoff(&mut self, val: f64) {
        let clamped = if val.is_finite() && val >= 0.0 {
            val
        } else {
            0.0
        };
        if clamped > u32::MAX as f64 || clamped.fract() != 0.0 {
            self.backoff_ms = clamped.min(u32::MAX as f64) as u32;
            self.extras_mut().backoff_overflow = Some(clamped);
        } else {
            self.backoff_ms = clamped as u32;
            if let Some(ex) = self.extras.as_mut() {
                ex.backoff_overflow = None;
            }
        }
    }

    #[inline]
    pub fn remove_on_complete_policy(&self) -> KeepJobsPolicy {
        self.extras
            .as_deref()
            .and_then(|e| e.remove_on_complete_policy.clone())
            .unwrap_or_else(|| KeepJobsPolicy::Bool(self.flags.has(JobFlags::REMOVE_ON_COMPLETE)))
    }

    #[inline]
    pub fn remove_on_fail_policy(&self) -> KeepJobsPolicy {
        self.extras
            .as_deref()
            .and_then(|e| e.remove_on_fail_policy.clone())
            .unwrap_or_else(|| KeepJobsPolicy::Bool(self.flags.has(JobFlags::REMOVE_ON_FAIL)))
    }

    #[inline]
    pub fn weight(&self) -> u64 {
        self.extras.as_deref().map(|e| e.weight).unwrap_or(1)
    }

    #[inline]
    pub fn is_ready(&self, now: i64) -> bool {
        self.run_at <= now
    }

    #[inline]
    pub fn is_ttl_expired(&self, now: i64) -> bool {
        match self.extras.as_deref().and_then(|e| e.ttl) {
            Some(ttl) if ttl > 0 => now > self.created_at.saturating_add(ttl),
            _ => false,
        }
    }

    #[inline]
    pub fn started_at(&self) -> Option<i64> {
        if self.started_delta_ms != UNLINKED {
            Some(self.created_at.saturating_add(self.started_delta_ms as i64))
        } else {
            self.extras.as_deref().and_then(|e| e.started_at)
        }
    }

    #[inline]
    pub fn completed_at(&self) -> Option<i64> {
        if self.completed_delta_ms != UNLINKED {
            Some(self.created_at.saturating_add(self.completed_delta_ms as i64))
        } else {
            self.extras.as_deref().and_then(|e| e.completed_at)
        }
    }

    #[inline]
    pub fn last_heartbeat(&self) -> i64 {
        if self.heartbeat_delta_ms != UNLINKED {
            self.created_at.saturating_add(self.heartbeat_delta_ms as i64)
        } else {
            self.extras
                .as_deref()
                .map(|e| e.last_heartbeat)
                .unwrap_or(self.created_at)
        }
    }

    #[inline]
    pub fn attempts_started_u32(&self) -> u32 {
        if self.attempts_started != u16::MAX {
            self.attempts_started as u32
        } else {
            self.extras
                .as_deref()
                .map(|e| e.attempts_started)
                .unwrap_or(u16::MAX as u32)
        }
    }

    #[inline]
    pub fn timeout(&self) -> Option<i64> {
        self.extras.as_deref().and_then(|e| e.timeout)
    }

    #[inline]
    pub fn processing_deadline(&self) -> Option<i64> {
        let started = self.started_at()?;
        let timeout = self.timeout()?;
        if timeout <= 0 {
            return None;
        }
        Some(started.saturating_add(timeout))
    }

    #[inline]
    pub fn is_timed_out(&self, now: i64) -> bool {
        matches!(self.processing_deadline(), Some(deadline) if now >= deadline)
    }

    #[inline]
    pub fn group_sym_opt(&self) -> Option<GroupSym> {
        if self.group_sym == UNLINKED {
            None
        } else {
            Some(GroupSym(self.group_sym))
        }
    }

    #[inline]
    pub fn tags_slice(&self) -> &[TagId] {
        self.extras
            .as_deref()
            .map(|e| e.tags.as_slice())
            .unwrap_or(&[])
    }

    #[inline]
    pub fn matches_tags(&self, required: &[TagId]) -> bool {
        if required.is_empty() {
            return true;
        }
        let job_tags = self.tags_slice();
        if job_tags.len() < required.len() {
            return false;
        }
        required.iter().all(|req| job_tags.contains(req))
    }

    pub fn push_timeline(&mut self, entry: JobTimelineEntry) {
        self.flags.set(JobFlags::HAS_EXPLICIT_TIMELINE, true);
        let tl = &mut self.extras_mut().timeline;
        if tl.len() >= MAX_TIMELINE_ENTRIES {
            tl.remove(0);
        }
        tl.push(entry);
    }
}
