//! Zero-`Box<JobExtras>` inline lifecycle transitions (`PUSH -> PULL -> ACK`)
//! and lazy timeline materialization for `JobRecord`.

use super::inline_buf::CompactStr;
use super::record::{JobFlags, JobRecord, UNLINKED};
use crate::id::SymbolInterner;
use crate::types::{JobState, JobTimelineEntry, MAX_TIMELINE_ENTRIES};
use std::borrow::Cow;

impl JobRecord {
    #[inline]
    pub fn set_started_at(&mut self, ts: Option<i64>) {
        match ts {
            None => {
                self.started_delta_ms = UNLINKED;
                if let Some(ex) = self.extras.as_mut() {
                    ex.started_at = None;
                }
            }
            Some(t) => {
                let d = t.wrapping_sub(self.created_at);
                if t >= self.created_at && d >= 0 && d < UNLINKED as i64 {
                    self.started_delta_ms = d as u32;
                    if let Some(ex) = self.extras.as_mut() {
                        ex.started_at = None;
                    }
                } else {
                    self.started_delta_ms = UNLINKED;
                    self.extras_mut().started_at = Some(t);
                }
            }
        }
    }

    #[inline]
    pub fn set_completed_at(&mut self, ts: Option<i64>) {
        match ts {
            None => {
                self.completed_delta_ms = UNLINKED;
                if let Some(ex) = self.extras.as_mut() {
                    ex.completed_at = None;
                }
            }
            Some(t) => {
                let d = t.wrapping_sub(self.created_at);
                if t >= self.created_at && d >= 0 && d < UNLINKED as i64 {
                    self.completed_delta_ms = d as u32;
                    if let Some(ex) = self.extras.as_mut() {
                        ex.completed_at = None;
                    }
                } else {
                    self.completed_delta_ms = UNLINKED;
                    self.extras_mut().completed_at = Some(t);
                }
            }
        }
    }

    #[inline]
    pub fn set_last_heartbeat(&mut self, ts: i64) {
        let d = ts.wrapping_sub(self.created_at);
        if ts >= self.created_at && d >= 0 && d < UNLINKED as i64 {
            self.heartbeat_delta_ms = d as u32;
            if let Some(ex) = self.extras.as_mut() {
                ex.last_heartbeat = ts;
            }
        } else {
            self.heartbeat_delta_ms = UNLINKED;
            self.extras_mut().last_heartbeat = ts;
        }
    }

    #[inline]
    pub fn inc_attempts_started(&mut self) {
        if self.attempts_started < u16::MAX - 1 {
            self.attempts_started += 1;
        } else {
            let next = self.attempts_started_u32().saturating_add(1);
            self.attempts_started = u16::MAX;
            self.extras_mut().attempts_started = next;
        }
    }

    #[inline]
    pub fn reset_attempts_started(&mut self) {
        self.attempts_started = 0;
        if let Some(ex) = self.extras.as_mut() {
            ex.attempts_started = 0;
        }
    }

    #[inline]
    pub fn resolved_processed_by(&self, interner: &SymbolInterner) -> Option<CompactStr> {
        if self.processed_by_sym != UNLINKED {
            interner
                .resolve(self.processed_by_sym)
                .map(CompactStr::from)
        } else {
            self.extras.as_deref().and_then(|e| e.processed_by.clone())
        }
    }

    /// True when timeline entries should be synthesized inline from `(started_at, completed_at)`
    /// rather than reading `extras.timeline` (avoids `Box<JobExtras>` on plain `PULL` + `ACK`
    /// and remains accurate even if `extras` is allocated mid-flight for progress/checkpoint!).
    #[inline]
    pub fn uses_inline_timeline(&self) -> bool {
        !self.flags.has(JobFlags::HAS_EXPLICIT_TIMELINE)
    }

    /// Materialize inline `(active, completed)` timeline entries for cold `to_job_view`.
    pub(crate) fn synthesize_inline_timeline(
        &self,
        worker: Option<&CompactStr>,
    ) -> Vec<JobTimelineEntry> {
        let mut tl = Vec::with_capacity(2);
        if let Some(st) = self.started_at() {
            tl.push(JobTimelineEntry {
                state: Cow::Borrowed("active"),
                timestamp: st,
                attempt: Some(1),
                worker: worker.cloned(),
                error: None,
            });
        }
        if let Some(ct) = self.completed_at() {
            tl.push(JobTimelineEntry {
                state: Cow::Borrowed("completed"),
                timestamp: ct,
                attempt: Some(1),
                worker: worker.cloned(),
                error: None,
            });
        }
        tl
    }

    /// Flush any implicit inline timeline entries into `extras.timeline` and mark explicit mode.
    pub fn materialize_timeline(&mut self, interner: &SymbolInterner) {
        if self.flags.has(JobFlags::HAS_EXPLICIT_TIMELINE) {
            return;
        }
        let started = self.started_at();
        let completed = self.completed_at();
        let worker = self.resolved_processed_by(interner);
        self.flags.set(JobFlags::HAS_EXPLICIT_TIMELINE, true);
        if started.is_none() && completed.is_none() {
            return;
        }
        let tl = &mut self.extras_mut().timeline;
        if let Some(st) = started {
            tl.push(JobTimelineEntry {
                state: Cow::Borrowed("active"),
                timestamp: st,
                attempt: Some(1),
                worker: worker.clone(),
                error: None,
            });
        }
        if let Some(ct) = completed {
            tl.push(JobTimelineEntry {
                state: Cow::Borrowed("completed"),
                timestamp: ct,
                attempt: Some(1),
                worker,
                error: None,
            });
        }
    }

    /// Transition a claimed job into `Active`, staying 100% inline (zero `Box<JobExtras>`!)
    /// for plain first-attempt jobs and preserving exact timeline semantics on retries/rich jobs.
    #[inline]
    pub fn mark_pulled_inline(
        &mut self,
        now: i64,
        worker_sym: Option<u32>,
        interner: &SymbolInterner,
    ) {
        self.state = JobState::Active;
        if self.uses_inline_timeline() && self.attempts == 0 && self.attempts_started == 0 {
            self.set_started_at(Some(now));
            self.set_last_heartbeat(now);
            self.attempts_started = 1;
            if let Some(sym) = worker_sym {
                self.processed_by_sym = sym;
                if let Some(ex) = self.extras.as_mut() {
                    ex.processed_by = None;
                }
            }
            return;
        }
        self.materialize_timeline(interner);
        self.set_started_at(Some(now));
        self.set_last_heartbeat(now);
        self.inc_attempts_started();
        if let Some(sym) = worker_sym {
            self.processed_by_sym = sym;
            if let Some(ex) = self.extras.as_mut() {
                ex.processed_by = None;
            }
        }
        let worker = self.resolved_processed_by(interner);
        let attempt = Some(self.attempts as u32 + 1);
        let tl = &mut self.extras_mut().timeline;
        if tl.len() >= MAX_TIMELINE_ENTRIES {
            tl.remove(0);
        }
        tl.push(JobTimelineEntry {
            state: Cow::Borrowed("active"),
            timestamp: now,
            attempt,
            worker,
            error: None,
        });
    }

    /// Transition an active job into `Completed`, staying 100% inline (zero `Box<JobExtras>`!)
    /// for plain first-attempt jobs while preserving exact timeline on retries/rich jobs.
    #[inline]
    pub fn mark_completed_inline(&mut self, now: i64, interner: &SymbolInterner) {
        self.state = JobState::Completed;
        if let Some(ex) = self.extras.as_mut() {
            ex.checkpoint_result_msgpack = None;
        }
        if self.uses_inline_timeline() && self.attempts == 0 && self.attempts_started == 1 {
            self.set_completed_at(Some(now));
            return;
        }
        self.materialize_timeline(interner);
        self.set_completed_at(Some(now));
        let worker = self.resolved_processed_by(interner);
        let attempt = Some(self.attempts as u32 + 1);
        let tl = &mut self.extras_mut().timeline;
        if tl.len() >= MAX_TIMELINE_ENTRIES {
            tl.remove(0);
        }
        tl.push(JobTimelineEntry {
            state: Cow::Borrowed("completed"),
            timestamp: now,
            attempt,
            worker,
            error: None,
        });
    }

    /// Undo `mark_pulled_inline` when a claimed batch must be rolled back (e.g. `FrameTooLarge`).
    pub fn revert_pulled_inline(&mut self, now: i64, ungrouped: bool) {
        self.state = if self.run_at > now {
            JobState::Delayed
        } else if self.priority > 0.0 && ungrouped {
            JobState::Prioritized
        } else {
            JobState::Waiting
        };
        self.set_started_at(None);
        self.processed_by_sym = UNLINKED;
        if self.uses_inline_timeline() && self.attempts == 0 && self.attempts_started == 1 {
            self.attempts_started = 0;
            return;
        }
        if self.attempts_started > 0 && self.attempts_started < u16::MAX {
            self.attempts_started -= 1;
        } else if let Some(ex) = self.extras.as_mut() {
            ex.attempts_started = ex.attempts_started.saturating_sub(1);
        }
        if let Some(ex) = self.extras.as_mut()
            && ex.timeline.last().is_some_and(|e| e.state == "active" && e.timestamp == now)
        {
            ex.timeline.pop();
        }
    }
}
