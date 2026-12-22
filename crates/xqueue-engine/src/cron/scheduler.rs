//! In-memory crash-safe `CronScheduler` registry and due-run coordinator.

use crate::cron::next_run::{
    compute_initial_cron_run, compute_next_cron_run, compute_next_cron_run_after,
};
use crate::cron::parser::CronParser;
use ahash::AHashMap;
use chrono_tz::Tz;
use parking_lot::RwLock;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CronJob, now_ms};

#[derive(Debug, Clone)]
pub struct StoredCron {
    pub cron: CronJob,
    pub last_fired_at: Option<i64>,
    pub persist_backoff_until: i64,
}

/// In-memory Cron registry & due-run coordinator.
pub struct CronScheduler {
    crons: RwLock<AHashMap<String, StoredCron>>,
}

impl Default for CronScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl CronScheduler {
    pub fn new() -> Self {
        Self {
            crons: RwLock::new(AHashMap::new()),
        }
    }

    pub fn upsert(&self, mut cron: CronJob, immediately: bool) -> XResult<(CronJob, bool)> {
        if cron.name.is_empty() {
            return Err(XQueueError::validation("Cron name cannot be empty"));
        }
        if cron.schedule.is_none() && cron.repeat_every.is_none() {
            return Err(XQueueError::validation(
                "Cron requires either schedule or repeatEvery",
            ));
        }
        if let Some(ref sched) = cron.schedule {
            CronParser::parse(sched)?;
        }
        if let Some(every) = cron.repeat_every
            && every <= 0
        {
            return Err(XQueueError::validation(
                "repeatEvery must be a positive safe integer",
            ));
        }
        if let (Some(sd), Some(ed)) = (cron.start_date, cron.end_date)
            && sd > ed
        {
            return Err(XQueueError::validation("startDate cannot exceed endDate"));
        }
        if let Some(ref tz) = cron.timezone
            && !tz.is_empty()
            && tz.parse::<Tz>().is_err()
        {
            return Err(XQueueError::validation(format!("Invalid timezone '{tz}'")));
        }
        if cron.max_limit == Some(0) {
            cron.max_limit = None;
        }
        let now = now_ms();
        let mut map = self.crons.write();
        let is_new = !map.contains_key(&cron.name);
        if let Some(existing) = map.get(&cron.name) {
            cron.executions = existing.cron.executions;
        }
        cron.next_run = compute_initial_cron_run(&cron, now, immediately, is_new)?;
        let should_fire_now = is_new
            && immediately
            && cron.next_run != 0
            && cron.start_date.is_none_or(|sd| sd <= now);
        map.insert(
            cron.name.clone(),
            StoredCron {
                cron: cron.clone(),
                last_fired_at: None,
                persist_backoff_until: 0,
            },
        );
        Ok((cron, should_fire_now))
    }

    pub fn load_restored(&self, mut cron: CronJob, now: i64) -> CronJob {
        if cron.next_run > 0
            && (cron.skip_missed_on_restart || cron.skip_if_no_worker)
            && cron.next_run < now
            && let Ok(recomputed) = compute_next_cron_run(&cron, now)
        {
            cron.next_run = recomputed;
        }
        self.crons.write().insert(
            cron.name.clone(),
            StoredCron {
                cron: cron.clone(),
                last_fired_at: None,
                persist_backoff_until: 0,
            },
        );
        cron
    }

    pub fn get(&self, name: &str) -> Option<CronJob> {
        self.crons.read().get(name).map(|s| s.cron.clone())
    }

    pub fn delete(&self, name: &str) -> bool {
        self.crons.write().remove(name).is_some()
    }

    pub fn list(&self) -> Vec<CronJob> {
        self.crons
            .read()
            .values()
            .map(|s| s.cron.clone())
            .collect()
    }

    pub fn len(&self) -> usize {
        self.crons.read().len()
    }

    pub fn pending_count(&self) -> usize {
        self.crons
            .read()
            .values()
            .filter(|s| {
                s.cron.next_run > 0
                    && s.cron
                        .max_limit
                        .is_none_or(|lim| s.cron.executions < lim)
            })
            .count()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Collect crons due at `now`, respecting `persist_backoff_until` and returning clones for execution.
    pub fn due_crons(&self, now: i64) -> Vec<StoredCron> {
        self.crons
            .read()
            .values()
            .filter(|s| {
                s.cron.next_run > 0
                    && s.cron.next_run <= now
                    && s.persist_backoff_until <= now
                    && s.cron.start_date.is_none_or(|sd| now >= sd)
                    && s.cron
                        .end_date
                        .is_none_or(|ed| now <= ed && s.cron.next_run <= ed)
            })
            .cloned()
            .collect()
    }

    /// Update cron after firing or skipping; removes cron if `maxLimit` reached.
    /// Returns `(updated_cron_if_retained, exhausted_removed)`.
    pub fn record_tick(
        &self,
        name: &str,
        incremented: bool,
        now: i64,
    ) -> XResult<(Option<CronJob>, bool)> {
        let mut map = self.crons.write();
        let Some(entry) = map.get_mut(name) else {
            return Ok((None, false));
        };
        let scheduled_run = entry.cron.next_run;
        if incremented {
            entry.cron.executions += 1;
            entry.last_fired_at = Some(now);
        }
        if let Some(limit) = entry.cron.max_limit
            && entry.cron.executions >= limit
        {
            map.remove(name);
            return Ok((None, true));
        }
        entry.cron.next_run = compute_next_cron_run_after(&entry.cron, now, scheduled_run)?;
        Ok((Some(entry.cron.clone()), false))
    }

    pub fn set_persist_backoff(&self, name: &str, until_ms: i64) {
        if let Some(entry) = self.crons.write().get_mut(name) {
            entry.persist_backoff_until = until_ms;
        }
    }
}
