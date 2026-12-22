use crate::id::{CompactJobId, GroupSym};
use crate::types::{GroupMetaOptions, GroupRateLimit};
use ahash::{AHashMap, AHashSet};

/// Fixed-window state for a single group's weighted rate limit.
#[derive(Debug, Clone, Default)]
pub(super) struct GroupRateWindow {
    pub(super) started_at: Option<i64>,
    pub(super) used: u64,
}

/// Stored configuration and active state for one group inside a queue.
#[derive(Debug, Clone, Default)]
pub struct GroupLimitState {
    pub rate_limit: Option<GroupRateLimit>,
    pub concurrency: Option<usize>,
    pub concurrency_expires_at: Option<i64>,
    pub last_worker_concurrency: Option<usize>,
    pub paused: bool,
    pub manual_rate_limit_until: Option<i64>,
    pub(super) window: GroupRateWindow,
    pub(super) holders: AHashSet<CompactJobId>,
}

/// Manages per-group rate limits, concurrency, pause, manual deadlines, and active holders.
#[derive(Debug, Clone, Default)]
pub struct GroupLimiterManager {
    pub(super) groups: AHashMap<GroupSym, GroupLimitState>,
}

impl GroupLimiterManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn has_state(&self, group: GroupSym) -> bool {
        self.groups.contains_key(&group)
    }

    pub fn all_groups(&self) -> Vec<GroupSym> {
        self.groups.keys().copied().collect()
    }

    pub fn set_rate_limit(&mut self, group: GroupSym, max: u64, duration: i64) {
        let entry = self.groups.entry(group).or_default();
        entry.rate_limit = Some(GroupRateLimit { max, duration });
    }

    pub fn get_rate_limit(&self, group: GroupSym) -> Option<GroupRateLimit> {
        self.groups.get(&group).and_then(|g| g.rate_limit.clone())
    }

    pub fn remove_rate_limit(&mut self, group: GroupSym) -> bool {
        if let Some(g) = self.groups.get_mut(&group) {
            let had = g.rate_limit.take().is_some();
            self.gc_if_idle(group);
            had
        } else {
            false
        }
    }

    pub fn set_concurrency(
        &mut self,
        group: GroupSym,
        concurrency: usize,
        ttl_seconds: Option<f64>,
        now: i64,
    ) {
        let entry = self.groups.entry(group).or_default();
        entry.concurrency = Some(concurrency);
        entry.concurrency_expires_at = ttl_seconds
            .filter(|t| t.is_finite() && *t > 0.0)
            .map(|s| now.saturating_add((s * 1000.0).floor() as i64));
    }

    pub fn get_concurrency(&mut self, group: GroupSym, now: i64) -> Option<usize> {
        self.expire_group_concurrency(group, now);
        self.groups.get(&group).and_then(|g| g.concurrency)
    }

    pub fn remove_concurrency(&mut self, group: GroupSym) -> bool {
        if let Some(g) = self.groups.get_mut(&group) {
            let had = g.concurrency.take().is_some();
            g.concurrency_expires_at = None;
            self.gc_if_idle(group);
            had
        } else {
            false
        }
    }

    pub fn get_meta(&mut self, group: GroupSym, now: i64) -> Option<GroupMetaOptions> {
        self.expire_group_concurrency(group, now);
        let g = self.groups.get(&group)?;
        if g.concurrency.is_none() && g.rate_limit.is_none() {
            return None;
        }
        Some(GroupMetaOptions {
            concurrency: g.concurrency,
            limit: g.rate_limit.clone(),
        })
    }

    pub fn remove_meta(&mut self, group: GroupSym) -> bool {
        if let Some(g) = self.groups.get_mut(&group) {
            let had = g.concurrency.take().is_some() || g.rate_limit.take().is_some();
            g.concurrency_expires_at = None;
            self.gc_if_idle(group);
            had
        } else {
            false
        }
    }

    pub fn pause_group(&mut self, group: GroupSym) -> bool {
        let entry = self.groups.entry(group).or_default();
        if entry.paused {
            false
        } else {
            entry.paused = true;
            true
        }
    }

    pub fn resume_group(&mut self, group: GroupSym) -> bool {
        if let Some(g) = self.groups.get_mut(&group)
            && g.paused
        {
            g.paused = false;
            self.gc_if_idle(group);
            return true;
        }
        false
    }

    #[inline]
    pub fn is_paused(&self, group: GroupSym) -> bool {
        self.groups.get(&group).map(|g| g.paused).unwrap_or(false)
    }

    pub fn rate_limit_group(&mut self, group: GroupSym, duration_ms: i64, now: i64) {
        let entry = self.groups.entry(group).or_default();
        entry.manual_rate_limit_until = Some(now.saturating_add(duration_ms.max(0)));
    }

    pub fn manual_rate_limit_until(&mut self, group: GroupSym, now: i64) -> Option<i64> {
        let g = self.groups.get_mut(&group)?;
        match g.manual_rate_limit_until {
            Some(until) if until > now => Some(until),
            Some(_) => {
                g.manual_rate_limit_until = None;
                None
            }
            None => None,
        }
    }

    pub fn delete_group(&mut self, group: GroupSym) {
        self.groups.remove(&group);
    }

    pub fn clear(&mut self) {
        self.groups.clear();
    }

    pub(super) fn gc_if_idle(&mut self, group: GroupSym) {
        let idle = self
            .groups
            .get(&group)
            .map(|g| {
                !g.paused
                    && g.rate_limit.is_none()
                    && g.concurrency.is_none()
                    && g.manual_rate_limit_until.is_none()
                    && g.holders.is_empty()
                    && g.window.used == 0
            })
            .unwrap_or(false);
        if idle {
            self.groups.remove(&group);
        }
    }
}
