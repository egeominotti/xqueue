use super::group_limiter::GroupLimiterManager;
use crate::id::{CompactJobId, GroupSym};
use crate::types::GroupRateLimit;

impl GroupLimiterManager {
    pub(super) fn expire_group_concurrency(&mut self, group: GroupSym, now: i64) {
        if let Some(g) = self.groups.get_mut(&group)
            && let Some(exp) = g.concurrency_expires_at
            && now >= exp
        {
            g.concurrency = None;
            g.concurrency_expires_at = None;
        }
    }

    /// Check if group has concurrency capacity under effective limit (stored override > worker default).
    pub fn has_concurrency_slot(
        &mut self,
        group: GroupSym,
        worker_default: Option<usize>,
        now: i64,
    ) -> bool {
        self.expire_group_concurrency(group, now);
        if let Some(wd) = worker_default {
            self.groups.entry(group).or_default().last_worker_concurrency = Some(wd);
        }
        let g = match self.groups.get(&group) {
            Some(g) => g,
            None => return true,
        };
        // Stored per-group override applies when explicitly set, OR when worker default is supplied.
        let eff = match (g.concurrency, worker_default) {
            (Some(c), _) => Some(c),
            (None, Some(w)) => Some(w),
            (None, None) => None,
        };
        match eff {
            Some(cap) => g.holders.len() < cap,
            None => true,
        }
    }

    pub fn acquire_slot(&mut self, group: GroupSym, job_id: CompactJobId) {
        self.groups.entry(group).or_default().holders.insert(job_id);
    }

    pub fn release_slot(&mut self, group: GroupSym, job_id: &CompactJobId) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.holders.remove(job_id);
            self.gc_if_idle(group);
        }
    }

    pub fn active_count(&self, group: GroupSym) -> usize {
        self.groups
            .get(&group)
            .map(|g| g.holders.len())
            .unwrap_or(0)
    }

    pub fn clear_active_holders(&mut self, group: GroupSym) {
        if let Some(g) = self.groups.get_mut(&group) {
            g.holders.clear();
            self.gc_if_idle(group);
        }
    }

    /// Fixed-window weighted rate-limit check matching `groupLimiterManager.ts:66-99`.
    /// Oversize rule: `needed > max` fits iff `used == 0`, then charges `used += needed`.
    pub fn try_acquire_rate(
        &mut self,
        group: GroupSym,
        cost: u64,
        worker_default: Option<&GroupRateLimit>,
        now: i64,
    ) -> Result<(), i64> {
        let eff_limit = self
            .groups
            .get(&group)
            .and_then(|g| g.rate_limit.clone())
            .or_else(|| worker_default.cloned());
        let Some(lim) = eff_limit else {
            return Ok(());
        };
        let entry = self.groups.entry(group).or_default();
        let window_start = match entry.window.started_at {
            Some(s) if now.saturating_sub(s) < lim.duration => s,
            _ => {
                entry.window.started_at = Some(now);
                entry.window.used = 0;
                now
            }
        };
        let needed = cost.max(1);
        let fits = if needed <= lim.max {
            entry.window.used.saturating_add(needed) <= lim.max
        } else {
            entry.window.used == 0
        };
        if fits {
            entry.window.used = entry.window.used.saturating_add(needed);
            Ok(())
        } else {
            Err(window_start.saturating_add(lim.duration))
        }
    }

    pub fn rate_limit_ttl(&mut self, group: GroupSym, now: i64) -> i64 {
        let mut ttl = 0i64;
        if let Some(until) = self.manual_rate_limit_until(group, now) {
            ttl = ttl.max(until - now);
        }
        if let Some(g) = self.groups.get(&group)
            && let Some(ref lim) = g.rate_limit
            && let Some(ws) = g.window.started_at
        {
            let window_end = ws.saturating_add(lim.duration);
            if window_end > now && g.window.used >= lim.max {
                ttl = ttl.max(window_end - now);
            }
        }
        ttl
    }

    pub fn is_rate_limited(&mut self, group: GroupSym, now: i64) -> bool {
        self.rate_limit_ttl(group, now) > 0
    }

    pub fn is_maxed(&mut self, group: GroupSym, now: i64) -> bool {
        self.expire_group_concurrency(group, now);
        let Some(g) = self.groups.get(&group) else {
            return false;
        };
        let eff = g.concurrency.or(g.last_worker_concurrency);
        match eff {
            Some(cap) => g.holders.len() >= cap,
            None => false,
        }
    }
}
