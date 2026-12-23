//! Background tick loops: delayed promotion & timeout enforcement, cron firing, and stall/lease sweeps.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::helpers::build_cron_job_input;
use xqueue_core::{CompactJobId, now_ms};

impl ShardedMemoryEngine {
    /// Background fast tick: wake waiters on due delayed jobs & enforce active job timeout deadlines.
    pub async fn tick_timeouts_and_delayed(&self) {
        let now = now_ms();
        // 1. Promote due delayed jobs & wake parked waiters
        let mut to_notify: Vec<(String, usize)> = Vec::new();
        for shard_lock in &self.shards {
            let mut shard = shard_lock.write();
            for (qname, q) in &mut shard.queues {
                if !q.paused {
                    let promoted = q.promote_due(now);
                    if promoted > 0 {
                        to_notify.push((qname.clone(), promoted));
                    }
                }
            }
        }
        for (qname, count) in to_notify {
            self.waiters.notify(&qname, count);
        }

        // 2. Active job timeout deadline sweep
        let mut timed_out: Vec<(CompactJobId, Option<String>)> = Vec::new();
        for proc_lock in &self.processing_shards {
            let pshard = proc_lock.read();
            for (id, entry) in &pshard.active {
                if entry.record.is_timed_out(now) {
                    timed_out.push((id.clone(), entry.lock.as_ref().map(|l| l.token.clone())));
                }
            }
        }
        for (id, token) in timed_out {
            let _ = self
                .fail_internal(
                    &id,
                    Some("Job timed out".to_string()),
                    token.as_deref(),
                    false,
                    None,
                    None,
                    None,
                    xqueue_core::FailureReason::Timeout,
                    true,
                )
                .await;
        }
    }

    /// Background cron tick: fire due crons with `skipIfNoWorker`, `preventOverlap`, and persist-before-push.
    pub async fn tick_crons(&self) {
        if self.is_draining() {
            return;
        }
        let now = now_ms();
        let due = self.crons.due_crons(now);
        for stored in due {
            let cron = stored.cron;
            if cron.skip_if_no_worker && !self.workers.has_active_worker_for_queue(&cron.queue) {
                if let Ok((Some(updated), _)) = self.crons.record_tick(&cron.name, false, now) {
                    let _ = self.persistence.save_cron(&updated);
                }
                continue;
            }
            // Overlap guard: 80% of actual expression interval (`cron/execution.ts:227-237`)
            if cron.prevent_overlap
                && let Some(last) = stored.last_fired_at
                && now >= last
            {
                let mut interval = cron.repeat_every.unwrap_or(60_000);
                if cron.repeat_every.is_none()
                    && let Some(ref sched) = cron.schedule
                    && let Ok(next_after_last) =
                        crate::cron::CronParser::next_run(sched, last, cron.timezone.as_deref())
                    && next_after_last > last
                {
                    interval = next_after_last - last;
                }
                if now.saturating_sub(last) < (interval * 4 / 5) {
                    if let Ok((Some(updated), _)) = self.crons.record_tick(&cron.name, false, now) {
                        let _ = self.persistence.save_cron(&updated);
                    }
                    continue;
                }
            }

            // Persist-before-push: update executions/nextRun before pushing job
            let (updated_opt, removed) = match self.crons.record_tick(&cron.name, true, now) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let persist_res = if removed {
                self.persistence.delete_cron(&cron.name)
            } else if let Some(ref updated) = updated_opt {
                self.persistence.save_cron(updated)
            } else {
                Ok(())
            };
            if persist_res.is_err() {
                self.crons.set_persist_backoff(&cron.name, now + 1000);
                continue;
            }

            let inp = build_cron_job_input(&cron);
            let _ = self.push_impl(&cron.queue, inp).await;
        }
    }

    /// Two-phase stall detection & expired lease reclamation.
    pub async fn tick_stall_and_locks(&self) {
        let now = now_ms();
        let mut reclaim_ids: Vec<(CompactJobId, String, Option<String>, bool)> = Vec::new();

        for proc_lock in &self.processing_shards {
            let pshard = proc_lock.write();
            let mut candidates_to_check = Vec::new();
            for (id, entry) in &pshard.active {
                // 1. Expired lease lock -> immediate reclamation!
                if let Some(ref lock) = entry.lock
                    && !lock.is_from_earlier_generation(entry.record.started_at())
                    && now >= lock.expires_at
                {
                    reclaim_ids.push((
                        id.clone(),
                        entry.queue_name.clone().into_string(),
                        Some(lock.token.clone()),
                        false,
                    ));
                    continue;
                }
                // 2. Two-phase heartbeat stall check
                let last_hb = entry
                    .record
                    .extras
                    .as_deref()
                    .map(|e| e.last_heartbeat)
                    .unwrap_or(entry.record.created_at);
                let started = entry.record.started_at().unwrap_or(entry.record.created_at);
                candidates_to_check.push((
                    id.clone(),
                    entry.queue_name.clone().into_string(),
                    started,
                    last_hb,
                    entry.record.extras.as_deref().and_then(|e| e.stall_timeout),
                    entry.lock.as_ref().map(|l| l.token.clone()),
                ));
            }
            drop(pshard);

            for (id, qname, started, last_hb, job_stall_to, tok) in candidates_to_check {
                let sc = {
                    let sidx = self.queue_shard_idx(&qname);
                    self.shards[sidx]
                        .read()
                        .queues
                        .get(&qname)
                        .map(|q| q.stall_config.clone())
                        .unwrap_or_default()
                };
                if !sc.enabled {
                    continue;
                }
                let interval = job_stall_to.unwrap_or(sc.stall_interval);
                if interval <= 0 || now.saturating_sub(started) < sc.grace_period {
                    continue;
                }
                let stalled_now = now.saturating_sub(last_hb) >= interval;
                let mut pshard = proc_lock.write();
                if stalled_now {
                    if pshard.stalled_candidates.contains_key(&id) {
                        pshard.stalled_candidates.remove(&id);
                        reclaim_ids.push((id, qname, tok, true));
                    } else {
                        pshard.stalled_candidates.insert(id, now);
                    }
                } else {
                    pshard.stalled_candidates.remove(&id);
                }
            }
        }

        for (id, qname, token, _is_stall) in reclaim_ids {
            self.reclaim_stalled_or_expired_job(&id, &qname, token.as_deref(), now)
                .await;
        }
    }
}
