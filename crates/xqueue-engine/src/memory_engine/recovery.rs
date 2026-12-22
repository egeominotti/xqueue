//! 5-phase SQLite startup recovery coordinator and pending job restoration.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::XResult;
use xqueue_core::{CompactJobId, Job, JobLocation, JobRecord, JobState, now_ms};

impl ShardedMemoryEngine {
    /// 5-phase SQLite startup recovery matching bunqueue's `recovery/index.ts` & `flowFailureRecovery.ts`.
    pub fn recover_from_persistence(&self) -> XResult<()> {
        if !self.persistence.is_persistent() {
            return Ok(());
        }
        let now = now_ms();
        let snap = self
            .persistence
            .load_recovery_snapshot(self.config.max_completed_jobs)?;

        // Phase 1: Metadata, dependency completions, queue_state, group_state, completed counts, DLQ
        let dlq_ids = self.recover_phase1_metadata_and_dlq(
            snap.dependency_completions,
            snap.queue_states,
            snap.group_states,
            snap.completed_counts,
            snap.dlq_entries,
            now,
        );

        // Phase 2: Active jobs -> discard preventOverlap cron jobs, else stall/requeue
        let mut recovered_flow_failures = snap.flow_failures;
        self.recover_phase2_active_jobs(
            snap.active_jobs,
            &dlq_ids,
            &mut recovered_flow_failures,
            now,
        );

        // Phase 3: Pending jobs
        for job in snap.pending_jobs {
            if dlq_ids.contains(&job.id) {
                let _ = self.persistence.delete_job(&job.id, None);
                continue;
            }
            self.restore_pending_job(job, now);
        }

        // Phase 4: Completed hot cache + Crons
        {
            let mut comp = self.completed_jobs.write();
            for (cid, qname) in snap.completed_ids {
                let sidx = self.queue_shard_idx(&qname);
                let qid = self.interner.intern_queue(&qname);
                comp.insert(cid.clone());
                self.job_index
                    .entry(cid)
                    .or_insert_with(|| JobLocation::completed(sidx, qid));
            }
        }
        for cron in snap.crons {
            let loaded = self.crons.load_restored(cron, now);
            let _ = self.persistence.save_cron(&loaded);
        }
        self.relay.restore_persisted(snap.relay, now);

        // Phase 5: Replay flow_failures outbox
        for ff in recovered_flow_failures {
            self.apply_flow_failure_sync(ff, now);
        }

        Ok(())
    }

    pub(crate) fn restore_pending_job(&self, job: Job, now: i64) {
        let sidx = self.queue_shard_idx(&job.queue);
        let qid = self.interner.intern_queue(&job.queue);
        let manually_parked = job.manually_parked.unwrap_or(false)
            || (job.state == Some(JobState::WaitingChildren) && job.depends_on.is_empty());

        let unmet_deps: Vec<CompactJobId> = if !job.depends_on.is_empty() {
            let dep_c = self.dep_completions.read();
            let comp = self.completed_jobs.read();
            job.depends_on
                .iter()
                .filter(|d| !dep_c.contains(d) && !comp.contains(d))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };

        if let Some(ref cid) = job.custom_id {
            self.custom_id_map
                .write()
                .insert(cid.clone(), job.id.clone());
        }
        if let Some(ref pid) = job.parent_id {
            self.parent_children_map
                .write()
                .entry(pid.clone())
                .or_default()
                .push((job.id.clone(), job.queue.clone()));
        }

        let job_id = job.id.clone();
        let queue_name = job.queue.clone();
        let unique_key = job.unique_key.clone();
        let dedup_ttl = job.deduplication_ttl;
        let rec = JobRecord::from_job(job, &self.interner);

        let key = {
            let mut shard = self.shards[sidx].write();
            let q = shard.get_or_create(&queue_name, qid);
            let key = q.slab.insert(rec);
            if let Some(uk) = unique_key {
                q.unique_keys.register(uk, job_id.clone(), dedup_ttl, now);
            }
            q.enqueue_slot(key, now, !unmet_deps.is_empty(), manually_parked);
            for dep in &unmet_deps {
                if shard
                    .reverse_deps
                    .entry(dep.clone())
                    .or_default()
                    .insert((queue_name.clone(), job_id.clone()))
                {
                    self.reverse_dep_edges
                        .fetch_add(1, std::sync::atomic::Ordering::Release);
                }
            }
            key
        };

        let loc = if manually_parked {
            JobLocation::waiting_children(sidx, qid, key)
        } else if !unmet_deps.is_empty() {
            JobLocation::waiting_deps(sidx, qid, key)
        } else {
            JobLocation::queue(sidx, qid, key)
        };
        self.job_index.insert(job_id, loc);
    }
}
