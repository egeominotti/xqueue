//! Queue `clean` operation removing aged jobs by target state and grace period.

use crate::memory_engine::ShardedMemoryEngine;
use xqueue_core::error::XResult;
use xqueue_core::{CompactJobId, EventType, JobEvent, JobState, now_ms};

impl ShardedMemoryEngine {
    pub(crate) fn clean_impl(
        &self,
        queue: &str,
        grace_ms: i64,
        state: Option<JobState>,
        limit: Option<usize>,
    ) -> XResult<Vec<String>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        let now = now_ms();
        let cutoff = now.saturating_sub(grace_ms.max(0));
        let cap = limit.unwrap_or(1000);
        let target = state.unwrap_or(JobState::Waiting);
        let mut cleaned = Vec::new();

        match target {
            JobState::Completed => {
                let qid = self.interner.intern_queue(queue);
                let mut comp = self.completed_jobs.write();
                let mut snaps = self.completed_job_snapshots.write();
                let matching: Vec<CompactJobId> = snaps
                    .keys()
                    .filter_map(|id| {
                        let rec = snaps.peek(id)?;
                        let ts = rec.completed_at().unwrap_or(rec.created_at);
                        if rec.queue == qid && ts <= cutoff {
                            Some(id.clone())
                        } else {
                            None
                        }
                    })
                    .take(cap)
                    .collect();
                let mut res = self.job_results.write();
                let sidx = self.queue_shard_idx(queue);
                let mut shard = self.shards[sidx].write();
                let mut q = shard.queues.get_mut(queue);
                for id in matching {
                    snaps.remove(&id);
                    comp.remove(&id);
                    res.remove(&id);
                    self.job_index.remove(&id);
                    if let Some(ref mut qd) = q {
                        qd.completed_count = qd.completed_count.saturating_sub(1);
                    }
                    let _ = self.persistence.delete_job(&id, None);
                    cleaned.push(id.to_string_owned());
                }
            }
            JobState::Failed => {
                let sidx = self.queue_shard_idx(queue);
                let mut shard = self.shards[sidx].write();
                if let Some(q) = shard.queues.get_mut(queue) {
                    let ids: Vec<CompactJobId> = q
                        .dlq
                        .iter()
                        .filter(|e| e.entered_at <= cutoff)
                        .take(cap)
                        .map(|e| e.job.id.clone())
                        .collect();
                    for id in ids {
                        q.dlq.remove(&id);
                        self.job_index.remove(&id);
                        let _ = self.persistence.delete_dlq_entry(queue, &id);
                        cleaned.push(id.to_string_owned());
                    }
                }
            }
            _ => {
                let sidx = self.queue_shard_idx(queue);
                let mut shard = self.shards[sidx].write();
                if let Some(q) = shard.queues.get_mut(queue) {
                    let slots: Vec<xqueue_core::SlotKey> = q
                        .temporal
                        .collect_slots(&q.slab, true)
                        .into_iter()
                        .filter(|&k| {
                            q.slab.get(k).is_some_and(|r| {
                                let matches_st = match target {
                                    JobState::Delayed => r.run_at > now,
                                    JobState::Waiting | JobState::Prioritized => r.run_at <= now,
                                    JobState::WaitingChildren => {
                                        r.state == JobState::WaitingChildren
                                    }
                                    _ => false,
                                };
                                matches_st && r.created_at <= cutoff
                            })
                        })
                        .take(cap)
                        .collect();
                    for k in slots {
                        if let Some(rec) = q.remove_slot(k) {
                            self.job_index.remove(&rec.id);
                            let _ = self.persistence.delete_job(&rec.id, None);
                            cleaned.push(rec.id.to_string_owned());
                        }
                    }
                }
            }
        }
        self.emit_rich_event(JobEvent {
            event_type: EventType::Cleaned.as_str().to_string(),
            queue: queue.to_string(),
            job_id: String::new(),
            timestamp: now,
            count: Some(cleaned.len() as u64),
            ..Default::default()
        });
        Ok(cleaned)
    }
}
