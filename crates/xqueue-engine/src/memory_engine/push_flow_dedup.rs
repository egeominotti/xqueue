//! Root-node deduplication for atomic `PUSHF` flows (`bunqueue-ref/src/application/operations/flowPush.ts:59-135`).

use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::QueueShard;
use ahash::{AHashMap, AHashSet};
use parking_lot::RwLockWriteGuard;
use xqueue_core::{AtomicFlowJobInput, CompactJobId, Job, JobLocationKind, JobRecord};

pub(super) struct FlowDedupEvent {
    pub queue: String,
    pub existing_id: CompactJobId,
    pub dedup_id: String,
    pub incoming_id: CompactJobId,
}

impl ShardedMemoryEngine {
    pub(super) fn resolve_flow_root_dedup(
        &self,
        jobs: Vec<AtomicFlowJobInput>,
        locked_shards: &mut [(usize, RwLockWriteGuard<'_, QueueShard>)],
        now: i64,
    ) -> (Vec<AtomicFlowJobInput>, Vec<Job>, Vec<FlowDedupEvent>) {
        let parent_of: AHashMap<CompactJobId, Option<CompactJobId>> = jobs
            .iter()
            .map(|j| (j.id.clone(), j.input.parent_id.clone()))
            .collect();
        let root_of = |id: &CompactJobId| -> CompactJobId {
            let mut cur = id.clone();
            while let Some(Some(p)) = parent_of.get(&cur) {
                cur = p.clone();
            }
            cur
        };

        let mut skipped_roots: AHashSet<CompactJobId> = AHashSet::new();
        let mut dedup_snapshots: Vec<Job> = Vec::new();
        let mut dedup_events: Vec<FlowDedupEvent> = Vec::new();
        let mut seen_batch_keys: AHashMap<(String, String), Job> = AHashMap::new();

        for node in &jobs {
            if node.input.parent_id.is_some() {
                continue;
            }
            let Some(key) = node
                .input
                .unique_key
                .as_deref()
                .or(node.input.debounce_id.as_deref())
            else {
                continue;
            };
            let sidx = self.queue_shard_idx(&node.queue);
            let existing_job = locked_shards
                .iter_mut()
                .find(|(i, _)| *i == sidx)
                .and_then(|(_, sh)| sh.queues.get_mut(&node.queue))
                .and_then(|q| {
                    let entry = q.unique_keys.get_live(key, now)?;
                    let eid = entry.job_id.clone();
                    let loc = *self.job_index.get(&eid)?;
                    let live = matches!(
                        loc.kind,
                        JobLocationKind::Queue
                            | JobLocationKind::WaitingDeps
                            | JobLocationKind::WaitingChildren
                            | JobLocationKind::Processing
                    );
                    if !live {
                        return None;
                    }
                    if let Some(ref d) = node.input.dedup
                        && d.extend
                        && !d.keep_last_if_active
                        && let Some(ttl) = d.ttl
                    {
                        q.unique_keys.extend_ttl(key, ttl, now);
                    }
                    if loc.kind == JobLocationKind::Processing {
                        let pidx = self.proc_shard_idx(&eid);
                        self.processing_shards[pidx]
                            .read()
                            .active
                            .get(&eid)
                            .map(|e| e.record.to_job_view(&self.interner))
                    } else {
                        q.slab.get(loc.slot).map(|r| r.to_job_view(&self.interner))
                    }
                });

            if let Some(existing) = existing_job {
                skipped_roots.insert(node.id.clone());
                dedup_events.push(FlowDedupEvent {
                    queue: node.queue.clone(),
                    existing_id: existing.id.clone(),
                    dedup_id: key.to_string(),
                    incoming_id: node.id.clone(),
                });
                dedup_snapshots.push(existing);
                continue;
            }

            let bkey = (node.queue.clone(), key.to_string());
            if let Some(prior) = seen_batch_keys.get(&bkey) {
                skipped_roots.insert(node.id.clone());
                dedup_events.push(FlowDedupEvent {
                    queue: node.queue.clone(),
                    existing_id: prior.id.clone(),
                    dedup_id: key.to_string(),
                    incoming_id: node.id.clone(),
                });
                dedup_snapshots.push(prior.clone());
            } else {
                let qid = self.interner.intern_queue(&node.queue);
                let rec = JobRecord::from_input(
                    node.id.clone(),
                    qid,
                    node.input.clone(),
                    now,
                    &self.interner,
                );
                seen_batch_keys.insert(bkey, rec.to_job_view(&self.interner));
            }
        }

        let admitted = if skipped_roots.is_empty() {
            jobs
        } else {
            jobs.into_iter()
                .filter(|n| !skipped_roots.contains(&root_of(&n.id)))
                .collect()
        };
        (admitted, dedup_snapshots, dedup_events)
    }
}
