//! Atomic `PUSHF` Flow admission: ascending shard lock acquisition, root deduplication,
//! `groupMaxSize` enforcement, persistence-before-RAM commit, and atomic graph publication.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use crate::shard::QueueShard;
use ahash::{AHashMap, AHashSet};
use parking_lot::RwLockWriteGuard;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    AtomicFlowJobInput, CompactJobId, EventType, Job, JobEvent, JobLocation, JobRecord, JobState,
    now_ms,
};

struct PreparedFlowNode {
    sidx: usize,
    queue: String,
    rec: JobRecord,
    view: Job,
    unmet: Vec<CompactJobId>,
    group_max_size: Option<usize>,
}

impl ShardedMemoryEngine {
    /// Atomic `PUSHF` Flow admission (Protocol §7):
    /// Validates bounds, unique IDs, no colons, symmetric edges, acyclicity, root deduplication,
    /// existing ownership, and `groupMaxSize` across all nodes BEFORE mutating storage or RAM;
    /// locks all touched shards in ascending order and publishes all nodes atomically!
    pub(crate) async fn push_flow_impl(&self, jobs: Vec<AtomicFlowJobInput>) -> XResult<Vec<Job>> {
        self.push_flow_sync(jobs)
    }

    /// Synchronous atomic `PUSHF` Flow admission (zero `.await` points!).
    pub(crate) fn push_flow_sync(&self, mut jobs: Vec<AtomicFlowJobInput>) -> XResult<Vec<Job>> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        self.validate_push_flow_graph(&mut jobs)?;
        let now = now_ms();

        // Determine distinct touched shards and lock them in strict ascending order!
        let mut shard_indices: Vec<usize> = jobs
            .iter()
            .map(|j| self.queue_shard_idx(&j.queue))
            .collect();
        shard_indices.sort_unstable();
        shard_indices.dedup();

        let mut locked_shards: Vec<(usize, RwLockWriteGuard<'_, QueueShard>)> =
            Vec::with_capacity(shard_indices.len());
        for &sidx in &shard_indices {
            locked_shards.push((sidx, self.shards[sidx].write()));
        }

        // Resolve root deduplication under shard locks (`flowPush.ts:59-135`)
        let (admitted_inputs, dedup_snapshots, dedup_events) =
            self.resolve_flow_root_dedup(jobs, &mut locked_shards, now);

        let mut notify_queues: AHashMap<String, usize> = AHashMap::new();
        let mut out_views = Vec::with_capacity(admitted_inputs.len() + dedup_snapshots.len());

        if !admitted_inputs.is_empty() {
            self.assert_flow_ids_available(&admitted_inputs)?;
            let id_set: AHashSet<CompactJobId> =
                admitted_inputs.iter().map(|n| n.id.clone()).collect();

            let mut prepared: Vec<PreparedFlowNode> = Vec::with_capacity(admitted_inputs.len());
            let mut completion_pins = Vec::new();
            {
                let dep_c = self.dep_completions.read();
                let comp = self.completed_jobs.read();
                for node in admitted_inputs {
                    let sidx = self.queue_shard_idx(&node.queue);
                    let qid = self.interner.intern_queue(&node.queue);
                    let group_max_size = node.input.group_max_size;
                    let mut unmet = Vec::new();
                    for dep in &node.input.depends_on {
                        if id_set.contains(dep) || (!dep_c.contains(dep) && !comp.contains(dep)) {
                            unmet.push(dep.clone());
                        } else {
                            completion_pins.push(dep.clone());
                        }
                    }
                    let mut rec = JobRecord::from_input(
                        node.id.clone(),
                        qid,
                        node.input,
                        now,
                        &self.interner,
                    );
                    rec.state = if !unmet.is_empty() {
                        JobState::WaitingChildren
                    } else if rec.run_at > now {
                        JobState::Delayed
                    } else if rec.priority > 0.0 && rec.group_sym_opt().is_none() {
                        JobState::Prioritized
                    } else {
                        JobState::Waiting
                    };
                    let mut view = rec.to_job_view(&self.interner);
                    view.state = Some(rec.state);
                    prepared.push(PreparedFlowNode {
                        sidx,
                        queue: node.queue,
                        rec,
                        view,
                        unmet,
                        group_max_size,
                    });
                }
            }

            // Enforce `groupMaxSize` across all non-waiting-children grouped nodes BEFORE committing!
            let mut group_counts: AHashMap<(String, xqueue_core::GroupSym), usize> =
                AHashMap::new();
            for p in &prepared {
                if p.rec.state == JobState::WaitingChildren {
                    continue;
                }
                if let Some(gsym) = p.rec.group_sym_opt() {
                    let cur = *group_counts.entry((p.queue.clone(), gsym)).or_insert_with(|| {
                        locked_shards
                            .iter()
                            .find(|(i, _)| *i == p.sidx)
                            .and_then(|(_, sh)| sh.queues.get(&p.queue))
                            .map(|q| q.groups.group_pending_count(gsym))
                            .unwrap_or(0)
                    });
                    if let Some(max_sz) = p.group_max_size
                        && cur >= max_sz
                    {
                        return Err(XQueueError::GroupMaxSizeExceeded(format!(
                            "Group has reached its maximum size of {max_sz}"
                        )));
                    }
                    group_counts.insert((p.queue.clone(), gsym), cur + 1);
                }
            }

            // Commit ALL nodes to storage in ONE atomic transaction before touching RAM!
            if self.persistence.is_persistent() {
                let all_views: Vec<Job> = prepared.iter().map(|p| p.view.clone()).collect();
                self.persistence
                    .insert_flow_atomic(&all_views, &completion_pins)?;
            }

            if !completion_pins.is_empty() {
                let mut dep_c = self.dep_completions.write();
                for p in completion_pins {
                    dep_c.pin(p);
                }
            }

            // Publish ALL nodes into RAM atomically while holding all shard locks!
            for p in prepared {
                let PreparedFlowNode {
                    sidx,
                    queue: qname,
                    rec,
                    view,
                    unmet,
                    ..
                } = p;
                let id = rec.id.clone();
                let qid = rec.queue;
                let has_unmet = !unmet.is_empty();
                let ready = !has_unmet && rec.run_at <= now;
                let custom_id = view.custom_id.clone();
                let parent_id = view.parent_id.clone();
                let dedup_key = view.unique_key.clone().or_else(|| view.debounce_id.clone());
                let dedup_ttl = view.deduplication_ttl.or(view.debounce_ttl);

                let (_, shard) = locked_shards
                    .iter_mut()
                    .find(|(i, _)| *i == sidx)
                    .expect("shard locked");
                let q = shard.get_or_create(&qname, qid);
                if let Some(dk) = dedup_key {
                    q.unique_keys.register(dk, id.clone(), dedup_ttl, now);
                }
                let slot = q.slab.insert(rec);
                q.enqueue_slot(slot, now, has_unmet, false);
                for dep in &unmet {
                    if shard
                        .reverse_deps
                        .entry(dep.clone())
                        .or_default()
                        .insert((qname.clone(), id.clone()))
                    {
                        self.reverse_dep_edges
                            .fetch_add(1, std::sync::atomic::Ordering::Release);
                    }
                }
                let loc = if has_unmet {
                    JobLocation::waiting_deps(sidx, qid, slot)
                } else {
                    JobLocation::queue(sidx, qid, slot)
                };
                self.job_index.insert(id.clone(), loc);
                self.removed_results.lock().remove(&id);
                if let Some(cid) = custom_id {
                    self.custom_id_map.write().insert(cid, id.clone());
                }
                if let Some(pid) = parent_id {
                    self.parent_children_map
                        .write()
                        .entry(pid)
                        .or_default()
                        .push((id, qname.clone()));
                }
                if ready {
                    *notify_queues.entry(qname).or_insert(0) += 1;
                }
                out_views.push(view);
            }
        }

        drop(locked_shards);

        for ev in dedup_events {
            self.emit_rich_event(JobEvent {
                event_type: EventType::Duplicated.as_str().to_string(),
                queue: ev.queue,
                job_id: ev.existing_id.to_string_owned(),
                timestamp: now,
                deduplication_id: Some(ev.dedup_id),
                deduplicated_job_id: Some(ev.incoming_id.to_string_owned()),
                ..Default::default()
            });
        }
        if !out_views.is_empty() {
            self.throughput.inc_push(out_views.len() as u64);
            let mut per_q: AHashMap<&str, Vec<CompactEvent>> = AHashMap::new();
            for v in &out_views {
                let gsym = v
                    .group_id
                    .as_deref()
                    .and_then(|g| self.interner.lookup(g).map(xqueue_core::GroupSym));
                let nid = self.interner.lookup(&v.name).map(xqueue_core::NameId);
                let list = per_q.entry(v.queue.as_str()).or_default();
                list.push(CompactEvent {
                    event_type: EventType::Pushed,
                    timestamp: now,
                    seq: 0,
                    job_id: v.id.clone(),
                    name_id: nid,
                    group_sym: gsym,
                });
                if v.state == Some(JobState::WaitingChildren) {
                    list.push(CompactEvent {
                        event_type: EventType::WaitingChildren,
                        timestamp: now,
                        seq: 0,
                        job_id: v.id.clone(),
                        name_id: None,
                        group_sym: gsym,
                    });
                }
            }
            for (qname, evs) in per_q {
                self.emit_compact_batch(qname, evs);
            }
            for (qname, cnt) in notify_queues {
                self.waiters.notify(&qname, cnt);
            }
        }

        out_views.extend(dedup_snapshots);
        Ok(out_views)
    }
}
