//! Preflight DAG validation for atomic `PUSHF` flow graphs: bounds, unique IDs, no colons,
//! mutually exclusive child failure policies, symmetric parent/child edges, index-based Kahn
//! acyclicity, zero-AST raw MessagePack metadata check, and post-dedup ID availability.

use crate::memory_engine::ShardedMemoryEngine;
use crate::memory_engine::push_flow_meta::validate_flow_data_metadata;
use ahash::{AHashMap, AHashSet};
use std::collections::VecDeque;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    AtomicFlowJobInput, CompactJobId, MAX_BATCH_COMMAND_ITEMS, MAX_PUSHF_TOTAL_CHARS,
};

impl ShardedMemoryEngine {
    pub(crate) fn validate_push_flow_graph(&self, jobs: &mut [AtomicFlowJobInput]) -> XResult<()> {
        let n = jobs.len();
        if n > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "PUSHF graph size {n} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}"
            )));
        }

        let mut total_bytes = 0usize;
        let mut by_id: AHashMap<CompactJobId, usize> = AHashMap::with_capacity(n);

        for (idx, node) in jobs.iter_mut().enumerate() {
            let id_err = node.id.with_str(|s| {
                if s.is_empty() || s.len() > 1_024 {
                    Some("flow job id is invalid")
                } else if s.contains(':') {
                    Some("flow job id cannot contain a colon")
                } else {
                    None
                }
            });
            if let Some(msg) = id_err {
                return Err(XQueueError::validation(msg));
            }
            if by_id.insert(node.id.clone(), idx).is_some() {
                return Err(XQueueError::validation(format!("duplicate flow job id: {}", node.id)));
            }

            xqueue_core::validation::validate_queue_name(&node.queue)?;
            xqueue_core::validation::validate_and_normalize_job_input(&mut node.input)?;

            if let Some(ref cid) = node.input.custom_id
                && CompactJobId::from_str_smart(cid) != node.id
            {
                return Err(XQueueError::validation(format!(
                    "custom id does not match planned id: {}",
                    node.id
                )));
            }
            if node.input.repeat.is_some() {
                return Err(XQueueError::validation("repeat is not supported inside an atomic flow"));
            }
            let is_child = node.input.parent_id.is_some();
            if node.input.unique_key.is_some() || node.input.dedup.is_some() {
                if is_child {
                    return Err(XQueueError::validation(
                        "deduplication is only supported on the root node of an atomic flow",
                    ));
                }
                if let Some(ref d) = node.input.dedup {
                    if d.replace {
                        return Err(XQueueError::validation(
                            "deduplication.replace is not supported inside an atomic flow",
                        ));
                    }
                    if d.keep_last_if_active {
                        return Err(XQueueError::validation(
                            "deduplication.keepLastIfActive is not supported inside an atomic flow",
                        ));
                    }
                }
            }
            if is_child && (node.input.debounce_id.is_some() || node.input.debounce_ttl.is_some()) {
                return Err(XQueueError::validation(
                    "debounce is only supported on the root node of an atomic flow",
                ));
            }

            total_bytes += node.input.data_msgpack.len();
            if total_bytes > MAX_PUSHF_TOTAL_CHARS {
                return Err(XQueueError::validation(
                    "flow data is too large (max 64MB per atomic batch)",
                ));
            }

            let policy_count = u8::from(node.input.fail_parent_on_failure)
                + u8::from(node.input.continue_parent_on_failure)
                + u8::from(node.input.ignore_dependency_on_failure)
                + u8::from(node.input.remove_dependency_on_failure);
            if policy_count > 1 {
                return Err(XQueueError::validation("flow failure policies are mutually exclusive"));
            }
            if policy_count == 1 && !is_child {
                return Err(XQueueError::validation("a flow failure policy requires a parent"));
            }
        }

        // Index-based symmetric edge validation + Kahn's topological sort (zero hash ops!).
        let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
        let mut indegree: Vec<usize> = vec![0; n];

        for (idx, node) in jobs.iter().enumerate() {
            let mut dep_seen: AHashSet<usize> = AHashSet::with_capacity(node.input.depends_on.len());
            for dep in &node.input.depends_on {
                if dep == &node.id {
                    return Err(XQueueError::validation(format!(
                        "flow job cannot depend on itself: {}",
                        node.id
                    )));
                }
                let Some(&didx) = by_id.get(dep) else {
                    return Err(XQueueError::validation(format!("flow dependency not found: {dep}")));
                };
                if !dep_seen.insert(didx) {
                    return Err(XQueueError::validation(format!(
                        "duplicate dependency in flow job: {}",
                        node.id
                    )));
                }
                adj[didx].push(idx);
                indegree[idx] += 1;
            }

            let mut child_seen: AHashSet<usize> =
                AHashSet::with_capacity(node.input.children_ids.len());
            for child in &node.input.children_ids {
                let Some(&cidx) = by_id.get(child) else {
                    return Err(XQueueError::validation(format!("flow child not found: {child}")));
                };
                if !child_seen.insert(cidx) {
                    return Err(XQueueError::validation(format!(
                        "duplicate child in flow job: {}",
                        node.id
                    )));
                }
                if !dep_seen.contains(&cidx) {
                    return Err(XQueueError::validation(format!(
                        "flow child is missing from dependencies: {child}"
                    )));
                }
                if jobs[cidx].input.parent_id.as_ref() != Some(&node.id) {
                    return Err(XQueueError::validation(format!(
                        "flow child {child} does not point back to parent {}",
                        node.id
                    )));
                }
            }

            if let Some(ref pid) = node.input.parent_id {
                let Some(&pidx) = by_id.get(pid) else {
                    return Err(XQueueError::validation(format!("flow parent not found: {pid}")));
                };
                if !jobs[pidx].input.children_ids.contains(&node.id) {
                    return Err(XQueueError::validation(format!(
                        "flow parent {pid} does not own child {}",
                        node.id
                    )));
                }
            }
        }

        let mut q_topo: VecDeque<usize> = indegree
            .iter()
            .enumerate()
            .filter_map(|(i, &d)| (d == 0).then_some(i))
            .collect();
        let mut visited = 0usize;
        while let Some(u) = q_topo.pop_front() {
            visited += 1;
            for &v in &adj[u] {
                indegree[v] -= 1;
                if indegree[v] == 0 {
                    q_topo.push_back(v);
                }
            }
        }
        if visited != n {
            return Err(XQueueError::validation("flow contains a dependency cycle"));
        }

        validate_flow_data_metadata(jobs, &by_id)
    }

    /// Verify all admitted flow job IDs and custom IDs are currently unoccupied
    /// using already-held outer guards (preserving global lock order before `shards[0..N]`).
    pub(crate) fn assert_flow_ids_available_locked(
        &self,
        jobs: &[AtomicFlowJobInput],
        dep_c: &xqueue_core::dedup::DependencyCompletionTracker,
        comp: &xqueue_core::dedup::BoundedFifoSet<CompactJobId>,
        res: &xqueue_core::dedup::LruMap<CompactJobId, Box<[u8]>>,
    ) -> XResult<()> {
        let cids = self.custom_id_map.read();
        let is_persistent = self.persistence.is_persistent();
        for node in jobs {
            if self.job_index.contains_key(&node.id)
                || comp.contains(&node.id)
                || dep_c.contains(&node.id)
                || res.peek(&node.id).is_some()
                || (is_persistent && self.persistence.load_job(&node.id).ok().flatten().is_some())
            {
                return Err(XQueueError::validation(format!(
                    "Flow job {} already exists",
                    node.id
                )));
            }
            if let Some(ref cid) = node.input.custom_id
                && cids.peek(cid).is_some()
            {
                return Err(XQueueError::validation(format!("Flow job {cid} already exists")));
            }
        }
        Ok(())
    }
}
