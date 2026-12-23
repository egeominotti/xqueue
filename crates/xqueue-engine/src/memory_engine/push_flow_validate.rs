//! Preflight DAG validation for atomic `PUSHF` flow graphs: bounds, unique IDs, no colons,
//! mutually exclusive child failure policies, symmetric parent/child edges, acyclicity,
//! and post-dedup ID availability (`src/application/operations/flowValidation.ts`).

use crate::memory_engine::ShardedMemoryEngine;
use ahash::{AHashMap, AHashSet};
use std::collections::VecDeque;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    AtomicFlowJobInput, CompactJobId, MAX_BATCH_COMMAND_ITEMS, MAX_PUSHF_TOTAL_CHARS,
};

impl ShardedMemoryEngine {
    pub(crate) fn validate_push_flow_graph(
        &self,
        jobs: &mut [AtomicFlowJobInput],
    ) -> XResult<AHashSet<CompactJobId>> {
        if jobs.len() > MAX_BATCH_COMMAND_ITEMS {
            return Err(XQueueError::validation(format!(
                "PUSHF graph size {} exceeds maximum {MAX_BATCH_COMMAND_ITEMS}",
                jobs.len()
            )));
        }

        let mut total_bytes = 0usize;
        let mut id_set: AHashSet<CompactJobId> = AHashSet::with_capacity(jobs.len());
        let mut by_id: AHashMap<CompactJobId, usize> = AHashMap::with_capacity(jobs.len());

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
            if !id_set.insert(node.id.clone()) {
                return Err(XQueueError::validation(format!(
                    "duplicate flow job id: {}",
                    node.id
                )));
            }
            by_id.insert(node.id.clone(), idx);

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
                return Err(XQueueError::validation(
                    "repeat is not supported inside an atomic flow",
                ));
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
                return Err(XQueueError::validation(
                    "flow failure policies are mutually exclusive",
                ));
            }
            if policy_count == 1 && !is_child {
                return Err(XQueueError::validation(
                    "a flow failure policy requires a parent",
                ));
            }
        }

        // Validate symmetric parent/child edges, duplicate deps/children, and acyclicity (Kahn's).
        let mut adj: AHashMap<CompactJobId, Vec<CompactJobId>> = AHashMap::with_capacity(jobs.len());
        let mut indegree: AHashMap<CompactJobId, usize> =
            jobs.iter().map(|j| (j.id.clone(), 0)).collect();

        for node in jobs.iter() {
            let mut dep_set = AHashSet::with_capacity(node.input.depends_on.len());
            for dep in &node.input.depends_on {
                if !dep_set.insert(dep) {
                    return Err(XQueueError::validation(format!(
                        "duplicate dependency in flow job: {}",
                        node.id
                    )));
                }
                if dep == &node.id {
                    return Err(XQueueError::validation(format!(
                        "flow job cannot depend on itself: {}",
                        node.id
                    )));
                }
                if !id_set.contains(dep) {
                    return Err(XQueueError::validation(format!(
                        "flow dependency not found: {dep}"
                    )));
                }
                adj.entry(dep.clone()).or_default().push(node.id.clone());
                *indegree.entry(node.id.clone()).or_insert(0) += 1;
            }

            let mut child_set = AHashSet::with_capacity(node.input.children_ids.len());
            for child in &node.input.children_ids {
                if !child_set.insert(child) {
                    return Err(XQueueError::validation(format!(
                        "duplicate child in flow job: {}",
                        node.id
                    )));
                }
                if !dep_set.contains(child) {
                    return Err(XQueueError::validation(format!(
                        "flow child is missing from dependencies: {child}"
                    )));
                }
                let Some(&cidx) = by_id.get(child) else {
                    return Err(XQueueError::validation(format!(
                        "flow child not found: {child}"
                    )));
                };
                if jobs[cidx].input.parent_id.as_ref() != Some(&node.id) {
                    return Err(XQueueError::validation(format!(
                        "flow child {child} does not point back to parent {}",
                        node.id
                    )));
                }
            }

            if let Some(ref pid) = node.input.parent_id {
                let Some(&pidx) = by_id.get(pid) else {
                    return Err(XQueueError::validation(format!(
                        "flow parent not found: {pid}"
                    )));
                };
                if !jobs[pidx].input.children_ids.contains(&node.id) {
                    return Err(XQueueError::validation(format!(
                        "flow parent {pid} does not own child {}",
                        node.id
                    )));
                }
            }
        }

        let mut q_topo: VecDeque<CompactJobId> = indegree
            .iter()
            .filter(|(_, d)| **d == 0)
            .map(|(id, _)| id.clone())
            .collect();
        let mut visited = 0usize;
        while let Some(u) = q_topo.pop_front() {
            visited += 1;
            if let Some(nbrs) = adj.get(&u) {
                for v in nbrs {
                    if let Some(d) = indegree.get_mut(v) {
                        *d -= 1;
                        if *d == 0 {
                            q_topo.push_back(v.clone());
                        }
                    }
                }
            }
        }
        if visited != jobs.len() {
            return Err(XQueueError::validation(
                "flow contains a dependency cycle",
            ));
        }

        validate_flow_data_metadata(jobs, &by_id)?;
        Ok(id_set)
    }

    /// Verify all admitted flow job IDs and custom IDs are currently unoccupied.
    pub(crate) fn assert_flow_ids_available(&self, jobs: &[AtomicFlowJobInput]) -> XResult<()> {
        let comp = self.completed_jobs.read();
        let dep_c = self.dep_completions.read();
        let res = self.job_results.read();
        let cids = self.custom_id_map.read();
        for node in jobs {
            if self.job_index.contains_key(&node.id)
                || comp.contains(&node.id)
                || dep_c.contains(&node.id)
                || res.peek(&node.id).is_some()
                || self.persistence.load_job(&node.id).ok().flatten().is_some()
            {
                return Err(XQueueError::validation(format!(
                    "Flow job {} already exists",
                    node.id
                )));
            }
            if let Some(ref cid) = node.input.custom_id
                && cids.peek(cid).is_some()
            {
                return Err(XQueueError::validation(format!(
                    "Flow job {cid} already exists"
                )));
            }
        }
        Ok(())
    }
}

fn validate_flow_data_metadata(
    jobs: &[AtomicFlowJobInput],
    by_id: &AHashMap<CompactJobId, usize>,
) -> XResult<()> {
    for node in jobs {
        let rmpv::Value::Map(entries) =
            xqueue_core::codec::decode_wire_value(&node.input.data_msgpack)?
        else {
            return Err(XQueueError::validation("flow job data must be an object"));
        };
        let get_field = |k: &str| {
            entries
                .iter()
                .find(|(ek, _)| ek.as_str() == Some(k))
                .map(|(_, v)| v)
        };
        if let Some(ref pid) = node.input.parent_id {
            let parent = &jobs[by_id[pid]];
            let pid_s = pid.to_string_owned();
            let ok_pid = get_field("__parentId").and_then(|v| v.as_str()) == Some(pid_s.as_str());
            let ok_pq =
                get_field("__parentQueue").and_then(|v| v.as_str()) == Some(parent.queue.as_str());
            if !ok_pid || !ok_pq {
                return Err(XQueueError::validation(format!(
                    "flow child {} metadata does not match parent {pid}",
                    node.id
                )));
            }
        }
        if !node.input.children_ids.is_empty() {
            let matched = match get_field("__childrenIds") {
                Some(rmpv::Value::Array(arr)) if arr.len() == node.input.children_ids.len() => {
                    arr.iter().zip(&node.input.children_ids).all(|(v, cid)| {
                        v.as_str().is_some_and(|s| cid.with_str(|cs| s == cs))
                    })
                }
                _ => false,
            };
            if !matched {
                return Err(XQueueError::validation(format!(
                    "flow parent {} children does not match the canonical flow topology",
                    node.id
                )));
            }
        }
    }
    Ok(())
}
