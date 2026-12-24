//! PostgreSQL atomic `PUSHF` flow execution with root-node deduplication, ID conflict checks,
//! `groupMaxSize` checks, and already-completed dependency detection.

use super::PostgresEngine;
use super::codec::{build_job_from_input, decode_pg_job};
use super::push_flow_validate::validate_pg_push_flow_graph;
use ahash::{AHashMap, AHashSet};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{AtomicFlowJobInput, CompactJobId, Job, JobState, now_ms};

impl PostgresEngine {
    pub(crate) async fn assert_dependencies_exist_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        self_id: &CompactJobId,
        deps: &[CompactJobId],
        batch_ids: Option<&AHashSet<CompactJobId>>,
    ) -> XResult<()> {
        if deps.is_empty() {
            return Ok(());
        }
        let mut to_check: Vec<String> = Vec::new();
        for dep in deps {
            if dep == self_id {
                return Err(XQueueError::validation(format!(
                    "Job cannot depend on itself: {dep}"
                )));
            }
            if batch_ids.is_none_or(|b| !b.contains(dep)) {
                to_check.push(dep.to_string_owned());
            }
        }
        if to_check.is_empty() {
            return Ok(());
        }
        let missing = tx
            .query_opt(
                "WITH req AS (
                    SELECT dep_id, ord FROM unnest($2::TEXT[]) WITH ORDINALITY AS t(dep_id, ord)
                 )
                 SELECT req.dep_id FROM req
                 WHERE NOT EXISTS (
                     SELECT 1 FROM xqueue_jobs j WHERE j.namespace = $1 AND j.id = req.dep_id
                 ) AND NOT EXISTS (
                     SELECT 1 FROM xqueue_completions c WHERE c.namespace = $1 AND c.job_id = req.dep_id
                 )
                 ORDER BY req.ord LIMIT 1",
                &[&self.config.namespace, &to_check],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if let Some(row) = missing {
            let mid: String = row.get(0);
            return Err(XQueueError::validation(format!(
                "Dependency job not found: {mid}"
            )));
        }
        Ok(())
    }

    pub(crate) async fn are_dependencies_satisfied_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        deps: &[CompactJobId],
    ) -> XResult<bool> {
        if deps.is_empty() {
            return Ok(true);
        }
        let uniq: Vec<String> = deps
            .iter()
            .map(|d| d.to_string_owned())
            .collect::<AHashSet<_>>()
            .into_iter()
            .collect();
        let satisfied: i64 = tx
            .query_one(
                "SELECT COUNT(DISTINCT dep_id) FROM (
                    SELECT job_id AS dep_id FROM xqueue_completions
                    WHERE namespace = $1 AND job_id = ANY($2)
                    UNION
                    SELECT id AS dep_id FROM xqueue_jobs
                    WHERE namespace = $1 AND state = 'completed' AND id = ANY($2)
                 ) s",
                &[&self.config.namespace, &uniq],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(satisfied as usize == uniq.len())
    }

    pub(crate) async fn check_group_max_size_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        group_id: &str,
        max_size: usize,
        extra_pending: usize,
    ) -> XResult<()> {
        let count: i64 = tx
            .query_one(
                "SELECT COUNT(*) FROM xqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND group_id = $3
                   AND state IN ('waiting','prioritized','delayed')",
                &[&self.config.namespace, &queue, &group_id],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        if (count.max(0) as usize).saturating_add(extra_pending) >= max_size {
            return Err(XQueueError::GroupMaxSizeExceeded(format!(
                "Group {group_id} has reached its maximum size of {max_size}"
            )));
        }
        Ok(())
    }

    async fn resolve_pg_flow_root_dedup_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        jobs: Vec<AtomicFlowJobInput>,
        now: i64,
    ) -> XResult<(Vec<AtomicFlowJobInput>, Vec<Job>)> {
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
        let mut dedup_jobs: Vec<Job> = Vec::new();
        let mut seen_batch: AHashMap<(String, String), Job> = AHashMap::new();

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
            let existing = tx
                .query_opt(
                    "SELECT id, payload, state, unique_expires_at FROM xqueue_jobs
                     WHERE namespace = $1 AND queue = $2 AND unique_key = $3
                       AND state IN ('waiting','prioritized','delayed','waiting-children','active')
                     ORDER BY created_at, id LIMIT 1 FOR UPDATE",
                    &[&self.config.namespace, &node.queue, &key],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            if let Some(row) = existing {
                let exp: Option<i64> = row.get(3);
                if exp.is_none_or(|e| e > now) {
                    if let Some(ref d) = node.input.dedup
                        && d.extend
                        && let Some(ttl) = d.ttl
                    {
                        let new_exp = now.saturating_add(ttl);
                        let eid: String = row.get(0);
                        let _ = tx
                            .execute(
                                "UPDATE xqueue_jobs SET unique_expires_at = $1 WHERE namespace = $2 AND id = $3",
                                &[&new_exp, &self.config.namespace, &eid],
                            )
                            .await;
                    }
                    let mut job = decode_pg_job(&row.get::<_, Vec<u8>>(1))?;
                    job.state = JobState::from_str_opt(&row.get::<_, String>(2));
                    skipped_roots.insert(node.id.clone());
                    dedup_jobs.push(job);
                    continue;
                }
                let eid: String = row.get(0);
                tx.execute(
                    "UPDATE xqueue_jobs SET unique_key = NULL, unique_expires_at = NULL WHERE namespace = $1 AND id = $2",
                    &[&self.config.namespace, &eid],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            }
            let bkey = (node.queue.clone(), key.to_string());
            if let Some(prior) = seen_batch.get(&bkey) {
                skipped_roots.insert(node.id.clone());
                dedup_jobs.push(prior.clone());
            } else {
                seen_batch.insert(
                    bkey,
                    build_job_from_input(&node.queue, node.id.clone(), node.input.clone(), now),
                );
            }
        }

        let admitted = if skipped_roots.is_empty() {
            jobs
        } else {
            jobs.into_iter()
                .filter(|n| !skipped_roots.contains(&root_of(&n.id)))
                .collect()
        };
        Ok((admitted, dedup_jobs))
    }

    pub(crate) async fn push_flow_impl(&self, mut jobs: Vec<AtomicFlowJobInput>) -> XResult<Vec<Job>> {
        if jobs.is_empty() {
            return Ok(Vec::new());
        }
        let _all_ids = validate_pg_push_flow_graph(&mut jobs)?;
        let now = now_ms();
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let (admitted, mut out) = self.resolve_pg_flow_root_dedup_tx(&tx, jobs, now).await?;
        if admitted.is_empty() {
            tx.commit()
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            return Ok(out);
        }

        let admitted_ids: AHashSet<CompactJobId> = admitted.iter().map(|n| n.id.clone()).collect();
        let mut group_adds: AHashMap<(String, String), usize> = AHashMap::new();
        for node in &admitted {
            let id_s = node.id.to_string_owned();
            let exists: bool = tx
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM xqueue_jobs WHERE namespace = $1 AND id = $2)
                         OR EXISTS(SELECT 1 FROM xqueue_completions WHERE namespace = $1 AND job_id = $2)",
                    &[&self.config.namespace, &id_s],
                )
                .await
                .map(|r| r.get(0))
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            if exists {
                return Err(XQueueError::validation(format!(
                    "Flow job {} already exists",
                    node.id
                )));
            }
            if let (Some(gid), Some(max_sz)) =
                (node.input.group_id.as_deref(), node.input.group_max_size)
            {
                let key = (node.queue.clone(), gid.to_string());
                let prior = *group_adds.get(&key).unwrap_or(&0);
                self.check_group_max_size_tx(&tx, &node.queue, gid, max_sz, prior)
                    .await?;
                *group_adds.entry(key).or_insert(0) += 1;
            }
        }

        let mut queues: AHashSet<String> = AHashSet::new();
        for node in admitted {
            queues.insert(node.queue.clone());
            let job = build_job_from_input(&node.queue, node.id, node.input, now);
            let saved = self
                .insert_job_tx(&tx, &job, now, None, Some(&admitted_ids))
                .await?;
            out.push(saved);
        }
        for q in &queues {
            let _ = tx
                .execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[q])
                .await;
        }
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        self.throughput.inc_push(out.len() as u64);
        for q in queues {
            self.waiters.notify(&q, 1);
        }
        Ok(out)
    }
}
