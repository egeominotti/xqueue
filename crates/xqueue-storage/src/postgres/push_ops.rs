//! PostgreSQL job push, push_batch, and atomic push_flow operations with dependency validation,
//! `groupMaxSize` checks, already-completed dependency detection, and root deduplication.

use super::PostgresEngine;
use super::codec::{build_job_from_input, decode_pg_job, encode_pg_job};
use super::push_batch_fast::is_plain_pg_batch;
use ahash::AHashSet;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, Job, JobInput, JobState, generate_job_id, now_ms};

const PLAIN_PUSH_CTE_SQL: &str = "\
WITH ins AS ( \
    INSERT INTO xqueue_jobs ( \
        namespace, id, queue, payload, state, run_at, created_at, \
        attempts, max_attempts, ttl, timeout, priority, lifo, group_id, \
        weight, tags, unique_key, unique_expires_at, custom_id, parent_id \
    ) VALUES ( \
        $1, $2, $3, $4, $5, $6, $7, \
        $8, $9, $10, $11, $12, $13, $14, \
        $15, $16, $17, $18, $19, $20 \
    ) \
) \
SELECT pg_notify('xqueue_jobs_changed', $3)";

impl PostgresEngine {
    pub(crate) async fn insert_job_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        job: &Job,
        now: i64,
        group_max_size: Option<usize>,
        batch_ids: Option<&AHashSet<CompactJobId>>,
    ) -> XResult<Job> {
        let id_str = job.id.to_string_owned();
        if job.custom_id.is_some()
            && let Some(row) = tx
                .query_opt(
                    "SELECT payload, state FROM xqueue_jobs WHERE namespace = $1 AND id = $2 FOR UPDATE",
                    &[&self.config.namespace, &id_str],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?
        {
            let st: String = row.get(1);
            if matches!(
                st.as_str(),
                "waiting" | "prioritized" | "delayed" | "active" | "waiting-children"
            ) {
                let mut existing = decode_pg_job(&row.get::<_, Vec<u8>>(0))?;
                existing.state = JobState::from_str_opt(&st);
                return Ok(existing);
            }
            tx.execute(
                "DELETE FROM xqueue_jobs WHERE namespace = $1 AND id = $2",
                &[&self.config.namespace, &id_str],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }

        if let Some(ref uk) = job.unique_key
            && let Some(row) = tx
                .query_opt(
                    "SELECT id, payload, state, unique_expires_at FROM xqueue_jobs
                     WHERE namespace = $1 AND queue = $2 AND unique_key = $3
                       AND state IN ('waiting','prioritized','delayed','waiting-children','active')
                     FOR UPDATE",
                    &[&self.config.namespace, &job.queue, uk],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?
        {
            let exp: Option<i64> = row.get(3);
            if exp.is_none_or(|e| e > now) {
                let mut existing = decode_pg_job(&row.get::<_, Vec<u8>>(1))?;
                existing.state = JobState::from_str_opt(&row.get::<_, String>(2));
                return Ok(existing);
            }
        }

        self.assert_dependencies_exist_tx(tx, &job.id, &job.depends_on, batch_ids)
            .await?;

        if let (Some(gid), Some(max_sz)) = (job.group_id.as_deref(), group_max_size) {
            self.check_group_max_size_tx(tx, &job.queue, gid, max_sz, 0)
                .await?;
        }

        let mut job_to_save = job.clone();
        if !job_to_save.depends_on.is_empty()
            && self
                .are_dependencies_satisfied_tx(tx, &job_to_save.depends_on)
                .await?
        {
            let ready = if job_to_save.run_at > now {
                JobState::Delayed
            } else if job_to_save.priority > 0.0 && job_to_save.group_id.is_none() {
                JobState::Prioritized
            } else {
                JobState::Waiting
            };
            job_to_save.state = Some(ready);
        }

        let payload = encode_pg_job(&job_to_save);
        let state_str = job_to_save.state.unwrap_or(JobState::Waiting).as_str();
        let weight = job_to_save.weight.unwrap_or(1) as i64;
        let unique_exp = job_to_save
            .deduplication_ttl
            .filter(|&t| t > 0)
            .map(|t| now.saturating_add(t));
        let parent_str = job_to_save.parent_id.as_ref().map(|p| p.to_string_owned());

        tx.execute(
            "INSERT INTO xqueue_jobs (
                namespace, id, queue, payload, state, run_at, created_at,
                attempts, max_attempts, ttl, timeout, priority, lifo, group_id,
                weight, tags, unique_key, unique_expires_at, custom_id, parent_id
             ) VALUES (
                $1, $2, $3, $4, $5, $6, $7,
                $8, $9, $10, $11, $12, $13, $14,
                $15, $16, $17, $18, $19, $20
             )",
            &[
                &self.config.namespace,
                &id_str,
                &job_to_save.queue,
                &payload,
                &state_str,
                &job_to_save.run_at,
                &job_to_save.created_at,
                &(job_to_save.attempts as i32),
                &(job_to_save.max_attempts as i32),
                &job_to_save.ttl,
                &job_to_save.timeout,
                &job_to_save.priority,
                &job_to_save.lifo,
                &job_to_save.group_id,
                &weight,
                &job_to_save.tags,
                &job_to_save.unique_key,
                &unique_exp,
                &job_to_save.custom_id,
                &parent_str,
            ],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;

        for dep in &job_to_save.depends_on {
            tx.execute(
                "INSERT INTO xqueue_dependencies(namespace, job_id, dependency_id)
                 VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
                &[&self.config.namespace, &id_str, &dep.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        }
        Ok(job_to_save)
    }

    pub(crate) async fn push_impl(&self, queue: &str, mut input: JobInput) -> XResult<Job> {
        xqueue_core::validation::validate_queue_name(queue)?;
        xqueue_core::validation::validate_and_normalize_job_input(&mut input)?;
        let now = now_ms();
        let group_max = input.group_max_size;
        let id = input
            .custom_id
            .as_deref()
            .map(CompactJobId::from_str_smart)
            .unwrap_or_else(generate_job_id);
        let job = build_job_from_input(queue, id, input, now);
        let mut client = self.get_conn().await?;
        let saved = if group_max.is_none()
            && job.custom_id.is_none()
            && job.unique_key.is_none()
            && job.depends_on.is_empty()
        {
            let stmt = client
                .prepare_cached(PLAIN_PUSH_CTE_SQL)
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let id_str = job.id.to_string_owned();
            let payload = encode_pg_job(&job);
            let state_str = job.state.unwrap_or(JobState::Waiting).as_str();
            let weight = job.weight.unwrap_or(1) as i64;
            let unique_exp = job
                .deduplication_ttl
                .filter(|&t| t > 0)
                .map(|t| now.saturating_add(t));
            let parent_str = job.parent_id.as_ref().map(|p| p.to_string_owned());
            client
                .execute(
                    &stmt,
                    &[
                        &self.config.namespace,
                        &id_str,
                        &job.queue,
                        &payload,
                        &state_str,
                        &job.run_at,
                        &job.created_at,
                        &(job.attempts as i32),
                        &(job.max_attempts as i32),
                        &job.ttl,
                        &job.timeout,
                        &job.priority,
                        &job.lifo,
                        &job.group_id,
                        &weight,
                        &job.tags,
                        &job.unique_key,
                        &unique_exp,
                        &job.custom_id,
                        &parent_str,
                    ],
                )
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            job
        } else {
            let tx = client
                .transaction()
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            let saved = self.insert_job_tx(&tx, &job, now, group_max, None).await?;
            tx.execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[&queue])
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| XQueueError::Storage(e.to_string()))?;
            saved
        };
        self.throughput.inc_push(1);
        self.waiters.notify(queue, 1);
        Ok(saved)
    }

    pub(crate) async fn push_batch_impl(
        &self,
        queue: &str,
        mut inputs: Vec<JobInput>,
    ) -> XResult<Vec<CompactJobId>> {
        xqueue_core::validation::validate_queue_name(queue)?;
        for inp in &mut inputs {
            xqueue_core::validation::validate_and_normalize_job_input(inp)?;
        }
        let now = now_ms();
        let mut prepared: Vec<(CompactJobId, Option<usize>, JobInput)> =
            Vec::with_capacity(inputs.len());
        let mut batch_ids: AHashSet<CompactJobId> = AHashSet::with_capacity(inputs.len());
        for inp in inputs {
            let id = inp
                .custom_id
                .as_deref()
                .map(CompactJobId::from_str_smart)
                .unwrap_or_else(generate_job_id);
            batch_ids.insert(id.clone());
            let gm = inp.group_max_size;
            prepared.push((id, gm, inp));
        }

        if is_plain_pg_batch(&prepared) {
            return self.push_batch_unnest(queue, prepared, now).await;
        }

        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut ids = Vec::with_capacity(prepared.len());
        for (id, gm, inp) in prepared {
            let job = build_job_from_input(queue, id, inp, now);
            let saved = self
                .insert_job_tx(&tx, &job, now, gm, Some(&batch_ids))
                .await?;
            ids.push(saved.id);
        }
        tx.execute("SELECT pg_notify('xqueue_jobs_changed', $1)", &[&queue])
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        self.throughput.inc_push(ids.len() as u64);
        self.waiters.notify(queue, ids.len());
        Ok(ids)
    }
}
