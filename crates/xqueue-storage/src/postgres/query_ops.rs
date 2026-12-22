//! PostgreSQL job lookup, listing, counts, priority counts, and progress queries.

use super::PostgresEngine;
use super::codec::decode_pg_job;
use std::collections::HashMap;
use xqueue_core::error::{ErrorCode, XQueueError, XResult};
use xqueue_core::{CompactJobId, Job, JobCounts, JobState};

/// Enrich a decoded PG `Job` view with `returnvalue_msgpack` (falling back to
/// `checkpoint_result_msgpack` on non-completed jobs) and `failed_reason` (falling back to
/// `stacktrace.last()` or latest timeline error).
fn enrich_pg_job_view(
    job: &mut Job,
    state: Option<JobState>,
    result: Option<Vec<u8>>,
    error: Option<String>,
) {
    job.state = state;
    let is_completed = job.state == Some(JobState::Completed) || job.completed_at.is_some();
    if let Some(res) = result {
        job.returnvalue_msgpack = Some(res.into_boxed_slice());
    } else if !is_completed && job.returnvalue_msgpack.is_none() {
        job.returnvalue_msgpack = job.checkpoint_result_msgpack.clone();
    }
    if error.is_some() {
        job.failed_reason = error;
    }
    if job.failed_reason.is_none() {
        job.failed_reason = job
            .stacktrace
            .as_ref()
            .and_then(|st| st.last().cloned())
            .or_else(|| {
                job.timeline
                    .iter()
                    .rev()
                    .find_map(|entry| entry.error.clone())
            });
    }
}

impl PostgresEngine {
    pub(crate) async fn get_job_impl(&self, id: &CompactJobId) -> XResult<Option<Job>> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT payload, state, result, error FROM bunqueue_jobs WHERE namespace = $1 AND id = $2",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        match row {
            Some(r) => {
                let payload: Vec<u8> = r.get(0);
                let state: String = r.get(1);
                let res: Option<Vec<u8>> = r.get(2);
                let err: Option<String> = r.get(3);
                let mut job = decode_pg_job(&payload)?;
                enrich_pg_job_view(&mut job, JobState::from_str_opt(&state), res, err);
                Ok(Some(job))
            }
            None => Ok(None),
        }
    }

    /// Match ONLY rows where `custom_id = $2` (never match rows with `custom_id IS NULL`).
    pub(crate) async fn get_job_by_custom_id_impl(&self, custom_id: &str) -> XResult<Option<Job>> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT payload, state, result, error FROM bunqueue_jobs
                 WHERE namespace = $1 AND custom_id = $2
                 ORDER BY created_at DESC, id DESC LIMIT 1",
                &[&self.config.namespace, &custom_id],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        match row {
            Some(r) => {
                let payload: Vec<u8> = r.get(0);
                let state: String = r.get(1);
                let res: Option<Vec<u8>> = r.get(2);
                let err: Option<String> = r.get(3);
                let mut job = decode_pg_job(&payload)?;
                enrich_pg_job_view(&mut job, JobState::from_str_opt(&state), res, err);
                Ok(Some(job))
            }
            None => Ok(None),
        }
    }

    pub(crate) async fn get_state_impl(&self, id: &CompactJobId) -> XResult<JobState> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT state FROM bunqueue_jobs WHERE namespace = $1 AND id = $2",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        match row {
            Some(r) => {
                let s: String = r.get(0);
                Ok(JobState::from_str_opt(&s).unwrap_or(JobState::Unknown))
            }
            None => Ok(JobState::Unknown),
        }
    }

    pub(crate) async fn get_result_impl(&self, id: &CompactJobId) -> XResult<Option<Box<[u8]>>> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT result FROM bunqueue_completions WHERE namespace = $1 AND job_id = $2",
                &[&self.config.namespace, &id.to_string_owned()],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        // Preserves explicit `result: null` (`Some([0xc0])`) vs omitted (`None`).
        Ok(row
            .and_then(|r| r.get::<_, Option<Vec<u8>>>(0))
            .map(Vec::into_boxed_slice))
    }

    pub(crate) async fn get_jobs_impl(
        &self,
        queue: &str,
        states: Option<Vec<JobState>>,
        offset: usize,
        limit: usize,
        asc: bool,
    ) -> XResult<Vec<Job>> {
        let paused = self.is_paused_impl(queue).await?;
        let mut filter_all = true;
        let mut db_states: Vec<String> = Vec::new();
        if let Some(ref req) = states
            && !req.is_empty()
        {
            filter_all = false;
            for st in req {
                match st {
                    JobState::Waiting | JobState::Prioritized if paused => {
                        // On a paused queue, waiting/prioritized jobs are in the `paused` bucket!
                    }
                    JobState::Paused if paused => {
                        db_states.push("waiting".to_string());
                        db_states.push("prioritized".to_string());
                    }
                    JobState::Paused => {}
                    other => db_states.push(other.as_str().to_string()),
                }
            }
            if db_states.is_empty() {
                return Ok(Vec::new());
            }
        }

        let client = self.get_conn().await?;
        let dir = if asc { "ASC" } else { "DESC" };
        let sql = format!(
            "SELECT payload, state, result, error FROM bunqueue_jobs
             WHERE namespace = $1 AND queue = $2
               AND ($3::BOOLEAN OR state = ANY($4))
             ORDER BY created_at {dir}, id {dir}
             OFFSET $5 LIMIT $6"
        );
        let rows = client
            .query(
                &sql,
                &[
                    &self.config.namespace,
                    &queue,
                    &filter_all,
                    &db_states,
                    &(offset as i64),
                    &(limit as i64),
                ],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let payload: Vec<u8> = r.get(0);
            let st_s: String = r.get(1);
            let res: Option<Vec<u8>> = r.get(2);
            let err: Option<String> = r.get(3);
            let mut j = decode_pg_job(&payload)?;
            let eff_state = match JobState::from_str_opt(&st_s) {
                Some(JobState::Waiting | JobState::Prioritized) if paused => Some(JobState::Paused),
                other => other,
            };
            enrich_pg_job_view(&mut j, eff_state, res, err);
            out.push(j);
        }
        Ok(out)
    }

    pub(crate) async fn get_job_counts_impl(&self, queue: &str) -> XResult<JobCounts> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT state, COUNT(*) FROM bunqueue_jobs WHERE namespace = $1 AND queue = $2 GROUP BY state",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut counts = JobCounts::default();
        for r in rows {
            let st: String = r.get(0);
            let u = r.get::<_, i64>(1).max(0) as u64;
            match st.as_str() {
                "waiting" => counts.waiting = u,
                "prioritized" => counts.prioritized = u,
                "delayed" => counts.delayed = u,
                "active" => counts.active = u,
                "completed" => counts.completed = u,
                "failed" => counts.failed = u,
                "waiting-children" => counts.waiting_children = u,
                _ => {}
            }
        }
        if self.is_paused_impl(queue).await? {
            counts.paused = counts.waiting + counts.prioritized;
            counts.waiting = 0;
            counts.prioritized = 0;
        }
        Ok(counts)
    }

    pub(crate) async fn get_counts_per_priority_impl(
        &self,
        queue: &str,
    ) -> XResult<HashMap<String, u64>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT priority, COUNT(*) FROM bunqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND state IN ('waiting','prioritized')
                 GROUP BY priority",
                &[&self.config.namespace, &queue],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let mut map = HashMap::new();
        for r in rows {
            let p: f64 = r.get(0);
            let c: i64 = r.get(1);
            let k = if p.fract() == 0.0 {
                (p as i64).to_string()
            } else {
                p.to_string()
            };
            map.insert(k, c.max(0) as u64);
        }
        Ok(map)
    }

    pub(crate) async fn count_impl(&self, queue: &str) -> XResult<u64> {
        let client = self.get_conn().await?;
        let c: i64 = client
            .query_one(
                "SELECT COUNT(*) FROM bunqueue_jobs
                 WHERE namespace = $1 AND queue = $2 AND state IN ('waiting','prioritized','delayed','waiting-children')",
                &[&self.config.namespace, &queue],
            )
            .await
            .map(|r| r.get(0))
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(c.max(0) as u64)
    }

    pub(crate) async fn get_progress_impl(
        &self,
        id: &CompactJobId,
    ) -> XResult<(u8, Option<String>)> {
        let Some(job) = self.get_job_impl(id).await? else {
            return Err(XQueueError::not_found("Job not found"));
        };
        let st = job.state.unwrap_or(JobState::Unknown);
        if st != JobState::Active {
            return Err(XQueueError::domain(
                format!("Job is not active (current state: {})", st.as_str()),
                Some(ErrorCode::JobNotInState),
            ));
        }
        Ok((job.progress, job.progress_message))
    }
}
