//! Single-statement PostgreSQL `UNNEST` bulk insert fast path for plain `PUSHB` batches.
//! Falls back seamlessly to per-job `insert_job_tx` when dedup, customId, dependencies,
//! tags, parent links, or `groupMaxSize` checks are present.

use super::PostgresEngine;
use super::codec::{build_job_from_input, encode_pg_job};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CompactJobId, JobInput, JobState};

const UNNEST_INSERT_SQL: &str = "\
INSERT INTO xqueue_jobs (\
    namespace, id, queue, payload, state, run_at, created_at, \
    attempts, max_attempts, ttl, timeout, priority, lifo, group_id, \
    weight, tags, unique_key, unique_expires_at, custom_id, parent_id\
) \
SELECT \
    $1, u.id, $2, u.payload, u.state, u.run_at, u.created_at, \
    0, u.max_attempts, u.ttl, u.timeout, u.priority, u.lifo, u.group_id, \
    u.weight, '{}'::text[], NULL, NULL, NULL, NULL \
FROM UNNEST(\
    $3::text[], $4::bytea[], $5::text[], $6::bigint[], $7::bigint[], \
    $8::integer[], $9::bigint[], $10::bigint[], $11::double precision[], \
    $12::boolean[], $13::text[], $14::bigint[]\
) AS u(\
    id, payload, state, run_at, created_at, \
    max_attempts, ttl, timeout, priority, \
    lifo, group_id, weight\
)";

pub(super) fn is_plain_pg_batch(prepared: &[(CompactJobId, Option<usize>, JobInput)]) -> bool {
    prepared.len() > 1
        && prepared.iter().all(|(_, gm, inp)| {
            gm.is_none()
                && inp.custom_id.is_none()
                && inp.unique_key.is_none()
                && inp.debounce_id.is_none()
                && inp.depends_on.is_empty()
                && inp.tags.is_empty()
                && inp.parent_id.is_none()
        })
}

impl PostgresEngine {
    /// Insert a plain batch of jobs into `xqueue_jobs` with ONE single `UNNEST` statement
    /// and a cached prepared statement per pooled connection (eliminates N SQL round-trips).
    pub(super) async fn push_batch_unnest(
        &self,
        queue: &str,
        prepared: Vec<(CompactJobId, Option<usize>, JobInput)>,
        now: i64,
    ) -> XResult<Vec<CompactJobId>> {
        let n = prepared.len();
        let mut ids = Vec::with_capacity(n);
        let mut id_strs = Vec::with_capacity(n);
        let mut payloads = Vec::with_capacity(n);
        let mut states = Vec::with_capacity(n);
        let mut run_ats = Vec::with_capacity(n);
        let mut created_ats = Vec::with_capacity(n);
        let mut max_attempts = Vec::with_capacity(n);
        let mut ttls = Vec::with_capacity(n);
        let mut timeouts = Vec::with_capacity(n);
        let mut priorities = Vec::with_capacity(n);
        let mut lifos = Vec::with_capacity(n);
        let mut group_ids = Vec::with_capacity(n);
        let mut weights = Vec::with_capacity(n);

        for (id, _, inp) in prepared {
            let job = build_job_from_input(queue, id, inp, now);
            id_strs.push(job.id.to_string_owned());
            payloads.push(encode_pg_job(&job));
            states.push(job.state.unwrap_or(JobState::Waiting).as_str().to_string());
            run_ats.push(job.run_at);
            created_ats.push(job.created_at);
            max_attempts.push(job.max_attempts as i32);
            ttls.push(job.ttl);
            timeouts.push(job.timeout);
            priorities.push(job.priority);
            lifos.push(job.lifo);
            group_ids.push(job.group_id);
            weights.push(job.weight.unwrap_or(1) as i64);
            ids.push(job.id);
        }

        let mut client = self.get_conn().await?;
        let stmt = client
            .prepare_cached(UNNEST_INSERT_SQL)
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let notify_stmt = client
            .prepare_cached("SELECT pg_notify('xqueue_jobs_changed', $1)")
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;

        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.execute(
            &stmt,
            &[
                &self.config.namespace,
                &queue,
                &id_strs,
                &payloads,
                &states,
                &run_ats,
                &created_ats,
                &max_attempts,
                &ttls,
                &timeouts,
                &priorities,
                &lifos,
                &group_ids,
                &weights,
            ],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.execute(&notify_stmt, &[&queue])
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
