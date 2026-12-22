//! PostgreSQL scheduled cron persistence, `immediately: true` firing, and 1s background tick loop.

use super::PostgresEngine;
use super::codec::build_job_from_input;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CronBackoff, CronJob, JobInput, generate_job_id, now_ms};
use xqueue_engine::cron::{compute_initial_cron_run, compute_next_cron_run_after};

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct PgCronEnvelope {
    cron: CronJob,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    data_b64: Option<String>,
}

pub(crate) fn encode_pg_cron(cron: &CronJob) -> XResult<Vec<u8>> {
    use base64::Engine;
    let env = PgCronEnvelope {
        cron: cron.clone(),
        data_b64: Some(base64::engine::general_purpose::STANDARD.encode(&cron.data_msgpack)),
    };
    encode_js_safe_value(&json_to_rmpv(
        &serde_json::to_value(&env).unwrap_or(serde_json::Value::Null),
    ))
}

pub(crate) fn decode_pg_cron(bytes: &[u8]) -> Option<CronJob> {
    use base64::Engine;
    let val = msgpack_bytes_to_json(bytes);
    if let Ok(env) = serde_json::from_value::<PgCronEnvelope>(val.clone()) {
        let mut cron = env.cron;
        if let Some(b64) = env.data_b64
            && let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64)
        {
            cron.data_msgpack = raw.into_boxed_slice();
        }
        return Some(cron);
    }
    serde_json::from_value::<CronJob>(val).ok()
}

pub(crate) fn build_pg_cron_job_input(cron: &CronJob) -> JobInput {
    let mut inp = JobInput {
        name: cron.job_name.clone(),
        data_msgpack: if cron.data_msgpack.is_empty() {
            vec![0xc0].into_boxed_slice()
        } else {
            cron.data_msgpack.clone()
        },
        priority: cron.priority,
        unique_key: cron.unique_key.clone().or_else(|| {
            if cron.prevent_overlap {
                Some(format!("cron:{}", cron.name))
            } else {
                None
            }
        }),
        dedup: cron.dedup.clone(),
        cron_name: Some(cron.name.clone()),
        ..Default::default()
    };
    if let Some(ref jo) = cron.job_options {
        if let Some(ma) = jo.max_attempts {
            inp.max_attempts = ma;
        }
        if let Some(ref b) = jo.backoff {
            match b {
                CronBackoff::FixedMs(ms) => inp.backoff = *ms,
                CronBackoff::Config(cfg) => {
                    inp.backoff = cfg.delay;
                    inp.backoff_config = Some(cfg.clone());
                }
            }
        }
        if let Some(ref bc) = jo.backoff_config {
            inp.backoff = bc.delay;
            inp.backoff_config = Some(bc.clone());
        }
        if let Some(to) = jo.timeout {
            inp.timeout = Some(to);
        }
        if let Some(d) = jo.delay {
            inp.delay = d;
        }
        if let Some(st) = jo.stall_timeout {
            inp.stall_timeout = Some(st);
        }
        if let Some(ref roc) = jo.remove_on_complete {
            inp.remove_on_complete = roc.clone();
        }
        if let Some(ref rof) = jo.remove_on_fail {
            inp.remove_on_fail = rof.clone();
        }
    }
    inp
}

impl PostgresEngine {
    pub(crate) async fn has_active_worker_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        now: i64,
    ) -> bool {
        let cutoff = now.saturating_sub(30_000);
        tx.query_one(
            "SELECT EXISTS (
                SELECT 1 FROM bunqueue_workers
                WHERE namespace = $1 AND $2 = ANY(queues) AND last_seen > $3
             )",
            &[&self.config.namespace, &queue, &cutoff],
        )
        .await
        .map(|r| r.get(0))
        .unwrap_or(false)
    }

    pub(crate) async fn has_live_overlap_tx(
        &self,
        tx: &tokio_postgres::Transaction<'_>,
        queue: &str,
        unique_key: &str,
        now: i64,
    ) -> bool {
        tx.query_one(
            "SELECT EXISTS (
                SELECT 1 FROM bunqueue_jobs
                WHERE namespace = $1 AND queue = $2 AND unique_key = $3
                  AND state IN ('waiting','prioritized','delayed','waiting-children','active')
                  AND (unique_expires_at IS NULL OR unique_expires_at > $4)
             )",
            &[&self.config.namespace, &queue, &unique_key, &now],
        )
        .await
        .map(|r| r.get(0))
        .unwrap_or(false)
    }

    pub(crate) async fn add_cron_impl(
        &self,
        mut cron: CronJob,
        immediately: bool,
    ) -> XResult<CronJob> {
        xqueue_core::validation::validate_queue_name(&cron.queue)?;
        let mut client = self.get_conn().await?;
        let tx = client
            .transaction()
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let existing = tx
            .query_opt(
                "SELECT executions FROM bunqueue_crons WHERE namespace = $1 AND name = $2 FOR UPDATE",
                &[&self.config.namespace, &cron.name],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let now: i64 = tx
            .query_one(
                "SELECT floor(extract(epoch from clock_timestamp()) * 1000)::bigint",
                &[],
            )
            .await
            .map(|r| r.get(0))
            .unwrap_or_else(|_| now_ms());
        let is_new = existing.is_none();
        if let Some(row) = existing {
            cron.executions = row.get::<_, i64>(0).max(0) as u64;
        }
        cron.next_run = compute_initial_cron_run(&cron, now, immediately, is_new)?;

        let mut fired_queue: Option<String> = None;
        let can_fire_now = immediately
            && is_new
            && cron.next_run > 0
            && cron.next_run <= now
            && cron.start_date.is_none_or(|sd| sd <= now)
            && cron.end_date.is_none_or(|ed| now <= ed)
            && cron.max_limit.is_none_or(|m| cron.executions < m);

        if can_fire_now {
            let skip_no_worker = cron.skip_if_no_worker
                && !self.has_active_worker_tx(&tx, &cron.queue, now).await;
            let inp = build_pg_cron_job_input(&cron);
            let overlap = cron.prevent_overlap
                && match inp.unique_key.as_deref() {
                    Some(uk) => self.has_live_overlap_tx(&tx, &cron.queue, uk, now).await,
                    None => false,
                };
            if !skip_no_worker && !overlap {
                let job = build_job_from_input(&cron.queue, generate_job_id(), inp, now);
                let _ = self.insert_job_tx(&tx, &job, now, None, None).await?;
                cron.executions += 1;
                fired_queue = Some(cron.queue.clone());
                let _ = tx
                    .execute("SELECT pg_notify('bunqueue_jobs_changed', $1)", &[&cron.queue])
                    .await;
            }
            cron.next_run = if cron.max_limit.is_some_and(|m| cron.executions >= m) {
                0
            } else {
                compute_next_cron_run_after(&cron, now, now)?
            };
        }

        let bytes = encode_pg_cron(&cron)?;
        tx.execute(
            "INSERT INTO bunqueue_crons(namespace, name, payload, next_run, executions, max_limit)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT(namespace, name) DO UPDATE SET
               payload = excluded.payload, next_run = excluded.next_run,
               executions = excluded.executions, max_limit = excluded.max_limit",
            &[
                &self.config.namespace,
                &cron.name,
                &bytes,
                &cron.next_run,
                &(cron.executions as i64),
                &cron.max_limit.map(|v| v as i64),
            ],
        )
        .await
        .map_err(|e| XQueueError::Storage(e.to_string()))?;
        tx.commit().await.map_err(|e| XQueueError::Storage(e.to_string()))?;
        if let Some(q) = fired_queue {
            self.throughput.inc_push(1);
            self.waiters.notify(&q, 1);
        }
        Ok(cron)
    }

    pub(crate) async fn get_cron_impl(&self, name: &str) -> XResult<Option<CronJob>> {
        let client = self.get_conn().await?;
        let row = client
            .query_opt(
                "SELECT payload, next_run, executions FROM bunqueue_crons WHERE namespace = $1 AND name = $2",
                &[&self.config.namespace, &name],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(row.and_then(|r| {
            let mut c = decode_pg_cron(&r.get::<_, Vec<u8>>(0))?;
            c.next_run = r.get(1);
            c.executions = r.get::<_, i64>(2).max(0) as u64;
            Some(c)
        }))
    }

    pub(crate) async fn delete_cron_impl(&self, name: &str) -> XResult<bool> {
        let client = self.get_conn().await?;
        let n = client
            .execute(
                "DELETE FROM bunqueue_crons WHERE namespace = $1 AND name = $2",
                &[&self.config.namespace, &name],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(n > 0)
    }

    pub(crate) async fn list_crons_impl(&self) -> XResult<Vec<CronJob>> {
        let client = self.get_conn().await?;
        let rows = client
            .query(
                "SELECT payload, next_run, executions FROM bunqueue_crons WHERE namespace = $1 ORDER BY name ASC",
                &[&self.config.namespace],
            )
            .await
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let mut c = decode_pg_cron(&r.get::<_, Vec<u8>>(0))?;
                c.next_run = r.get(1);
                c.executions = r.get::<_, i64>(2).max(0) as u64;
                Some(c)
            })
            .collect())
    }
}
