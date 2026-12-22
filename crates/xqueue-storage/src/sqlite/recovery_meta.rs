//! SQLite startup recovery loader for queue/group state, crons, and flow failures.

use super::codec::{CronOptionsBlob, decode_json_blob};
use rusqlite::Connection;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{
    CompactJobId, CronJob, DlqConfig, FlowFailureMode, FlowFailureRecord, StallConfig,
};
use xqueue_engine::persistence::{PersistedGroupState, PersistedQueueState, RecoverySnapshot};

pub(crate) fn load_recovery_meta(conn: &Connection, snap: &mut RecoverySnapshot) -> XResult<()> {
    // Queue state
    {
        let mut stmt = conn
            .prepare("SELECT name, paused, rate_limit, concurrency_limit, concurrency_expires_at, rate_limit_duration, rate_limit_expires_at, stall_enabled, stall_interval, max_stalls, stall_grace_period, dlq_config FROM queue_state")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                let se: Option<i64> = r.get(7)?;
                let stall = se.map(|enabled| StallConfig {
                    enabled: enabled != 0,
                    stall_interval: r.get::<_, Option<i64>>(8).ok().flatten().unwrap_or(30_000),
                    max_stalls: r.get::<_, Option<i64>>(9).ok().flatten().unwrap_or(3) as u32,
                    grace_period: r.get::<_, Option<i64>>(10).ok().flatten().unwrap_or(5_000),
                });
                let dlq_raw: Option<Vec<u8>> = r.get(11)?;
                Ok(PersistedQueueState {
                    name: r.get(0)?,
                    paused: r.get::<_, i64>(1)? != 0,
                    rate_limit: r.get::<_, Option<i64>>(2)?.map(|v| v as u64),
                    concurrency_limit: r.get::<_, Option<i64>>(3)?.map(|v| v as usize),
                    concurrency_expires_at: r.get(4)?,
                    rate_limit_duration: r.get(5)?,
                    rate_limit_expires_at: r.get(6)?,
                    stall_config: stall,
                    dlq_config: decode_json_blob::<DlqConfig>(dlq_raw),
                })
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.queue_states
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    // Group state
    {
        let mut stmt = conn
            .prepare("SELECT queue, group_id, rate_limit, rate_duration, concurrency_limit, concurrency_expires_at, paused FROM group_state")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                Ok(PersistedGroupState {
                    queue: r.get(0)?,
                    group_id: r.get(1)?,
                    rate_limit: r.get::<_, Option<i64>>(2)?.map(|v| v as u64),
                    rate_duration: r.get(3)?,
                    concurrency_limit: r.get::<_, Option<i64>>(4)?.map(|v| v as usize),
                    concurrency_expires_at: r.get(5)?,
                    paused: r.get::<_, i64>(6)? != 0,
                })
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.group_states
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    // Crons
    {
        let mut stmt = conn
            .prepare("SELECT name, queue, job_name, data, schedule, repeat_every, priority, next_run, executions, max_limit, timezone, unique_key, dedup, skip_missed_on_restart, skip_if_no_worker, prevent_overlap, job_options FROM cron_jobs")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                let dedup_raw: Option<Vec<u8>> = r.get(12)?;
                let opts_raw: Option<Vec<u8>> = r.get(16)?;
                let decoded_opts: Option<CronOptionsBlob> = decode_json_blob(opts_raw);
                let (job_options, start_date, end_date, scheduler_key) = match decoded_opts {
                    Some(b) => (
                        b.job_options,
                        b.meta.start_date,
                        b.meta.end_date,
                        b.meta.scheduler_key,
                    ),
                    None => (None, None, None, None),
                };
                Ok(CronJob {
                    name: r.get(0)?,
                    queue: r.get(1)?,
                    job_name: r
                        .get::<_, Option<String>>(2)?
                        .unwrap_or_else(|| "default".to_string()),
                    data_msgpack: r.get::<_, Vec<u8>>(3)?.into_boxed_slice(),
                    schedule: r.get(4)?,
                    repeat_every: r.get(5)?,
                    priority: r.get::<_, i64>(6)? as f64,
                    next_run: r.get(7)?,
                    executions: r.get::<_, i64>(8)?.max(0) as u64,
                    max_limit: r.get::<_, Option<i64>>(9)?.map(|v| v as u64),
                    timezone: r.get(10)?,
                    unique_key: r.get(11)?,
                    dedup: decode_json_blob(dedup_raw),
                    skip_missed_on_restart: r.get::<_, i64>(13)? != 0,
                    skip_if_no_worker: r.get::<_, i64>(14)? != 0,
                    prevent_overlap: r.get::<_, i64>(15)? != 0,
                    job_options,
                    start_date,
                    end_date,
                    scheduler_key,
                })
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.crons
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    // Flow failures outbox
    {
        let mut stmt = conn
            .prepare("SELECT parent_id, child_id, child_queue, mode, error, created_at FROM flow_failures ORDER BY created_at ASC")
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        let rows = stmt
            .query_map([], |r| {
                let mode_s: String = r.get(3)?;
                let mode = match mode_s.as_str() {
                    "fail" => FlowFailureMode::Fail,
                    "continue" => FlowFailureMode::Continue,
                    "ignore" => FlowFailureMode::Ignore,
                    _ => FlowFailureMode::Remove,
                };
                Ok(FlowFailureRecord {
                    parent_id: CompactJobId::from_str_smart(&r.get::<_, String>(0)?),
                    child_id: CompactJobId::from_str_smart(&r.get::<_, String>(1)?),
                    child_queue: r.get(2)?,
                    mode,
                    error: r.get(4)?,
                    created_at: r.get(5)?,
                })
            })
            .map_err(|e| XQueueError::Storage(e.to_string()))?;
        for r in rows {
            snap.flow_failures
                .push(r.map_err(|e| XQueueError::Storage(e.to_string()))?);
        }
    }

    Ok(())
}
