//! Snapshot item mappers (jobs, DLQ entries, top errors, workers, crons) for `CloudSnapshot`.

use super::redact::filter_cloud_payload;
use std::collections::HashMap;
use xqueue_core::codec::msgpack_bytes_to_json;
use xqueue_core::{CronJob, DlqEntry, Job, JobState, WorkerInfo};

pub(super) fn map_snapshot_job(
    job: &Job,
    state: JobState,
    include_job_data: bool,
    redact_fields: &[String],
) -> serde_json::Value {
    let safe_data = filter_cloud_payload(
        msgpack_bytes_to_json(&job.data_msgpack),
        include_job_data,
        redact_fields,
    );
    let mut item = serde_json::json!({
        "id": job.id.to_string_owned(),
        "name": job.name,
        "queue": job.queue,
        "state": state.as_str(),
        "priority": job.priority,
        "createdAt": job.created_at,
        "runAt": job.run_at,
        "attempts": job.attempts,
        "maxAttempts": job.max_attempts,
        "backoff": job.backoff,
    });
    if let Some(m) = item.as_object_mut() {
        if let Some(d) = safe_data {
            m.insert("data".into(), d);
        }
        if let Some(s) = job.started_at {
            m.insert("startedAt".into(), serde_json::json!(s));
        }
        if let Some(c) = job.completed_at {
            m.insert("completedAt".into(), serde_json::json!(c));
        }
    }
    item
}

pub(super) fn map_snapshot_dlq_entry(
    entry: &DlqEntry,
    include_job_data: bool,
    redact_fields: &[String],
    err_map: &mut HashMap<String, (usize, String, i64)>,
) -> serde_json::Value {
    let msg = entry
        .error
        .clone()
        .unwrap_or_else(|| entry.reason.as_str().to_string());
    let e = err_map
        .entry(msg)
        .or_insert_with(|| (0, entry.job.queue.clone(), entry.entered_at));
    e.0 += 1;
    if entry.entered_at > e.2 {
        e.2 = entry.entered_at;
        e.1 = entry.job.queue.clone();
    }
    let job_data = filter_cloud_payload(
        msgpack_bytes_to_json(&entry.job.data_msgpack),
        include_job_data,
        redact_fields,
    );
    let mut de = serde_json::json!({
        "jobId": entry.job.id.to_string_owned(),
        "queue": entry.job.queue,
        "reason": entry.reason.as_str(),
        "error": entry.error,
        "enteredAt": entry.entered_at,
        "retryCount": entry.retry_count,
        "jobAttempts": entry.job.attempts,
        "jobMaxAttempts": entry.job.max_attempts,
        "jobCreatedAt": entry.job.created_at,
        "jobPriority": entry.job.priority,
        "attemptHistory": entry.attempts,
    });
    if let (Some(d), Some(m)) = (job_data, de.as_object_mut()) {
        m.insert("jobData".into(), d);
    }
    de
}

pub(super) fn map_top_errors(
    err_map: HashMap<String, (usize, String, i64)>,
) -> Vec<serde_json::Value> {
    let mut list: Vec<serde_json::Value> = err_map
        .into_iter()
        .map(|(message, (count, queue, last_seen))| {
            serde_json::json!({
                "message": message,
                "count": count,
                "queue": queue,
                "lastSeen": last_seen,
            })
        })
        .collect();
    list.sort_by(|a, b| {
        b["count"]
            .as_u64()
            .unwrap_or(0)
            .cmp(&a["count"].as_u64().unwrap_or(0))
    });
    list
}

pub(super) fn map_snapshot_workers(
    workers: &[(WorkerInfo, bool)],
    ts: i64,
) -> Vec<serde_json::Value> {
    workers
        .iter()
        .map(|(w, active)| {
            let total = w.processed_jobs + w.failed_jobs;
            let err_rate = if total > 0 {
                w.failed_jobs as f64 / total as f64
            } else {
                0.0
            };
            let util = if w.concurrency > 0 {
                w.active_jobs as f64 / w.concurrency as f64
            } else {
                0.0
            };
            let status = if !active {
                "stalled"
            } else if w.active_jobs > 0 {
                "active"
            } else {
                "idle"
            };
            serde_json::json!({
                "id": w.id,
                "name": w.name,
                "queues": w.queues,
                "concurrency": w.concurrency,
                "hostname": w.hostname,
                "pid": w.pid,
                "registeredAt": w.registered_at,
                "lastSeen": w.last_seen,
                "activeJobs": w.active_jobs,
                "processedJobs": w.processed_jobs,
                "failedJobs": w.failed_jobs,
                "uptime": ts.saturating_sub(w.registered_at).max(0),
                "status": status,
                "errorRate": (err_rate * 10_000.0).round() / 10_000.0,
                "utilization": (util * 10_000.0).round() / 10_000.0,
            })
        })
        .collect()
}

pub(super) fn map_snapshot_crons(
    crons: Vec<CronJob>,
    include_job_data: bool,
    redact_fields: &[String],
) -> Vec<serde_json::Value> {
    crons
        .into_iter()
        .map(|c| {
            let data = filter_cloud_payload(
                msgpack_bytes_to_json(&c.data_msgpack),
                include_job_data,
                redact_fields,
            );
            let mut v = serde_json::json!({
                "name": c.name,
                "queue": c.queue,
                "schedule": c.schedule,
                "repeatEvery": c.repeat_every,
                "nextRun": c.next_run,
                "executions": c.executions,
                "maxLimit": c.max_limit,
                "priority": c.priority,
                "timezone": c.timezone,
            });
            if let (Some(d), Some(m)) = (data, v.as_object_mut()) {
                m.insert("data".into(), d);
            }
            v
        })
        .collect()
}

pub(super) fn map_command_job(
    job: &Job,
    include_job_data: bool,
    redact_fields: &[String],
) -> serde_json::Value {
    let data = filter_cloud_payload(
        msgpack_bytes_to_json(&job.data_msgpack),
        include_job_data,
        redact_fields,
    );
    let state = if job.completed_at.is_some() {
        "completed"
    } else if job.started_at.is_some() {
        "active"
    } else if job.run_at > xqueue_core::now_ms() {
        "delayed"
    } else {
        "waiting"
    };
    let mut obj = serde_json::json!({
        "id": job.id.to_string_owned(),
        "name": job.name,
        "queueName": job.queue,
        "_queue": job.queue,
        "state": state,
        "_status": state,
        "priority": job.priority,
        "timestamp": job.created_at,
        "runAt": job.run_at,
        "attemptsMade": job.attempts,
        "maxAttempts": job.max_attempts,
        "backoff": job.backoff,
    });
    if let Some(m) = obj.as_object_mut() {
        if let Some(d) = data {
            m.insert("data".into(), serde_json::json!(d.to_string()));
        }
        if let Some(s) = job.started_at {
            m.insert("processedOn".into(), serde_json::json!(s));
        }
        if let Some(c) = job.completed_at {
            m.insert("finishedOn".into(), serde_json::json!(c));
        }
    }
    obj
}
