//! Worker registration/heartbeat, storage status, and memory compaction handlers.

use super::DispatchContext;
use super::parse::{get_str, map_get, parse_safe_int};
use super::reply::{DispatchReply, error_reply, json_data, json_error, json_ok};
use rmpv::Value;
use xqueue_core::now_ms;
use xqueue_core::validation::validate_worker_name;

fn parse_opt_nonneg_int(
    entries: &[(Value, Value)],
    key: &str,
    label: &str,
) -> Result<Option<i64>, String> {
    match map_get(entries, key) {
        None | Some(Value::Nil) => Ok(None),
        Some(v) => match parse_safe_int(v) {
            Some(n) if n >= 0 => Ok(Some(n)),
            _ => Err(format!("{label} must be a non-negative integer")),
        },
    }
}

fn parse_opt_str_max(
    entries: &[(Value, Value)],
    key: &str,
    label: &str,
    max_len: usize,
) -> Result<Option<String>, String> {
    match map_get(entries, key) {
        None | Some(Value::Nil) => Ok(None),
        Some(v) => match v.as_str() {
            Some(s) if s.len() <= max_len => Ok(Some(s.to_string())),
            _ => Err(format!("{label} must be a string (max {max_len} chars)")),
        },
    }
}

pub(super) async fn handle(
    cmd: &str,
    entries: &[(Value, Value)],
    ctx: &DispatchContext,
    req_id: Option<&str>,
) -> DispatchReply {
    let b = &ctx.backend;
    match cmd {
        "Heartbeat" => {
            let Some(id_str) = get_str(entries, "id").filter(|s| !s.is_empty()) else {
                return json_error("Worker ID must be a non-empty string", req_id);
            };
            let active = match parse_opt_nonneg_int(entries, "activeJobs", "activeJobs") {
                Ok(v) => v.map(|n| n as u64),
                Err(m) => return json_error(m, req_id),
            };
            let processed = match parse_opt_nonneg_int(entries, "processed", "processed") {
                Ok(v) => v.map(|n| n as u64),
                Err(m) => return json_error(m, req_id),
            };
            let failed = match parse_opt_nonneg_int(entries, "failed", "failed") {
                Ok(v) => v.map(|n| n as u64),
                Err(m) => return json_error(m, req_id),
            };
            match b.worker_heartbeat(id_str, active, processed, failed).await {
                Ok(true) => json_data(serde_json::json!({ "ok": true }), req_id),
                Ok(false) => json_error("Worker not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "RegisterWorker" => {
            let Some(name) = get_str(entries, "name") else {
                return json_error(
                    "Worker name must be a non-empty string (max 256 chars)",
                    req_id,
                );
            };
            if let Err(e) = validate_worker_name(name) {
                return error_reply(e, req_id);
            }
            let Some(Value::Array(raw_q)) = map_get(entries, "queues") else {
                return json_error("Worker queues must be an array of valid queue names", req_id);
            };
            if raw_q.len() > 1_000 {
                return json_error("Worker queues must be an array of valid queue names", req_id);
            }
            let mut queues = Vec::with_capacity(raw_q.len());
            for item in raw_q {
                let Some(s) = item.as_str().filter(|s| !s.is_empty() && s.len() <= 256) else {
                    return json_error(
                        "Worker queues must contain non-empty strings (max 256 chars)",
                        req_id,
                    );
                };
                queues.push(s.to_string());
            }
            let conc = match parse_opt_nonneg_int(entries, "concurrency", "Worker concurrency") {
                Ok(v) => v.unwrap_or(1) as usize,
                Err(m) => return json_error(m, req_id),
            };
            let worker_id = match parse_opt_str_max(entries, "workerId", "Worker ID", 256) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let hostname = match parse_opt_str_max(entries, "hostname", "Worker hostname", 256) {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            let pid = match parse_opt_nonneg_int(entries, "pid", "Worker pid") {
                Ok(Some(n)) if n <= u32::MAX as i64 => Some(n as u32),
                Ok(Some(_)) => {
                    return json_error("Worker pid must be a non-negative integer", req_id);
                }
                Ok(None) => None,
                Err(m) => return json_error(m, req_id),
            };
            let started_at = match parse_opt_nonneg_int(entries, "startedAt", "Worker startedAt") {
                Ok(v) => v,
                Err(m) => return json_error(m, req_id),
            };
            match b
                .register_worker(
                    worker_id,
                    name.trim().to_string(),
                    queues,
                    conc,
                    hostname,
                    pid,
                    started_at,
                    ctx.client_id.clone(),
                )
                .await
            {
                Ok(w) => json_data(
                    serde_json::json!({
                        "workerId": w.id, "name": w.name, "queues": w.queues,
                        "concurrency": w.concurrency, "hostname": w.hostname, "pid": w.pid,
                        "status": "active", "registeredAt": w.registered_at,
                        "lastSeen": w.last_seen, "activeJobs": w.active_jobs,
                        "processedJobs": w.processed_jobs, "failedJobs": w.failed_jobs,
                        "currentJob": w.current_job,
                    }),
                    req_id,
                ),
                Err(e) => error_reply(e, req_id),
            }
        }
        "UnregisterWorker" => {
            let Some(wid) = get_str(entries, "workerId") else {
                return json_error("workerId is required", req_id);
            };
            match b.unregister_worker(wid).await {
                Ok(true) => json_data(serde_json::json!({ "removed": true }), req_id),
                Ok(false) => json_error("Worker not found", req_id),
                Err(e) => error_reply(e, req_id),
            }
        }
        "ListWorkers" => match b.list_workers().await {
            Ok(list) => {
                let now = now_ms();
                let (mut active_cnt, mut total_proc, mut total_fail, mut active_jobs, mut conc_slots) =
                    (0usize, 0u64, 0u64, 0u64, 0usize);
                let workers: Vec<serde_json::Value> = list
                    .iter()
                    .map(|(w, is_act)| {
                        if *is_act { active_cnt += 1; conc_slots += w.concurrency; }
                        total_proc += w.processed_jobs;
                        total_fail += w.failed_jobs;
                        active_jobs += w.active_jobs;
                        serde_json::json!({
                            "id": w.id, "name": w.name, "queues": w.queues,
                            "concurrency": w.concurrency, "hostname": w.hostname, "pid": w.pid,
                            "status": if *is_act { "active" } else { "stale" },
                            "registeredAt": w.registered_at, "lastSeen": w.last_seen,
                            "activeJobs": w.active_jobs, "processedJobs": w.processed_jobs,
                            "failedJobs": w.failed_jobs, "currentJob": w.current_job,
                            "uptime": now.saturating_sub(w.registered_at).max(0),
                        })
                    })
                    .collect();
                json_data(
                    serde_json::json!({
                        "workers": workers,
                        "stats": {
                            "total": list.len(), "active": active_cnt,
                            "totalProcessed": total_proc, "totalFailed": total_fail,
                            "activeJobs": active_jobs, "concurrencySlots": conc_slots,
                        }
                    }),
                    req_id,
                )
            }
            Err(e) => error_reply(e, req_id),
        },
        "StorageStatus" => match b.storage_status().await {
            Ok(st) => json_data(
                serde_json::json!({
                    "diskFull": st.disk_full, "error": st.error, "since": st.since,
                }),
                req_id,
            ),
            Err(e) => error_reply(e, req_id),
        },
        "CompactMemory" => match b.compact_memory().await {
            Ok(()) => json_ok(req_id),
            Err(e) => error_reply(e, req_id),
        },
        _ => unreachable!(),
    }
}
