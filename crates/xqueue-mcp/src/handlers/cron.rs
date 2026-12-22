//! MCP handlers for the `cron` toolset (4 tools) matching `cronTools.ts` & `cronOptions.ts`.

use super::{
    McpContext, arg_i64, arg_str, arg_u64, parse_backoff_value, parse_dedup_fields,
    parse_keep_jobs, req_str,
};
use serde_json::{Map, Value, json};
use xqueue_client::ClientTransport;
use xqueue_core::codec::{encode_js_safe_value, json_to_rmpv, msgpack_bytes_to_json};
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{CronBackoff, CronJob, CronJobOptions};

fn parse_cron_job_options(args: &Map<String, Value>) -> XResult<Option<CronJobOptions>> {
    let src = args
        .get("jobOptions")
        .and_then(Value::as_object)
        .unwrap_or(args);
    let max_attempts = src
        .get("maxAttempts")
        .or_else(|| src.get("attempts"))
        .and_then(Value::as_u64)
        .map(|n| n as u32);
    let (backoff_num, backoff_config) = match src.get("backoff") {
        Some(v) if !v.is_null() => parse_backoff_value(v)?,
        _ => (None, None),
    };
    let backoff = match (&backoff_config, backoff_num) {
        (Some(cfg), _) => Some(CronBackoff::Config(cfg.clone())),
        (None, Some(ms)) => Some(CronBackoff::FixedMs(ms)),
        (None, None) => None,
    };
    let timeout = arg_i64(src, "timeout");
    let delay = arg_i64(src, "delay");
    let stall_timeout = arg_i64(src, "stallTimeout");
    let remove_on_complete = match src.get("removeOnComplete") {
        Some(v) if !v.is_null() => Some(parse_keep_jobs(v, "removeOnComplete")?),
        _ => None,
    };
    let remove_on_fail = match src.get("removeOnFail") {
        Some(v) if !v.is_null() => Some(parse_keep_jobs(v, "removeOnFail")?),
        _ => None,
    };
    let opts = CronJobOptions {
        max_attempts,
        backoff,
        backoff_config,
        timeout,
        delay,
        stall_timeout,
        remove_on_complete,
        remove_on_fail,
    };
    if opts == CronJobOptions::default() {
        Ok(None)
    } else {
        Ok(Some(opts))
    }
}

impl McpContext {
    pub(super) async fn dispatch_cron(
        &self,
        name: &str,
        args: &Map<String, Value>,
    ) -> Option<XResult<Value>> {
        let res = match name {
            "bunqueue_add_cron" => self.handle_add_cron(args).await,
            "bunqueue_list_crons" => match &self.transport {
                ClientTransport::Embedded(b) => async {
                    let crons: Vec<Value> = b.list_crons().await?.into_iter().map(cron_view).collect();
                    Ok(json!({ "count": crons.len(), "crons": crons }))
                }
                .await,
                ClientTransport::Tcp(_) => self.send_broker_cmd(json!({ "cmd": "CronList" })).await,
            },
            "bunqueue_get_cron" => async {
                let cname = req_str(args, "name")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        let c = b.get_cron(cname).await?;
                        Ok(json!({ "cron": c.map(cron_view) }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "CronGet", "name": cname })).await
                    }
                }
            }
            .await,
            "bunqueue_delete_cron" => async {
                let cname = req_str(args, "name")?;
                match &self.transport {
                    ClientTransport::Embedded(b) => {
                        Ok(json!({ "success": b.delete_cron(cname).await?, "deleted": true, "name": cname }))
                    }
                    ClientTransport::Tcp(c) => {
                        c.send(json!({ "cmd": "CronDelete", "name": cname })).await?;
                        Ok(json!({ "success": true, "deleted": true, "name": cname }))
                    }
                }
            }
            .await,
            _ => return None,
        };
        Some(res)
    }

    async fn handle_add_cron(&self, args: &Map<String, Value>) -> XResult<Value> {
        let cname = req_str(args, "name")?;
        let queue = req_str(args, "queue")?;
        let jname = arg_str(args, "jobName").unwrap_or("default");
        let data = args.get("data").cloned().unwrap_or(Value::Null);
        let schedule = arg_str(args, "schedule").map(ToString::to_string);
        let repeat_every = arg_i64(args, "repeatEvery");
        let timezone = arg_str(args, "timezone").map(ToString::to_string);
        if let Some(ref tz) = timezone {
            if schedule.is_none() {
                return Err(XQueueError::Validation(
                    "timezone applies only to a cron pattern: set schedule, or omit timezone"
                        .into(),
                ));
            }
            if tz.parse::<chrono_tz::Tz>().is_err() {
                return Err(XQueueError::Validation(format!(
                    "Unknown time zone '{tz}': use an IANA name such as \"Europe/Rome\""
                )));
            }
        }
        let priority = args.get("priority").and_then(Value::as_f64).unwrap_or(0.0);
        let max_limit = arg_u64(args, "maxLimit");
        let immediately = args
            .get("immediately")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let prevent_overlap = args
            .get("preventOverlap")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let skip_missed = args
            .get("skipMissedOnRestart")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let skip_no_worker = args
            .get("skipIfNoWorker")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let (unique_key, dedup) = parse_dedup_fields(args)?;
        let job_options = parse_cron_job_options(args)?;

        match &self.transport {
            ClientTransport::Embedded(b) => {
                let data_mp = encode_js_safe_value(&json_to_rmpv(&data))?.into_boxed_slice();
                let cron = CronJob {
                    name: cname.to_string(),
                    job_name: jname.to_string(),
                    queue: queue.to_string(),
                    data_msgpack: data_mp,
                    schedule,
                    repeat_every,
                    priority,
                    timezone,
                    next_run: 0,
                    executions: 0,
                    max_limit,
                    unique_key,
                    dedup,
                    skip_missed_on_restart: skip_missed,
                    skip_if_no_worker: skip_no_worker,
                    prevent_overlap,
                    job_options,
                    start_date: arg_i64(args, "startDate"),
                    end_date: arg_i64(args, "endDate"),
                    scheduler_key: Some(cname.to_string()),
                };
                let saved = b.add_cron(cron, immediately).await?;
                Ok(json!({ "success": true, "cron": cron_view(saved) }))
            }
            ClientTransport::Tcp(c) => {
                let mut cmd = json!({
                    "cmd": "Cron",
                    "name": cname,
                    "jobName": jname,
                    "queue": queue,
                    "data": data,
                    "priority": priority,
                    "immediately": immediately,
                    "preventOverlap": prevent_overlap,
                    "skipMissedOnRestart": skip_missed,
                    "skipIfNoWorker": skip_no_worker,
                    "schedulerKey": cname,
                });
                if let Some(s) = schedule {
                    cmd["schedule"] = json!(s);
                }
                if let Some(e) = repeat_every {
                    cmd["repeatEvery"] = json!(e);
                }
                if let Some(tz) = timezone {
                    cmd["timezone"] = json!(tz);
                }
                if let Some(ml) = max_limit {
                    cmd["maxLimit"] = json!(ml);
                }
                if let Some(uk) = unique_key {
                    cmd["uniqueKey"] = json!(uk);
                }
                if let Some(d) = dedup {
                    cmd["dedup"] = serde_json::to_value(d).unwrap_or_default();
                }
                if let Some(jo) = job_options {
                    cmd["jobOptions"] = serde_json::to_value(jo).unwrap_or_default();
                }
                let r = c.send(cmd).await?;
                Ok(json!({ "success": true, "cron": r.get("cron").cloned().unwrap_or(r) }))
            }
        }
    }
}

fn cron_view(c: CronJob) -> Value {
    json!({
        "name": c.name,
        "jobName": c.job_name,
        "queue": c.queue,
        "data": msgpack_bytes_to_json(&c.data_msgpack),
        "schedule": c.schedule,
        "repeatEvery": c.repeat_every,
        "priority": c.priority,
        "timezone": c.timezone,
        "maxLimit": c.max_limit,
        "preventOverlap": c.prevent_overlap,
        "skipMissedOnRestart": c.skip_missed_on_restart,
        "skipIfNoWorker": c.skip_if_no_worker,
        "jobOptions": c.job_options,
        "nextRun": c.next_run,
        "executions": c.executions,
    })
}
