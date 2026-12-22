use super::parse_extras::{
    finalize_job_data_and_name, parse_dedup_value, parse_id_array, parse_string_array,
    parse_telemetry_value,
};
use super::parse_policy::{
    as_f64_strict, as_i64_strict, parse_backoff_value, parse_keep_jobs_policy,
};
use crate::codec::js_safe::rmpv_to_json;
use crate::error::{XQueueError, XResult};
use crate::id::CompactJobId;
use crate::types::{JobInput, RepeatConfig};
use crate::validation::validate_and_normalize_job_input;
use rmpv::Value;

/// Parse a `JobInput` from a decoded MessagePack map (handles both `PUSH` `jobId` & `PUSHB` `customId`,
/// plus legacy envelope `data.name` extraction when top-level `name` is omitted!).
pub fn parse_job_input_from_map(
    entries: &[(Value, Value)],
    raw_data_override: Option<&[u8]>,
    is_push_single: bool,
) -> XResult<JobInput> {
    let mut input = JobInput::default();
    let mut explicit_name: Option<String> = None;
    let mut data_val: Option<&Value> = None;

    for (k, v) in entries {
        let Some(ks) = k.as_str() else { continue };
        if v.is_nil() {
            if ks == "data" {
                data_val = Some(v);
            }
            continue;
        }
        match ks {
            "name" => {
                let s = v
                    .as_str()
                    .ok_or_else(|| XQueueError::validation("Job name must be a string"))?;
                explicit_name = Some(s.to_string());
            }
            "data" => {
                data_val = Some(v);
            }
            "priority" => {
                let p = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("priority must be a number"))?;
                input.priority = p;
            }
            "delay" => {
                let d = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("delay must be a number"))?;
                input.delay = crate::validation::clamp_duration_ms(d)?;
            }
            "maxAttempts" | "attempts" => {
                let a = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("maxAttempts must be a number"))?;
                if !a.is_finite() {
                    return Err(XQueueError::validation("maxAttempts must be finite"));
                }
                let rounded = a.ceil().clamp(1.0, i32::MAX as f64) as u32;
                input.max_attempts = rounded;
            }
            "backoff" => parse_backoff_value(v, &mut input)?,
            "ttl" => {
                let t = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("ttl must be a number"))?;
                input.ttl = Some(crate::validation::clamp_duration_ms(t)?);
            }
            "timeout" => {
                let t = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("timeout must be a number"))?;
                input.timeout = Some(crate::validation::clamp_duration_ms(t)?);
            }
            "uniqueKey" => {
                let s = v
                    .as_str()
                    .ok_or_else(|| XQueueError::validation("uniqueKey must be a string"))?;
                input.unique_key = Some(s.to_string());
            }
            "jobId" if is_push_single => {
                let s = v
                    .as_str()
                    .ok_or_else(|| XQueueError::validation("jobId must be a string"))?;
                input.custom_id = Some(s.to_string());
            }
            "customId" => {
                let s = v
                    .as_str()
                    .ok_or_else(|| XQueueError::validation("customId must be a string"))?;
                input.custom_id = Some(s.to_string());
            }
            "dependsOn" => input.depends_on = parse_id_array(v, "dependsOn")?,
            "parentId" => {
                let s = v
                    .as_str()
                    .ok_or_else(|| XQueueError::validation("parentId must be a string"))?;
                input.parent_id = Some(CompactJobId::from_str_smart(s));
            }
            "childrenIds" => input.children_ids = parse_id_array(v, "childrenIds")?,
            "tags" => input.tags = parse_string_array(v, "tags")?,
            "groupId" => {
                let s = match v {
                    Value::String(st) => st
                        .as_str()
                        .ok_or_else(|| XQueueError::validation("groupId must be UTF-8"))?
                        .to_string(),
                    Value::Integer(i) => i.to_string(),
                    _ => return Err(XQueueError::validation("groupId must be a string")),
                };
                input.group_id = Some(s);
            }
            "groupMaxSize" => {
                let ms = as_i64_strict(v)
                    .ok_or_else(|| XQueueError::validation("groupMaxSize must be an integer"))?;
                if ms <= 0 {
                    return Err(XQueueError::validation(
                        "groupMaxSize must be a positive safe integer",
                    ));
                }
                input.group_max_size = Some(ms as usize);
            }
            "lifo" => {
                input.lifo = v
                    .as_bool()
                    .ok_or_else(|| XQueueError::validation("lifo must be a boolean"))?;
            }
            "removeOnComplete" => {
                input.remove_on_complete = parse_keep_jobs_policy(v, "removeOnComplete")?;
            }
            "removeOnFail" => {
                input.remove_on_fail = parse_keep_jobs_policy(v, "removeOnFail")?;
            }
            "durable" => {
                input.durable = v
                    .as_bool()
                    .ok_or_else(|| XQueueError::validation("durable must be a boolean"))?;
            }
            "stallTimeout" => {
                let t = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("stallTimeout must be a number"))?;
                input.stall_timeout = Some(crate::validation::clamp_duration_ms(t)?);
            }
            "stackTraceLimit" => {
                let n = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("stackTraceLimit must be a number"))?;
                if !n.is_finite() || n < 0.0 {
                    return Err(XQueueError::validation("stackTraceLimit must be >= 0"));
                }
                input.stack_trace_limit = (n as usize).min(1000);
            }
            "keepLogs" => {
                let n = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("keepLogs must be a number"))?;
                if !n.is_finite() || n < 0.0 {
                    return Err(XQueueError::validation("keepLogs must be >= 0"));
                }
                input.keep_logs = Some(n as usize);
            }
            "sizeLimit" => {
                let n = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("sizeLimit must be a number"))?;
                if !n.is_finite() || n < 0.0 {
                    return Err(XQueueError::validation("sizeLimit must be >= 0"));
                }
                input.size_limit = Some(n as usize);
            }
            "failParentOnFailure" => {
                input.fail_parent_on_failure = v.as_bool().unwrap_or(false);
            }
            "removeDependencyOnFailure" => {
                input.remove_dependency_on_failure = v.as_bool().unwrap_or(false);
            }
            "continueParentOnFailure" => {
                input.continue_parent_on_failure = v.as_bool().unwrap_or(false);
            }
            "ignoreDependencyOnFailure" => {
                input.ignore_dependency_on_failure = v.as_bool().unwrap_or(false);
            }
            "dedup" | "deduplication" => parse_dedup_value(v, &mut input)?,
            "deferredFailure" => {
                let s = v
                    .as_str()
                    .ok_or_else(|| XQueueError::validation("deferredFailure must be a string"))?;
                input.deferred_failure = Some(s.to_string());
            }
            "debounceId" => {
                if let Some(s) = v.as_str() {
                    input.debounce_id = Some(s.to_string());
                }
            }
            "debounceTtl" => {
                let t = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("debounceTtl must be a number"))?;
                input.debounce_ttl = Some(crate::validation::clamp_duration_ms(t)?);
            }
            "weight" => {
                let w = as_i64_strict(v)
                    .ok_or_else(|| XQueueError::validation("weight must be a positive integer"))?;
                if w <= 0 {
                    return Err(XQueueError::validation(
                        "weight must be a positive safe integer",
                    ));
                }
                input.weight = w as u64;
            }
            "telemetry" => input.telemetry = Some(parse_telemetry_value(v)?),
            "repeat" => {
                let j = rmpv_to_json(v);
                let rep: RepeatConfig = serde_json::from_value(j)
                    .map_err(|e| XQueueError::validation(format!("Invalid repeat config: {e}")))?;
                input.repeat = Some(rep);
            }
            "timestamp" => {
                let t = as_f64_strict(v)
                    .ok_or_else(|| XQueueError::validation("timestamp must be a number"))?;
                input.timestamp = Some(crate::validation::clamp_duration_ms(t)?);
            }
            _ => {}
        }
    }

    finalize_job_data_and_name(&mut input, explicit_name, data_val, raw_data_override)?;
    validate_and_normalize_job_input(&mut input)?;
    Ok(input)
}
