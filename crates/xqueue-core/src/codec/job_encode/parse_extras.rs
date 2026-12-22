use super::parse_policy::as_f64_strict;
use crate::codec::js_safe::{
    decode_wire_value, encode_js_safe_value, msgpack_bytes_to_json, rmpv_to_json,
};
use crate::error::{XQueueError, XResult};
use crate::id::CompactJobId;
use crate::types::{DeduplicationPolicy, JobInput, JobTelemetry, MAX_DATA_JSON_CHARS};
use rmpv::Value;

pub(super) fn parse_id_array(v: &Value, field: &str) -> XResult<Vec<CompactJobId>> {
    let arr = v
        .as_array()
        .ok_or_else(|| XQueueError::validation(format!("{field} must be an array")))?;
    let mut ids = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .ok_or_else(|| XQueueError::validation(format!("{field} items must be strings")))?;
        ids.push(CompactJobId::from_str_smart(s));
    }
    Ok(ids)
}

pub(super) fn parse_string_array(v: &Value, field: &str) -> XResult<Vec<String>> {
    let arr = v
        .as_array()
        .ok_or_else(|| XQueueError::validation(format!("{field} must be an array")))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .ok_or_else(|| XQueueError::validation(format!("{field} items must be strings")))?;
        out.push(s.to_string());
    }
    Ok(out)
}

pub(super) fn parse_dedup_value(v: &Value, input: &mut JobInput) -> XResult<()> {
    let dmap = v
        .as_map()
        .ok_or_else(|| XQueueError::validation("dedup must be an object"))?;
    let mut pol = DeduplicationPolicy::default();
    for (dk, dv) in dmap {
        let Some(dks) = dk.as_str() else { continue };
        if dv.is_nil() {
            continue;
        }
        match dks {
            "id" => {
                if let Some(s) = dv.as_str() {
                    input.unique_key = Some(s.to_string());
                }
            }
            "ttl" => {
                let t = as_f64_strict(dv)
                    .ok_or_else(|| XQueueError::validation("dedup.ttl must be a number"))?;
                pol.ttl = Some(crate::validation::clamp_duration_ms(t)?);
            }
            "extend" => pol.extend = dv.as_bool().unwrap_or(false),
            "replace" => pol.replace = dv.as_bool().unwrap_or(false),
            "keepLastIfActive" => pol.keep_last_if_active = dv.as_bool().unwrap_or(false),
            "reschedule" => pol.reschedule = dv.as_bool().unwrap_or(false),
            _ => {}
        }
    }
    input.dedup = Some(pol);
    Ok(())
}

pub(super) fn parse_telemetry_value(v: &Value) -> XResult<JobTelemetry> {
    let tmap = v
        .as_map()
        .ok_or_else(|| XQueueError::validation("telemetry must be an object"))?;
    let mut tel = JobTelemetry::default();
    for (tk, tv) in tmap {
        let Some(tks) = tk.as_str() else { continue };
        match tks {
            "metadata" if !tv.is_nil() => {
                let s = tv.as_str().ok_or_else(|| {
                    XQueueError::validation("telemetry.metadata must be a string")
                })?;
                tel.metadata = Some(s.to_string());
            }
            "omitContext" if !tv.is_nil() => {
                tel.omit_context = Some(tv.as_bool().ok_or_else(|| {
                    XQueueError::validation("telemetry.omitContext must be boolean")
                })?);
            }
            _ => {}
        }
    }
    Ok(tel)
}

/// Apply legacy envelope compatibility (`data.name` extraction when top-level `name` is omitted)
/// and enforce `sizeLimit` + the global 10 MiB data cap.
pub(super) fn finalize_job_data_and_name(
    input: &mut JobInput,
    explicit_name: Option<String>,
    data_val: Option<&Value>,
    raw_data_override: Option<&[u8]>,
) -> XResult<()> {
    // Legacy envelope compatibility (Protocol §5):
    // When top-level `name` is omitted and `data` is a map carrying string `"name"`,
    // extract `"name"` into `input.name` and strip it from user `data`.
    if let Some(name) = explicit_name {
        input.name = name;
        if let Some(raw) = raw_data_override {
            if raw.len() > MAX_DATA_JSON_CHARS {
                return Err(XQueueError::validation(
                    "Job data exceeds maximum size of 10 MiB",
                ));
            }
            input.data_msgpack = raw.to_vec().into_boxed_slice();
        } else if let Some(dv) = data_val {
            let encoded = encode_js_safe_value(dv)?;
            if encoded.len() > MAX_DATA_JSON_CHARS {
                return Err(XQueueError::validation(
                    "Job data exceeds maximum size of 10 MiB",
                ));
            }
            input.data_msgpack = encoded.into_boxed_slice();
        }
    } else if let Some(dv) = data_val {
        if let Value::Map(dentries) = dv {
            let mut extracted: Option<String> = None;
            let mut filtered = Vec::with_capacity(dentries.len());
            for (dk, val) in dentries {
                if extracted.is_none()
                    && dk.as_str() == Some("name")
                    && let Some(ns) = val.as_str()
                {
                    extracted = Some(ns.to_string());
                    continue;
                }
                filtered.push((dk.clone(), val.clone()));
            }
            if let Some(legacy_name) = extracted {
                input.name = legacy_name;
                let encoded = encode_js_safe_value(&Value::Map(filtered))?;
                input.data_msgpack = encoded.into_boxed_slice();
            } else if let Some(raw) = raw_data_override {
                input.data_msgpack = raw.to_vec().into_boxed_slice();
            } else {
                input.data_msgpack = encode_js_safe_value(dv)?.into_boxed_slice();
            }
        } else if let Some(raw) = raw_data_override {
            input.data_msgpack = raw.to_vec().into_boxed_slice();
        } else {
            input.data_msgpack = encode_js_safe_value(dv)?.into_boxed_slice();
        }
    }

    // Check sizeLimit if set
    if let Some(limit) = input.size_limit {
        let json_len = serde_json::to_string(&msgpack_bytes_to_json(&input.data_msgpack))
            .map(|s| s.len())
            .unwrap_or(input.data_msgpack.len());
        if json_len > limit {
            return Err(XQueueError::validation(format!(
                "Job data size {json_len} exceeds sizeLimit {limit}"
            )));
        }
    }

    // Check global 10 MiB data cap (only approximate JSON size when raw payload > 4 MiB to keep fast path zero-decode!)
    if input.data_msgpack.len() > 4 * 1024 * 1024 {
        let decoded = decode_wire_value(&input.data_msgpack)?;
        let json_len = serde_json::to_string(&rmpv_to_json(&decoded))
            .map(|s| s.len())
            .unwrap_or(input.data_msgpack.len());
        if json_len > MAX_DATA_JSON_CHARS {
            return Err(XQueueError::validation(
                "Job data exceeds maximum size of 10 MiB",
            ));
        }
    }

    Ok(())
}
