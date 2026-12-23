//! Zero-AST raw-MessagePack parsers for rich `PUSHB` (`groupId`, `tags`, `customId`, etc.)
//! and atomic `PUSHF` flow arrays, bypassing `rmpv::Value` tree allocations on hot frames.

use super::fast_readers::{
    MAX_FAST_DATA_BYTES, read_array_len, read_compact_id_array, read_map_len, read_nil_or_ext0,
    read_number_f64, read_str, read_str_bytes, validate_plain_fields,
};
use super::scanner::scan_msgpack_value_flags;
use crate::id::{CompactJobId, generate_job_id};
use crate::types::{
    AtomicFlowJobInput, JobInput, KeepJobsPolicy, MAX_BATCH_COMMAND_ITEMS, MAX_GROUP_PRIORITY,
    MAX_MSGPACK_DEPTH, MAX_SAFE_INTEGER, MAX_TAGS,
};
use crate::validation::{
    clamp_duration_ms, validate_and_dedup_tags_in_place, validate_group_id, validate_queue_name,
};

#[inline]
fn read_strict_bool(buf: &[u8], pos: &mut usize) -> Option<bool> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    match tag {
        0xc2 => Some(false),
        0xc3 => Some(true),
        _ => None,
    }
}

/// Parse a rich `JobInput` map directly from validated MessagePack bytes (zero `rmpv::Value`).
/// Returns `None` on any unusual option or validation error so caller falls back cleanly.
pub(super) fn parse_fast_job_input_map(buf: &[u8], pos: &mut usize) -> Option<JobInput> {
    let pairs = read_map_len(buf, pos)?;
    let mut input = JobInput::default();
    let mut has_name = false;

    for _ in 0..pairs {
        let key = read_str_bytes(buf, pos)?;
        if read_nil_or_ext0(buf, pos) {
            if key == b"data" {
                input.data_msgpack = vec![0xc0].into_boxed_slice();
            }
            continue;
        }
        match key {
            b"name" => {
                let s = read_str(buf, pos)?;
                if !validate_plain_fields(s, 0.0) {
                    return None;
                }
                input.name = s.to_string();
                has_name = true;
            }
            b"data" => {
                let start = *pos;
                let (end, needs_norm) =
                    scan_msgpack_value_flags(buf, start, MAX_MSGPACK_DEPTH - 2).ok()?;
                if needs_norm || end - start > MAX_FAST_DATA_BYTES {
                    return None;
                }
                input.data_msgpack = buf[start..end].to_vec().into_boxed_slice();
                *pos = end;
            }
            b"priority" => {
                let p = read_number_f64(buf, pos)?;
                if !p.is_finite() {
                    return None;
                }
                input.priority = p;
            }
            b"delay" => input.delay = clamp_duration_ms(read_number_f64(buf, pos)?).ok()?,
            b"maxAttempts" | b"attempts" => {
                let a = read_number_f64(buf, pos)?;
                if !a.is_finite() {
                    return None;
                }
                input.max_attempts = a.ceil().clamp(1.0, i32::MAX as f64) as u32;
            }
            b"ttl" => {
                let t = clamp_duration_ms(read_number_f64(buf, pos)?).ok()?;
                if t < 0 {
                    return None;
                }
                input.ttl = Some(t);
            }
            b"timeout" => {
                let t = clamp_duration_ms(read_number_f64(buf, pos)?).ok()?;
                if t < 0 {
                    return None;
                }
                input.timeout = Some(t);
            }
            b"groupId" => {
                let s = read_str(buf, pos)?;
                validate_group_id(s).ok()?;
                input.group_id = Some(s.to_string());
            }
            b"groupMaxSize" => {
                let n = read_number_f64(buf, pos)?;
                if !n.is_finite() || n.fract() != 0.0 || n <= 0.0 || n > MAX_SAFE_INTEGER as f64 {
                    return None;
                }
                input.group_max_size = Some(n as usize);
            }
            b"tags" => {
                let len = read_array_len(buf, pos)?;
                if len > MAX_TAGS {
                    return None;
                }
                let mut tags = Vec::with_capacity(len);
                for _ in 0..len {
                    tags.push(read_str(buf, pos)?.to_string());
                }
                validate_and_dedup_tags_in_place(&mut tags).ok()?;
                input.tags = tags;
            }
            b"customId" => input.custom_id = Some(read_str(buf, pos)?.to_string()),
            b"uniqueKey" => input.unique_key = Some(read_str(buf, pos)?.to_string()),
            b"parentId" => {
                input.parent_id = Some(CompactJobId::from_str_smart(read_str(buf, pos)?));
            }
            b"dependsOn" => input.depends_on = read_compact_id_array(buf, pos)?,
            b"childrenIds" => input.children_ids = read_compact_id_array(buf, pos)?,
            b"lifo" => input.lifo = read_strict_bool(buf, pos)?,
            b"durable" => input.durable = read_strict_bool(buf, pos)?,
            b"removeOnComplete" => {
                input.remove_on_complete = KeepJobsPolicy::Bool(read_strict_bool(buf, pos)?);
            }
            b"removeOnFail" => {
                input.remove_on_fail = KeepJobsPolicy::Bool(read_strict_bool(buf, pos)?);
            }
            b"failParentOnFailure" => input.fail_parent_on_failure = read_strict_bool(buf, pos)?,
            b"removeDependencyOnFailure" => {
                input.remove_dependency_on_failure = read_strict_bool(buf, pos)?;
            }
            b"continueParentOnFailure" => {
                input.continue_parent_on_failure = read_strict_bool(buf, pos)?;
            }
            b"ignoreDependencyOnFailure" => {
                input.ignore_dependency_on_failure = read_strict_bool(buf, pos)?;
            }
            b"weight" => {
                let w = read_number_f64(buf, pos)?;
                if !w.is_finite() || w.fract() != 0.0 || w <= 0.0 || w > MAX_SAFE_INTEGER as f64 {
                    return None;
                }
                input.weight = w as u64;
            }
            _ => return None,
        }
    }

    if !has_name {
        return None;
    }
    if input.group_id.is_some()
        && (input.priority.fract() != 0.0
            || input.priority < 0.0
            || input.priority > MAX_GROUP_PRIORITY as f64)
    {
        return None;
    }
    Some(input)
}

/// Zero-AST array reader for rich `PUSHB` job batches (`groupId`, `tags`, etc.).
pub(super) fn read_fast_job_array(buf: &[u8], pos: &mut usize) -> Option<Vec<JobInput>> {
    let len = read_array_len(buf, pos)?;
    if len > MAX_BATCH_COMMAND_ITEMS {
        return None;
    }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        out.push(parse_fast_job_input_map(buf, pos)?);
    }
    Some(out)
}

/// Zero-AST array reader for atomic `PUSHF` flow nodes (`[{ id?, queue, input }]`).
pub(super) fn read_fast_flow_array(buf: &[u8], pos: &mut usize) -> Option<Vec<AtomicFlowJobInput>> {
    let len = read_array_len(buf, pos)?;
    if len > MAX_BATCH_COMMAND_ITEMS {
        return None;
    }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        let pairs = read_map_len(buf, pos)?;
        let mut id: Option<CompactJobId> = None;
        let mut queue: Option<&str> = None;
        let mut input: Option<JobInput> = None;
        for _ in 0..pairs {
            let key = read_str_bytes(buf, pos)?;
            if read_nil_or_ext0(buf, pos) {
                continue;
            }
            match key {
                b"id" => id = Some(CompactJobId::from_str_smart(read_str(buf, pos)?)),
                b"queue" => {
                    let q = read_str(buf, pos)?;
                    validate_queue_name(q).ok()?;
                    queue = Some(q);
                }
                b"input" => input = Some(parse_fast_job_input_map(buf, pos)?),
                _ => return None,
            }
        }
        let q = queue?;
        let inp = input?;
        out.push(AtomicFlowJobInput {
            id: id.unwrap_or_else(generate_job_id),
            queue: q.to_string(),
            input: inp,
        });
    }
    Some(out)
}
