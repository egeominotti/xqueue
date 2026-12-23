//! Single-pass, zero-AST validated MessagePack fast scanner for hot Protocol v3 commands
//! (`Ping`, `GetState`, plain `PUSH`, plain `PUSHB`, non-blocking `PULLB`, plain `ACK`, plain `ACKB`).
//!
//! Validates every byte with the exact same security rules as `validate_msgpack_frame`
//! while avoiding `rmpv::Value` tree allocation and 928-byte `JobInput` copies.
//! Falls back cleanly (`FastFrame::Fallback`) on any complex option or edge case.

use super::fast_readers::{
    MAX_FAST_DATA_BYTES, read_compact_id_array, read_map_len, read_nil_or_ext0, read_number_f64,
    read_opt_str_array, read_plain_job_array, read_str, read_str_bytes, validate_plain_fields,
};
use super::scanner::scan_msgpack_value_flags;
use crate::id::CompactJobId;
use crate::slab::{CompactBytes, CompactStr};
use crate::types::{MAX_MSGPACK_DEPTH, MAX_PULLB_COUNT, PlainJobInput};
use crate::validation::{clamp_duration_ms, validate_queue_name};

const MAX_REQ_ID_LEN: usize = 256;

pub enum FastFrame<'a> {
    Ping {
        req_id: Option<&'a str>,
    },
    GetState {
        id: &'a str,
        req_id: Option<&'a str>,
    },
    PlainPush {
        queue: &'a str,
        req_id: Option<&'a str>,
        input: PlainJobInput,
    },
    PlainPushBatch {
        queue: &'a str,
        req_id: Option<&'a str>,
        inputs: Vec<PlainJobInput>,
    },
    FastPullBatch {
        queue: &'a str,
        count: usize,
        owner: Option<&'a str>,
        lock_ttl_ms: Option<i64>,
        req_id: Option<&'a str>,
    },
    PlainAck {
        id: &'a str,
        token: Option<&'a str>,
        req_id: Option<&'a str>,
    },
    PlainAckBatch {
        ids: Vec<CompactJobId>,
        tokens: Option<Vec<Option<&'a str>>>,
        req_id: Option<&'a str>,
    },
    Fallback,
}

/// Attempt single-pass zero-AST scan of a hot Protocol v3 command frame.
pub fn try_scan_fast_frame<'a>(buf: &'a [u8]) -> FastFrame<'a> {
    let mut pos = 0usize;
    let Some(pairs) = read_map_len(buf, &mut pos) else {
        return FastFrame::Fallback;
    };
    if pairs == 0 || pairs > 16 {
        return FastFrame::Fallback;
    }

    let mut cmd: Option<&'a str> = None;
    let mut req_id: Option<&'a str> = None;
    let mut queue: Option<&'a str> = None;
    let mut id: Option<&'a str> = None;
    let mut token: Option<&'a str> = None;
    let mut owner: Option<&'a str> = None;
    let mut lock_ttl_ms: Option<i64> = None;
    let mut count: Option<usize> = None;
    let mut job_name: Option<&'a str> = None;
    let mut data_slice: Option<&'a [u8]> = None;
    let mut jobs_batch: Option<Vec<PlainJobInput>> = None;
    let mut ids_batch: Option<Vec<CompactJobId>> = None;
    let mut tokens_batch: Option<Vec<Option<&'a str>>> = None;
    let mut priority = 0.0f64;
    let mut delay = 0i64;
    let mut max_attempts = 3u32;
    let mut timeout: Option<i64> = None;
    let mut lifo = false;
    let mut durable = false;
    let mut weight = 1u64;

    for _ in 0..pairs {
        let Some(key) = read_str_bytes(buf, &mut pos) else {
            return FastFrame::Fallback;
        };
        if matches!(key, b"result" | b"results" | b"removeOnCompletes" | b"removeOnComplete") {
            return FastFrame::Fallback;
        }
        if read_nil_or_ext0(buf, &mut pos) {
            if key == b"data" {
                data_slice = Some(&[0xc0]);
            }
            continue;
        }
        match key {
            b"cmd" => {
                let Some(s) = read_str_bytes(buf, &mut pos) else { return FastFrame::Fallback };
                cmd = Some(match s {
                    b"PUSH" => "PUSH",
                    b"PUSHB" => "PUSHB",
                    b"PULLB" => "PULLB",
                    b"ACK" => "ACK",
                    b"ACKB" => "ACKB",
                    b"Ping" => "Ping",
                    b"GetState" => "GetState",
                    _ => return FastFrame::Fallback,
                });
            }
            b"reqId" => {
                let Some(s) = read_str(buf, &mut pos) else { return FastFrame::Fallback };
                if s.len() <= MAX_REQ_ID_LEN {
                    req_id = Some(s);
                }
            }
            b"queue" => {
                let Some(s) = read_str(buf, &mut pos) else { return FastFrame::Fallback };
                queue = Some(s);
            }
            b"name" => {
                let Some(s) = read_str(buf, &mut pos) else { return FastFrame::Fallback };
                job_name = Some(s);
            }
            b"data" => {
                let start = pos;
                let Ok((end, needs_norm)) =
                    scan_msgpack_value_flags(buf, start, MAX_MSGPACK_DEPTH - 1)
                else {
                    return FastFrame::Fallback;
                };
                if needs_norm || end - start > MAX_FAST_DATA_BYTES {
                    return FastFrame::Fallback;
                }
                data_slice = Some(&buf[start..end]);
                pos = end;
            }
            b"jobs" => {
                let Some(v) = read_plain_job_array(buf, &mut pos) else { return FastFrame::Fallback };
                jobs_batch = Some(v);
            }
            b"ids" => {
                let Some(v) = read_compact_id_array(buf, &mut pos) else { return FastFrame::Fallback };
                ids_batch = Some(v);
            }
            b"tokens" => {
                let Some(v) = read_opt_str_array(buf, &mut pos) else { return FastFrame::Fallback };
                tokens_batch = Some(v);
            }
            b"id" => {
                let Some(s) = read_str(buf, &mut pos) else { return FastFrame::Fallback };
                id = Some(s);
            }
            b"token" => {
                let Some(s) = read_str(buf, &mut pos) else { return FastFrame::Fallback };
                token = Some(s);
            }
            b"owner" => {
                let Some(s) = read_str(buf, &mut pos) else { return FastFrame::Fallback };
                owner = Some(s);
            }
            b"lockTtl" => {
                let Some(v) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                if !v.is_finite() || v <= 0.0 || v > i64::MAX as f64 {
                    return FastFrame::Fallback;
                }
                lock_ttl_ms = Some(v.trunc() as i64);
            }
            b"count" => {
                let Some(v) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                if !v.is_finite() || v.fract() != 0.0 || v < 1.0 || v > MAX_PULLB_COUNT as f64 {
                    return FastFrame::Fallback;
                }
                count = Some(v as usize);
            }
            b"priority" => {
                let Some(v) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                priority = v;
            }
            b"delay" => {
                let Some(v) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                let Ok(d) = clamp_duration_ms(v) else { return FastFrame::Fallback };
                delay = d;
            }
            b"maxAttempts" | b"attempts" => {
                let Some(a) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                if !a.is_finite() {
                    return FastFrame::Fallback;
                }
                max_attempts = a.ceil().clamp(1.0, i32::MAX as f64) as u32;
            }
            b"timeout" => {
                let Some(v) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                let Ok(t) = clamp_duration_ms(v) else { return FastFrame::Fallback };
                timeout = Some(t);
            }
            b"lifo" => {
                let Some(&tag) = buf.get(pos) else { return FastFrame::Fallback };
                pos += 1;
                lifo = match tag { 0xc2 => false, 0xc3 => true, _ => return FastFrame::Fallback };
            }
            b"durable" => {
                let Some(&tag) = buf.get(pos) else { return FastFrame::Fallback };
                pos += 1;
                durable = match tag { 0xc2 => false, 0xc3 => true, _ => return FastFrame::Fallback };
            }
            b"weight" => {
                let Some(w) = read_number_f64(buf, &mut pos) else { return FastFrame::Fallback };
                if !w.is_finite() || w.fract() != 0.0 || w <= 0.0 || w > 9_007_199_254_740_991.0 {
                    return FastFrame::Fallback;
                }
                weight = w as u64;
            }
            _ => return FastFrame::Fallback,
        }
    }

    if pos != buf.len() {
        return FastFrame::Fallback;
    }

    let Some(cmd) = cmd else {
        return FastFrame::Fallback;
    };
    match cmd {
        "Ping" => FastFrame::Ping { req_id },
        "GetState" => match id {
            Some(i) => FastFrame::GetState { id: i, req_id },
            None => FastFrame::Fallback,
        },
        "PUSH" => {
            let (Some(q), Some(name)) = (queue, job_name) else {
                return FastFrame::Fallback;
            };
            if validate_queue_name(q).is_err() || !validate_plain_fields(name, priority) {
                return FastFrame::Fallback;
            }
            FastFrame::PlainPush {
                queue: q,
                req_id,
                input: PlainJobInput {
                    name: CompactStr::from_str_slice(name),
                    data_msgpack: data_slice.map(CompactBytes::from_slice).unwrap_or_else(CompactBytes::nil),
                    priority,
                    delay,
                    max_attempts,
                    timeout,
                    lifo,
                    durable,
                    weight,
                },
            }
        }
        "PUSHB" => {
            let (Some(q), Some(inputs)) = (queue, jobs_batch) else {
                return FastFrame::Fallback;
            };
            if validate_queue_name(q).is_err() {
                return FastFrame::Fallback;
            }
            FastFrame::PlainPushBatch { queue: q, req_id, inputs }
        }
        "PULLB" => {
            let (Some(q), Some(c)) = (queue, count) else {
                return FastFrame::Fallback;
            };
            if timeout.unwrap_or(0) != 0 || validate_queue_name(q).is_err() {
                return FastFrame::Fallback;
            }
            FastFrame::FastPullBatch {
                queue: q,
                count: c,
                owner,
                lock_ttl_ms,
                req_id,
            }
        }
        "ACK" => match id {
            Some(i) if !i.is_empty() => FastFrame::PlainAck { id: i, token, req_id },
            _ => FastFrame::Fallback,
        },
        "ACKB" => {
            let Some(ids) = ids_batch else { return FastFrame::Fallback };
            if tokens_batch.as_ref().is_some_and(|t| t.len() != ids.len()) {
                return FastFrame::Fallback;
            }
            FastFrame::PlainAckBatch {
                ids,
                tokens: tokens_batch,
                req_id,
            }
        }
        _ => FastFrame::Fallback,
    }
}
