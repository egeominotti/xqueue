//! Zero-copy primitive MessagePack readers and plain job-map parser for `fast_frame`.

use super::scanner::{read_u16, read_u32, scan_msgpack_value_flags, utf8_str_fast};
use crate::id::CompactJobId;
use crate::slab::{CompactBytes, CompactStr};
use crate::types::{MAX_BATCH_COMMAND_ITEMS, MAX_MSGPACK_DEPTH, PlainJobInput};
use crate::validation::clamp_duration_ms;

pub(super) const MAX_FAST_DATA_BYTES: usize = 4 * 1024 * 1024;

#[inline]
pub(super) fn read_map_len(buf: &[u8], pos: &mut usize) -> Option<usize> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    match tag {
        0x80..=0x8f => Some((tag & 0x0f) as usize),
        0xde => read_u16(buf, pos).ok().map(|n| n as usize),
        0xdf => read_u32(buf, pos).ok().map(|n| n as usize),
        _ => None,
    }
}

#[inline]
pub(super) fn read_array_len(buf: &[u8], pos: &mut usize) -> Option<usize> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    match tag {
        0x90..=0x9f => Some((tag & 0x0f) as usize),
        0xdc => read_u16(buf, pos).ok().map(|n| n as usize),
        0xdd => read_u32(buf, pos).ok().map(|n| n as usize),
        _ => None,
    }
}

#[inline]
pub(super) fn read_str_bytes<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    let len = match tag {
        0xa0..=0xbf => (tag & 0x1f) as usize,
        0xd9 => {
            let n = *buf.get(*pos)? as usize;
            *pos += 1;
            n
        }
        0xda => read_u16(buf, pos).ok()? as usize,
        0xdb => read_u32(buf, pos).ok()? as usize,
        _ => return None,
    };
    let end = pos.checked_add(len)?;
    let slice = buf.get(*pos..end)?;
    *pos = end;
    Some(slice)
}

#[inline]
pub(super) fn read_str<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a str> {
    let slice = read_str_bytes(buf, pos)?;
    utf8_str_fast(slice)
}

#[inline]
pub(super) fn read_nil_or_ext0(buf: &[u8], pos: &mut usize) -> bool {
    let Some(&tag) = buf.get(*pos) else {
        return false;
    };
    if tag == 0xc0 {
        *pos += 1;
        return true;
    }
    if tag == 0xd4 && buf.get(*pos + 1) == Some(&0x00) && *pos + 3 <= buf.len() {
        *pos += 3;
        return true;
    }
    false
}

#[inline]
pub(super) fn read_number_f64(buf: &[u8], pos: &mut usize) -> Option<f64> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    match tag {
        0x00..=0x7f => Some(tag as f64),
        0xe0..=0xff => Some((tag as i8) as f64),
        0xcc => {
            let v = *buf.get(*pos)?;
            *pos += 1;
            Some(v as f64)
        }
        0xcd => Some(read_u16(buf, pos).ok()? as f64),
        0xce => Some(read_u32(buf, pos).ok()? as f64),
        0xd0 => {
            let v = *buf.get(*pos)? as i8;
            *pos += 1;
            Some(v as f64)
        }
        0xd1 => Some((read_u16(buf, pos).ok()? as i16) as f64),
        0xd2 => Some((read_u32(buf, pos).ok()? as i32) as f64),
        0xca => {
            let b: [u8; 4] = buf.get(*pos..*pos + 4)?.try_into().ok()?;
            *pos += 4;
            Some(f32::from_be_bytes(b) as f64)
        }
        0xcb => {
            let b: [u8; 8] = buf.get(*pos..*pos + 8)?.try_into().ok()?;
            *pos += 8;
            Some(f64::from_be_bytes(b))
        }
        _ => None,
    }
}

pub(super) fn validate_plain_fields(name: &str, priority: f64) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && !name.bytes().any(|b| b < 0x20 || b == 0x7f)
        && priority.is_finite()
}

pub(super) fn parse_plain_job_map(buf: &[u8], pos: &mut usize) -> Option<PlainJobInput> {
    let pairs = read_map_len(buf, pos)?;
    let mut name: Option<&str> = None;
    let mut data_slice: Option<&[u8]> = None;
    let mut priority = 0.0f64;
    let mut delay = 0i64;
    let mut max_attempts = 3u32;
    let mut timeout: Option<i64> = None;
    let mut lifo = false;
    let mut durable = false;
    let mut weight = 1u64;

    for _ in 0..pairs {
        let key = read_str_bytes(buf, pos)?;
        if read_nil_or_ext0(buf, pos) {
            if key == b"data" {
                data_slice = Some(&[0xc0]);
            }
            continue;
        }
        match key {
            b"name" => name = Some(read_str(buf, pos)?),
            b"data" => {
                let start = *pos;
                let (end, needs_norm) =
                    scan_msgpack_value_flags(buf, start, MAX_MSGPACK_DEPTH - 2).ok()?;
                if needs_norm || end - start > MAX_FAST_DATA_BYTES {
                    return None;
                }
                data_slice = Some(&buf[start..end]);
                *pos = end;
            }
            b"priority" => priority = read_number_f64(buf, pos)?,
            b"delay" => delay = clamp_duration_ms(read_number_f64(buf, pos)?).ok()?,
            b"maxAttempts" | b"attempts" => {
                let a = read_number_f64(buf, pos)?;
                if !a.is_finite() {
                    return None;
                }
                max_attempts = a.ceil().clamp(1.0, i32::MAX as f64) as u32;
            }
            b"timeout" => {
                let t = clamp_duration_ms(read_number_f64(buf, pos)?).ok()?;
                if t < 0 { return None; }
                timeout = Some(t);
            }
            b"lifo" => {
                let tag = *buf.get(*pos)?;
                *pos += 1;
                lifo = match tag {
                    0xc2 => false,
                    0xc3 => true,
                    _ => return None,
                };
            }
            b"durable" => {
                let tag = *buf.get(*pos)?;
                *pos += 1;
                durable = match tag {
                    0xc2 => false,
                    0xc3 => true,
                    _ => return None,
                };
            }
            b"weight" => {
                let w = read_number_f64(buf, pos)?;
                if !w.is_finite() || w.fract() != 0.0 || w <= 0.0 || w > 9_007_199_254_740_991.0 {
                    return None;
                }
                weight = w as u64;
            }
            _ => return None,
        }
    }

    let name = name?;
    if !validate_plain_fields(name, priority) {
        return None;
    }
    Some(PlainJobInput {
        name: CompactStr::from_str_slice(name),
        data_msgpack: data_slice
            .map(CompactBytes::from_slice)
            .unwrap_or_else(CompactBytes::nil),
        priority,
        delay,
        max_attempts,
        timeout,
        lifo,
        durable,
        weight,
    })
}

pub(super) fn read_plain_job_array(buf: &[u8], pos: &mut usize) -> Option<Vec<PlainJobInput>> {
    let len = read_array_len(buf, pos)?;
    if len > MAX_BATCH_COMMAND_ITEMS {
        return None;
    }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len { out.push(parse_plain_job_map(buf, pos)?); }
    Some(out)
}

pub(super) fn read_compact_id_array(buf: &[u8], pos: &mut usize) -> Option<Vec<CompactJobId>> {
    let len = read_array_len(buf, pos)?;
    if len > MAX_BATCH_COMMAND_ITEMS { return None; }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        let s = read_str(buf, pos)?;
        if s.is_empty() { return None; }
        out.push(CompactJobId::from_str_smart(s));
    }
    Some(out)
}

pub(super) fn read_opt_str_array<'a>(buf: &'a [u8], pos: &mut usize) -> Option<Vec<Option<&'a str>>> {
    let len = read_array_len(buf, pos)?;
    if len > MAX_BATCH_COMMAND_ITEMS { return None; }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len {
        out.push(if read_nil_or_ext0(buf, pos) { None } else { Some(read_str(buf, pos)?) });
    }
    Some(out)
}

pub(super) fn read_str_array<'a>(buf: &'a [u8], pos: &mut usize) -> Option<Vec<&'a str>> {
    let len = read_array_len(buf, pos)?;
    if len > 64 { return None; }
    let mut out = Vec::with_capacity(len);
    for _ in 0..len { out.push(read_str(buf, pos)?); }
    Some(out)
}

pub(super) fn read_opt_msgpack_slice_array<'a>(
    buf: &'a [u8],
    pos: &mut usize,
) -> Option<Vec<Option<&'a [u8]>>> {
    let len = read_array_len(buf, pos)?;
    if len > MAX_BATCH_COMMAND_ITEMS {
        return None;
    }
    let mut out: Vec<Option<&'a [u8]>> = Vec::with_capacity(len);
    for _ in 0..len {
        let tag = *buf.get(*pos)?;
        if tag == 0xd4 && buf.get(*pos + 1) == Some(&0x00) && *pos + 3 <= buf.len() {
            *pos += 3;
            out.push(None);
        } else if tag == 0xc0 {
            *pos += 1;
            out.push(Some(&[0xc0][..]));
        } else {
            let start = *pos;
            let (end, needs_norm) =
                scan_msgpack_value_flags(buf, start, MAX_MSGPACK_DEPTH - 2).ok()?;
            if needs_norm || end - start > MAX_FAST_DATA_BYTES {
                return None;
            }
            out.push(Some(&buf[start..end]));
            *pos = end;
        }
    }
    Some(out)
}

#[inline]
pub(super) fn read_safe_nonneg_i64(buf: &[u8], pos: &mut usize) -> Option<i64> {
    let v = read_number_f64(buf, pos)?;
    if !v.is_finite() || v.fract() != 0.0 || v < 0.0 || v > 9_007_199_254_740_991.0 {
        return None;
    }
    Some(v as i64)
}
