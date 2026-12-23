//! JS-safe MessagePack wire codec implementing xqueue Protocol v3 rules:
//! - Integers outside `i32` range encode as `f64` (never int64/uint64) to prevent JS BigInt crashes
//! - Ext type `0x00` (`undefined`) decodes cleanly as `rmpv::Value::Nil`
//! - 4-byte big-endian length framing with 64 MiB frame cap

use crate::codec::validate::validate_msgpack_frame;
use crate::error::{XQueueError, XResult};
use crate::types::MAX_FRAME_SIZE;
use bytes::{BufMut, BytesMut};
use rmpv::Value;
use std::io::{Cursor, Write};

/// Write an `i64` in xqueue's JS-safe MessagePack representation:
/// values in `i32::MIN..=i32::MAX` use smallest compact int; outside encode as `f64`.
#[inline]
pub fn write_js_safe_i64<W: Write>(w: &mut W, v: i64) -> std::io::Result<()> {
    if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
        rmp::encode::write_sint(w, v)?;
    } else {
        rmp::encode::write_f64(w, v as f64)?;
    }
    Ok(())
}

/// Write a `u64` in xqueue's JS-safe MessagePack representation.
#[inline]
pub fn write_js_safe_u64<W: Write>(w: &mut W, v: u64) -> std::io::Result<()> {
    if v <= i32::MAX as u64 {
        rmp::encode::write_uint(w, v)?;
    } else {
        rmp::encode::write_f64(w, v as f64)?;
    }
    Ok(())
}

/// Recursively encode an `rmpv::Value` applying the JS-safe int64 -> float64 rule
/// and compact integer encoding.
pub fn encode_js_safe_value_into<W: Write>(w: &mut W, val: &Value) -> std::io::Result<()> {
    match val {
        Value::Nil => rmp::encode::write_nil(w)?,
        Value::Boolean(b) => rmp::encode::write_bool(w, *b)?,
        Value::Integer(int) => {
            if let Some(u) = int.as_u64() {
                write_js_safe_u64(w, u)?;
            } else if let Some(i) = int.as_i64() {
                write_js_safe_i64(w, i)?;
            } else {
                rmp::encode::write_f64(w, int.as_f64().unwrap_or(0.0))?;
            }
        }
        Value::F32(f) => rmp::encode::write_f64(w, *f as f64)?,
        Value::F64(f) => rmp::encode::write_f64(w, *f)?,
        Value::String(s) => {
            if let Some(st) = s.as_str() {
                rmp::encode::write_str(w, st)?;
            } else {
                rmp::encode::write_bin(w, s.as_bytes())?;
            }
        }
        Value::Binary(b) => rmp::encode::write_bin(w, b)?,
        Value::Array(arr) => {
            rmp::encode::write_array_len(w, arr.len() as u32)?;
            for item in arr {
                encode_js_safe_value_into(w, item)?;
            }
        }
        Value::Map(entries) => {
            rmp::encode::write_map_len(w, entries.len() as u32)?;
            for (k, v) in entries {
                encode_js_safe_value_into(w, k)?;
                encode_js_safe_value_into(w, v)?;
            }
        }
        Value::Ext(0, _) => rmp::encode::write_nil(w)?,
        Value::Ext(ty, data) => {
            rmp::encode::write_ext_meta(w, data.len() as u32, *ty)?;
            w.write_all(data)?;
        }
    }
    Ok(())
}

pub fn encode_js_safe_value(val: &Value) -> XResult<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    encode_js_safe_value_into(&mut out, val)
        .map_err(|e| XQueueError::Internal(format!("msgpack encode error: {e}")))?;
    Ok(out)
}

/// Encode a MessagePack payload into a 4-byte BE length-prefixed wire frame, enforcing `MAX_FRAME_SIZE`.
pub fn encode_frame(payload: &[u8]) -> XResult<BytesMut> {
    if payload.len() > MAX_FRAME_SIZE {
        return Err(XQueueError::FrameTooLarge {
            requested: payload.len(),
            max: MAX_FRAME_SIZE,
        });
    }
    let mut out = BytesMut::with_capacity(4 + payload.len());
    out.put_u32(payload.len() as u32);
    out.put_slice(payload);
    Ok(out)
}

/// Validate and decode a raw MessagePack frame payload into `rmpv::Value`, normalizing
/// xqueue `Ext(0, _)` (`undefined`) to `Value::Nil`.
pub fn decode_wire_value(buf: &[u8]) -> XResult<Value> {
    validate_msgpack_frame(buf)?;
    let mut cursor = Cursor::new(buf);
    let mut val = rmpv::decode::read_value(&mut cursor)
        .map_err(|e| XQueueError::InvalidFrame(format!("MessagePack decode failed: {e}")))?;
    normalize_ext_zero(&mut val);
    Ok(val)
}

fn normalize_ext_zero(val: &mut Value) {
    match val {
        Value::Ext(0, _) => *val = Value::Nil,
        Value::Array(items) => {
            for item in items {
                normalize_ext_zero(item);
            }
        }
        Value::Map(entries) => {
            for (_, v) in entries {
                normalize_ext_zero(v);
            }
        }
        _ => {}
    }
}

/// Convert `rmpv::Value` to `serde_json::Value` (for HTTP REST / MCP / CLI JSON views).
pub fn rmpv_to_json(val: &Value) -> serde_json::Value {
    match val {
        Value::Nil | Value::Ext(0, _) => serde_json::Value::Null,
        Value::Boolean(b) => serde_json::Value::Bool(*b),
        Value::Integer(int) => {
            if let Some(i) = int.as_i64() {
                serde_json::Value::Number(i.into())
            } else if let Some(u) = int.as_u64() {
                serde_json::Value::Number(u.into())
            } else {
                serde_json::Value::Null
            }
        }
        Value::F32(f) => serde_json::Number::from_f64(*f as f64)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::F64(f) => {
            // Preserve integer JSON appearance when f64 is an exact integer (e.g. JS timestamps).
            if f.is_finite()
                && f.fract() == 0.0
                && *f >= (i64::MIN as f64)
                && *f <= (i64::MAX as f64)
                && f.abs() <= 9_007_199_254_740_991.0
            {
                serde_json::Value::Number((*f as i64).into())
            } else {
                serde_json::Number::from_f64(*f)
                    .map(serde_json::Value::Number)
                    .unwrap_or(serde_json::Value::Null)
            }
        }
        Value::String(s) => serde_json::Value::String(
            s.as_str()
                .map(str::to_string)
                .unwrap_or_else(|| String::from_utf8_lossy(s.as_bytes()).into_owned()),
        ),
        Value::Binary(b) => serde_json::Value::Array(
            b.iter()
                .map(|byte| serde_json::Value::Number((*byte).into()))
                .collect(),
        ),
        Value::Array(arr) => serde_json::Value::Array(arr.iter().map(rmpv_to_json).collect()),
        Value::Map(entries) => {
            let mut obj = serde_json::Map::with_capacity(entries.len());
            for (k, v) in entries {
                let key = match k {
                    Value::String(s) => s
                        .as_str()
                        .map(str::to_string)
                        .unwrap_or_else(|| String::from_utf8_lossy(s.as_bytes()).into_owned()),
                    other => format!("{other}"),
                };
                obj.insert(key, rmpv_to_json(v));
            }
            serde_json::Value::Object(obj)
        }
        Value::Ext(_, data) => serde_json::Value::Array(
            data.iter()
                .map(|byte| serde_json::Value::Number((*byte).into()))
                .collect(),
        ),
    }
}

/// Convert `serde_json::Value` to `rmpv::Value` (with JS-safe integers).
pub fn json_to_rmpv(val: &serde_json::Value) -> Value {
    match val {
        serde_json::Value::Null => Value::Nil,
        serde_json::Value::Bool(b) => Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if i >= i32::MIN as i64 && i <= i32::MAX as i64 {
                    Value::from(i)
                } else {
                    Value::F64(i as f64)
                }
            } else if let Some(u) = n.as_u64() {
                if u <= i32::MAX as u64 {
                    Value::from(u)
                } else {
                    Value::F64(u as f64)
                }
            } else {
                Value::F64(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone().into()),
        serde_json::Value::Array(arr) => Value::Array(arr.iter().map(json_to_rmpv).collect()),
        serde_json::Value::Object(map) => Value::Map(
            map.iter()
                .map(|(k, v)| (Value::String(k.clone().into()), json_to_rmpv(v)))
                .collect(),
        ),
    }
}

/// Recursively encode a `serde_json::Value` directly to JS-safe MessagePack bytes
/// with zero intermediate `rmpv::Value` tree allocation.
pub fn encode_json_js_safe_into<W: Write>(
    w: &mut W,
    val: &serde_json::Value,
) -> std::io::Result<()> {
    match val {
        serde_json::Value::Null => rmp::encode::write_nil(w)?,
        serde_json::Value::Bool(b) => rmp::encode::write_bool(w, *b)?,
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                write_js_safe_i64(w, i)?;
            } else if let Some(u) = n.as_u64() {
                write_js_safe_u64(w, u)?;
            } else {
                rmp::encode::write_f64(w, n.as_f64().unwrap_or(0.0))?;
            }
        }
        serde_json::Value::String(s) => rmp::encode::write_str(w, s)?,
        serde_json::Value::Array(arr) => {
            rmp::encode::write_array_len(w, arr.len() as u32)?;
            for item in arr {
                encode_json_js_safe_into(w, item)?;
            }
        }
        serde_json::Value::Object(map) => {
            rmp::encode::write_map_len(w, map.len() as u32)?;
            for (k, v) in map {
                rmp::encode::write_str(w, k)?;
                encode_json_js_safe_into(w, v)?;
            }
        }
    }
    Ok(())
}

pub fn json_to_msgpack_bytes(val: &serde_json::Value) -> XResult<Box<[u8]>> {
    let mut out = Vec::with_capacity(64);
    encode_json_js_safe_into(&mut out, val)
        .map_err(|e| XQueueError::Internal(format!("msgpack encode error: {e}")))?;
    Ok(out.into_boxed_slice())
}

pub fn msgpack_bytes_to_json(bytes: &[u8]) -> serde_json::Value {
    if bytes.is_empty() {
        return serde_json::Value::Null;
    }
    match decode_wire_value(bytes) {
        Ok(v) => rmpv_to_json(&v),
        Err(_) => serde_json::Value::Null,
    }
}
