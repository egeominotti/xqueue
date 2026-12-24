//! Zero-AST streaming MessagePack-to-JSON transcoder (`msgpack_slice_to_json_bytes`).
//! Eliminates `rmpv::Value` + `serde_json::Value` + `BTreeMap` allocations on HTTP REST
//! `pull-batch` and other MessagePack-backed JSON responses while guaranteeing exact JSON parity.

use crate::types::MAX_MSGPACK_DEPTH;

#[inline]
fn read_u16_be(buf: &[u8], pos: &mut usize) -> Result<u16, ()> {
    let b: [u8; 2] = buf.get(*pos..*pos + 2).ok_or(())?.try_into().map_err(|_| ())?;
    *pos += 2;
    Ok(u16::from_be_bytes(b))
}

#[inline]
fn read_u32_be(buf: &[u8], pos: &mut usize) -> Result<u32, ()> {
    let b: [u8; 4] = buf.get(*pos..*pos + 4).ok_or(())?.try_into().map_err(|_| ())?;
    *pos += 4;
    Ok(u32::from_be_bytes(b))
}

#[inline]
fn read_u64_be(buf: &[u8], pos: &mut usize) -> Result<u64, ()> {
    let b: [u8; 8] = buf.get(*pos..*pos + 8).ok_or(())?.try_into().map_err(|_| ())?;
    *pos += 8;
    Ok(u64::from_be_bytes(b))
}

#[inline]
fn write_u64_dec(out: &mut Vec<u8>, mut v: u64) {
    if v < 10 {
        out.push(b'0' + v as u8);
        return;
    }
    let mut tmp = [0u8; 20];
    let mut i = 20;
    while v > 0 {
        i -= 1;
        tmp[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
    out.extend_from_slice(&tmp[i..]);
}

#[inline]
fn write_i64_dec(out: &mut Vec<u8>, v: i64) {
    if v < 0 {
        out.push(b'-');
        write_u64_dec(out, v.unsigned_abs());
    } else {
        write_u64_dec(out, v as u64);
    }
}

#[inline]
fn write_json_str(out: &mut Vec<u8>, raw: &[u8]) -> Result<(), ()> {
    if raw.iter().all(|&b| (0x20..0x80).contains(&b) && b != b'"' && b != b'\\') {
        out.push(b'"');
        out.extend_from_slice(raw);
        out.push(b'"');
        return Ok(());
    }
    let s = std::str::from_utf8(raw).map_err(|_| ())?;
    serde_json::to_writer(out, s).map_err(|_| ())
}

#[inline]
fn write_json_f64(out: &mut Vec<u8>, v: f64) -> Result<(), ()> {
    if !v.is_finite() {
        out.extend_from_slice(b"null");
        return Ok(());
    }
    // Preserve integer JSON representation for JS-safe whole numbers encoded as f64 (e.g. epoch ms).
    if v.fract() == 0.0 && (-9_007_199_254_740_991.0..=9_007_199_254_740_991.0).contains(&v) {
        write_i64_dec(out, v as i64);
        return Ok(());
    }
    serde_json::to_writer(out, &v).map_err(|_| ())
}

fn transcode_value(buf: &[u8], pos: &mut usize, depth: usize, out: &mut Vec<u8>) -> Result<(), ()> {
    if depth > MAX_MSGPACK_DEPTH {
        return Err(());
    }
    let tag = *buf.get(*pos).ok_or(())?;
    *pos += 1;
    match tag {
        0x00..=0x7f => write_u64_dec(out, tag as u64),
        0xe0..=0xff => write_i64_dec(out, (tag as i8) as i64),
        0xc0 => out.extend_from_slice(b"null"),
        0xc2 => out.extend_from_slice(b"false"),
        0xc3 => out.extend_from_slice(b"true"),
        0xcc => {
            let v = *buf.get(*pos).ok_or(())?;
            *pos += 1;
            write_u64_dec(out, v as u64);
        }
        0xcd => {
            let v = read_u16_be(buf, pos)?;
            write_u64_dec(out, v as u64);
        }
        0xce => {
            let v = read_u32_be(buf, pos)?;
            write_u64_dec(out, v as u64);
        }
        0xcf => {
            let v = read_u64_be(buf, pos)?;
            write_u64_dec(out, v);
        }
        0xd0 => {
            let v = *buf.get(*pos).ok_or(())? as i8;
            *pos += 1;
            write_i64_dec(out, v as i64);
        }
        0xd1 => {
            let v = read_u16_be(buf, pos)? as i16;
            write_i64_dec(out, v as i64);
        }
        0xd2 => {
            let v = read_u32_be(buf, pos)? as i32;
            write_i64_dec(out, v as i64);
        }
        0xd3 => {
            let v = read_u64_be(buf, pos)? as i64;
            write_i64_dec(out, v);
        }
        0xca => {
            let v = f32::from_bits(read_u32_be(buf, pos)?) as f64;
            write_json_f64(out, v)?;
        }
        0xcb => {
            let v = f64::from_bits(read_u64_be(buf, pos)?);
            write_json_f64(out, v)?;
        }
        0xa0..=0xbf => {
            let len = (tag & 0x1f) as usize;
            let raw = buf.get(*pos..*pos + len).ok_or(())?;
            *pos += len;
            write_json_str(out, raw)?;
        }
        0xd9 => {
            let len = *buf.get(*pos).ok_or(())? as usize;
            *pos += 1;
            let raw = buf.get(*pos..*pos + len).ok_or(())?;
            *pos += len;
            write_json_str(out, raw)?;
        }
        0xda => {
            let len = read_u16_be(buf, pos)? as usize;
            let raw = buf.get(*pos..*pos + len).ok_or(())?;
            *pos += len;
            write_json_str(out, raw)?;
        }
        0xdb => {
            let len = read_u32_be(buf, pos)? as usize;
            let raw = buf.get(*pos..*pos + len).ok_or(())?;
            *pos += len;
            write_json_str(out, raw)?;
        }
        0x90..=0x9f | 0xdc | 0xdd => {
            let len = match tag {
                0x90..=0x9f => (tag & 0x0f) as usize,
                0xdc => read_u16_be(buf, pos)? as usize,
                _ => read_u32_be(buf, pos)? as usize,
            };
            out.push(b'[');
            for i in 0..len {
                if i > 0 {
                    out.push(b',');
                }
                transcode_value(buf, pos, depth + 1, out)?;
            }
            out.push(b']');
        }
        0x80..=0x8f | 0xde | 0xdf => {
            let len = match tag {
                0x80..=0x8f => (tag & 0x0f) as usize,
                0xde => read_u16_be(buf, pos)? as usize,
                _ => read_u32_be(buf, pos)? as usize,
            };
            out.push(b'{');
            for i in 0..len {
                if i > 0 {
                    out.push(b',');
                }
                let ktag = *buf.get(*pos).ok_or(())?;
                let klen = match ktag {
                    0xa0..=0xbf => {
                        *pos += 1;
                        (ktag & 0x1f) as usize
                    }
                    0xd9 => {
                        *pos += 1;
                        let n = *buf.get(*pos).ok_or(())? as usize;
                        *pos += 1;
                        n
                    }
                    0xda => {
                        *pos += 1;
                        read_u16_be(buf, pos)? as usize
                    }
                    0xdb => {
                        *pos += 1;
                        read_u32_be(buf, pos)? as usize
                    }
                    _ => return Err(()),
                };
                let kraw = buf.get(*pos..*pos + klen).ok_or(())?;
                *pos += klen;
                write_json_str(out, kraw)?;
                out.push(b':');
                transcode_value(buf, pos, depth + 1, out)?;
            }
            out.push(b'}');
        }
        0xd4 if buf.get(*pos) == Some(&0x00) && *pos + 2 <= buf.len() => {
            *pos += 2;
            out.extend_from_slice(b"null");
        }
        _ => return Err(()),
    }
    Ok(())
}

/// Error returned when a MessagePack slice cannot be streamed directly to JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MsgPackJsonError;

/// Stream a validated MessagePack payload directly into UTF-8 JSON bytes with zero AST allocations.
pub fn msgpack_slice_to_json_bytes(buf: &[u8], out: &mut Vec<u8>) -> Result<(), MsgPackJsonError> {
    let mut pos = 0usize;
    transcode_value(buf, &mut pos, 0, out).map_err(|_| MsgPackJsonError)?;
    if pos != buf.len() {
        return Err(MsgPackJsonError);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::msgpack_slice_to_json_bytes;
    use crate::codec::{json_to_msgpack_bytes, msgpack_bytes_to_json};

    #[test]
    fn streaming_msgpack_to_json_matches_ast_decoder() {
        let sample = serde_json::json!({
            "ok": true,
            "jobs": [
                {
                    "id": "019d0000-0000-7000-8000-000000000001",
                    "name": "esc\"\\line\n\tuni-\u{2764}",
                    "data": { "a": 1, "neg": -42, "ts": 1766500000000i64, "f": 3.25, "n": null, "b": false },
                    "tags": ["gpu", "eu"],
                    "empty": []
                }
            ],
            "tokens": ["tok-1"]
        });
        let mp = json_to_msgpack_bytes(&sample).unwrap();
        let mut out = Vec::new();
        msgpack_slice_to_json_bytes(&mp, &mut out).unwrap();
        let parsed: serde_json::Value = serde_json::from_slice(&out).unwrap();
        assert_eq!(parsed, msgpack_bytes_to_json(&mp));
    }
}
