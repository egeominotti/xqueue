use super::scanner::{read_u16, read_u32, scan_msgpack_value};
use crate::types::MAX_MSGPACK_DEPTH;

/// Zero-copy extraction result for a top-level map's `"data"` field on `PUSH`.
pub struct FastPushExtracted<'a> {
    pub data_slice: &'a [u8],
}

/// Locate the exact raw byte slice of `"data"` inside a top-level MessagePack map
/// without decoding `"data"` into a dynamic AST!
pub fn extract_fast_push_data_slice(buf: &[u8]) -> Option<FastPushExtracted<'_>> {
    if buf.is_empty() {
        return None;
    }
    let mut pos = 0usize;
    let tag = buf[pos];
    pos += 1;
    let pairs = match tag {
        0x80..=0x8f => (tag & 0x0f) as usize,
        0xde => read_u16(buf, &mut pos).ok()? as usize,
        0xdf => read_u32(buf, &mut pos).ok()? as usize,
        _ => return None,
    };
    for _ in 0..pairs {
        let key_start = pos;
        let key_end = scan_msgpack_value(buf, key_start, 2).ok()?;
        let is_data = matches!(
            buf.get(key_start..key_end),
            Some([0xa4, b'd', b'a', b't', b'a'])
        );
        let val_start = key_end;
        let val_end = scan_msgpack_value(buf, val_start, MAX_MSGPACK_DEPTH).ok()?;
        if is_data {
            return Some(FastPushExtracted {
                data_slice: &buf[val_start..val_end],
            });
        }
        pos = val_end;
    }
    None
}
