use crate::error::{XQueueError, XResult};
use crate::types::MAX_MSGPACK_DEPTH;

const BANNED_EXT_TYPES: &[i8] = &[0x62, 0x69, 0x70, 0x72];

/// Validate an entire MessagePack frame payload without allocating any AST.
pub fn validate_msgpack_frame(buf: &[u8]) -> XResult<()> {
    let end = scan_msgpack_value(buf, 0, MAX_MSGPACK_DEPTH)?;
    if end != buf.len() {
        return Err(XQueueError::InvalidFrame(
            "Trailing bytes after MessagePack value".into(),
        ));
    }
    Ok(())
}

/// Scan a single MessagePack value starting at `start`, returning the byte index immediately
/// after the value. Completely iterative (zero recursion, zero heap allocation).
pub fn scan_msgpack_value(buf: &[u8], start: usize, max_depth: usize) -> XResult<usize> {
    scan_msgpack_value_flags(buf, start, max_depth).map(|(end, _)| end)
}

/// Fast zero-stack validation for flat MessagePack fixmaps (`0x80..=0x8f`) containing
/// only scalar/string keys and primitive values (99% of job payloads). Returns `Some(end)`
/// on hit, or `None` to fall back cleanly to the general iterative stack scanner.
#[inline]
fn try_scan_flat_fixmap(buf: &[u8], start: usize) -> Option<usize> {
    let tag = *buf.get(start)?;
    if !(0x80..=0x8f).contains(&tag) {
        return None;
    }
    let count = ((tag & 0x0f) as usize) * 2;
    let mut pos = start + 1;
    if count > buf.len().saturating_sub(pos) {
        return None;
    }
    for _ in 0..count {
        let t = *buf.get(pos)?;
        pos += 1;
        match t {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
            0xa0..=0xbf => {
                let len = (t & 0x1f) as usize;
                let end = pos.checked_add(len)?;
                let slice = buf.get(pos..end)?;
                if !slice.is_ascii() && std::str::from_utf8(slice).is_err() {
                    return None;
                }
                pos = end;
            }
            0xcc | 0xd0 => pos = pos.checked_add(1)?,
            0xcd | 0xd1 => pos = pos.checked_add(2)?,
            0xca | 0xce | 0xd2 => pos = pos.checked_add(4)?,
            0xcb => pos = pos.checked_add(8)?,
            0xd9 => {
                let len = *buf.get(pos)? as usize;
                pos += 1;
                let end = pos.checked_add(len)?;
                let slice = buf.get(pos..end)?;
                if !slice.is_ascii() && std::str::from_utf8(slice).is_err() {
                    return None;
                }
                pos = end;
            }
            _ => return None,
        }
        if pos > buf.len() {
            return None;
        }
    }
    Some(pos)
}

/// Same as `scan_msgpack_value`, also returning `needs_normalize = true` if any `Ext(0)`
/// (`undefined`) or 64-bit integer (`0xcf`/`0xd3`) appears inside the scanned value.
pub fn scan_msgpack_value_flags(
    buf: &[u8],
    start: usize,
    max_depth: usize,
) -> XResult<(usize, bool)> {
    if start >= buf.len() {
        return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
    }
    if max_depth >= 2
        && let Some(end) = try_scan_flat_fixmap(buf, start)
    {
        return Ok((end, false));
    }
    let cap = max_depth.min(MAX_MSGPACK_DEPTH);
    let mut stack = [0usize; MAX_MSGPACK_DEPTH + 1];
    let mut sp = 1usize;
    stack[0] = 1;
    let mut pending: usize = 1;
    let mut pos = start;
    let mut needs_normalize = false;

    while sp > 0 {
        let top = sp - 1;
        if stack[top] == 0 {
            sp -= 1;
            continue;
        }
        stack[top] -= 1;
        pending -= 1;

        if pos >= buf.len() {
            return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
        }
        let tag = buf[pos];
        pos += 1;

        match tag {
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
            0xc1 => {
                return Err(XQueueError::InvalidFrame("Reserved opcode 0xc1".into()));
            }
            0x80..=0x8f => push_container(&mut stack, &mut sp, &mut pending, ((tag & 0x0f) as usize) * 2, buf.len() - pos, cap)?,
            0x90..=0x9f => push_container(&mut stack, &mut sp, &mut pending, (tag & 0x0f) as usize, buf.len() - pos, cap)?,
            0xa0..=0xbf => pos = check_utf8_slice(buf, pos, (tag & 0x1f) as usize)?,
            0xc4 => { let len = read_u8(buf, &mut pos)? as usize; pos = skip_bytes(buf, pos, len)?; }
            0xc5 => { let len = read_u16(buf, &mut pos)? as usize; pos = skip_bytes(buf, pos, len)?; }
            0xc6 => { let len = read_u32(buf, &mut pos)? as usize; pos = skip_bytes(buf, pos, len)?; }
            0xc7..=0xc9 => {
                let len = match tag {
                    0xc7 => read_u8(buf, &mut pos)? as usize,
                    0xc8 => read_u16(buf, &mut pos)? as usize,
                    _ => read_u32(buf, &mut pos)? as usize,
                };
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                if ext_type == 0 { needs_normalize = true; }
                pos = skip_bytes(buf, pos, len)?;
            }
            0xca | 0xce | 0xd2 => pos = skip_bytes(buf, pos, 4)?,
            0xcb => pos = skip_bytes(buf, pos, 8)?,
            0xcf | 0xd3 => { needs_normalize = true; pos = skip_bytes(buf, pos, 8)?; }
            0xcc | 0xd0 => pos = skip_bytes(buf, pos, 1)?,
            0xcd | 0xd1 => pos = skip_bytes(buf, pos, 2)?,
            0xd4..=0xd8 => {
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                if ext_type == 0 { needs_normalize = true; }
                pos = skip_bytes(buf, pos, 1usize << (tag - 0xd4))?;
            }
            0xd9 => { let len = read_u8(buf, &mut pos)? as usize; pos = check_utf8_slice(buf, pos, len)?; }
            0xda => { let len = read_u16(buf, &mut pos)? as usize; pos = check_utf8_slice(buf, pos, len)?; }
            0xdb => { let len = read_u32(buf, &mut pos)? as usize; pos = check_utf8_slice(buf, pos, len)?; }
            0xdc => {
                let count = read_u16(buf, &mut pos)? as usize;
                push_container(&mut stack, &mut sp, &mut pending, count, buf.len() - pos, cap)?;
            }
            0xdd => {
                let count = read_u32(buf, &mut pos)? as usize;
                push_container(&mut stack, &mut sp, &mut pending, count, buf.len() - pos, cap)?;
            }
            0xde => {
                let count = read_u16(buf, &mut pos)? as usize;
                push_container(&mut stack, &mut sp, &mut pending, count * 2, buf.len() - pos, cap)?;
            }
            0xdf => {
                let count = read_u32(buf, &mut pos)? as usize;
                let needed = count
                    .checked_mul(2)
                    .ok_or_else(|| XQueueError::InvalidFrame("Map length overflow".into()))?;
                push_container(&mut stack, &mut sp, &mut pending, needed, buf.len() - pos, cap)?;
            }
        }
    }

    Ok((pos, needs_normalize))
}

#[inline]
fn push_container(
    stack: &mut [usize; MAX_MSGPACK_DEPTH + 1],
    sp: &mut usize,
    pending: &mut usize,
    needed: usize,
    remaining_bytes: usize,
    max_depth: usize,
) -> XResult<()> {
    if needed == 0 {
        return Ok(());
    }
    if *sp >= max_depth {
        return Err(XQueueError::InvalidFrame(format!(
            "MessagePack nesting depth exceeds maximum {max_depth}"
        )));
    }
    let next_pending = pending
        .checked_add(needed)
        .ok_or_else(|| XQueueError::InvalidFrame("Container size overflow".into()))?;
    if next_pending > remaining_bytes {
        return Err(XQueueError::InvalidFrame(
            "Declared container length exceeds remaining bytes".into(),
        ));
    }
    *pending = next_pending;
    stack[*sp] = needed;
    *sp += 1;
    Ok(())
}

#[inline]
fn check_ext_type(ext_type: i8) -> XResult<()> {
    if BANNED_EXT_TYPES.contains(&ext_type) {
        return Err(XQueueError::InvalidFrame(format!(
            "Disallowed MessagePack extension type 0x{:02x}",
            ext_type as u8
        )));
    }
    Ok(())
}

#[inline]
fn read_u8(buf: &[u8], pos: &mut usize) -> XResult<u8> {
    if *pos >= buf.len() {
        return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
    }
    let v = buf[*pos];
    *pos += 1;
    Ok(v)
}

#[inline]
fn read_i8(buf: &[u8], pos: &mut usize) -> XResult<i8> {
    Ok(read_u8(buf, pos)? as i8)
}

#[inline]
pub(super) fn read_u16(buf: &[u8], pos: &mut usize) -> XResult<u16> {
    if *pos + 2 > buf.len() {
        return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
    }
    let v = u16::from_be_bytes([buf[*pos], buf[*pos + 1]]);
    *pos += 2;
    Ok(v)
}

#[inline]
pub(super) fn read_u32(buf: &[u8], pos: &mut usize) -> XResult<u32> {
    if *pos + 4 > buf.len() {
        return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
    }
    let v = u32::from_be_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
    *pos += 4;
    Ok(v)
}

#[inline]
fn skip_bytes(buf: &[u8], pos: usize, len: usize) -> XResult<usize> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| XQueueError::InvalidFrame("Slice length overflow".into()))?;
    if end > buf.len() {
        return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
    }
    Ok(end)
}

#[inline]
pub(crate) fn utf8_str_fast(slice: &[u8]) -> Option<&str> {
    if slice.is_ascii() {
        // SAFETY: Every ASCII byte (< 0x80) is unconditionally valid UTF-8.
        Some(unsafe { std::str::from_utf8_unchecked(slice) })
    } else {
        std::str::from_utf8(slice).ok()
    }
}

#[inline]
fn check_utf8_slice(buf: &[u8], pos: usize, len: usize) -> XResult<usize> {
    let end = skip_bytes(buf, pos, len)?;
    let slice = &buf[pos..end];
    if !slice.is_ascii() && std::str::from_utf8(slice).is_err() {
        return Err(XQueueError::InvalidFrame(
            "Invalid UTF-8 in MessagePack string".into(),
        ));
    }
    Ok(end)
}
