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
/// after the value. Completely iterative (zero recursion) and O(n) time, O(depth) stack.
pub fn scan_msgpack_value(buf: &[u8], start: usize, max_depth: usize) -> XResult<usize> {
    if start >= buf.len() {
        return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
    }
    // Stack holds remaining element counts per open container level.
    let mut stack: Vec<usize> = Vec::with_capacity(16);
    stack.push(1);
    let mut pending: usize = 1;
    let mut pos = start;

    while let Some(rem) = stack.last_mut() {
        if *rem == 0 {
            stack.pop();
            continue;
        }
        *rem -= 1;
        pending -= 1;

        if pos >= buf.len() {
            return Err(XQueueError::InvalidFrame("Unexpected EOF".into()));
        }
        let tag = buf[pos];
        pos += 1;

        match tag {
            // positive fixint 0x00..=0x7f, nil 0xc0, false 0xc2, true 0xc3, negative fixint 0xe0..=0xff
            0x00..=0x7f | 0xc0 | 0xc2 | 0xc3 | 0xe0..=0xff => {}
            // Never used opcode
            0xc1 => {
                return Err(XQueueError::InvalidFrame("Reserved opcode 0xc1".into()));
            }
            // fixmap 0x80..=0x8f
            0x80..=0x8f => {
                let count = (tag & 0x0f) as usize;
                push_container(&mut stack, &mut pending, count * 2, buf.len() - pos, max_depth)?;
            }
            // fixarray 0x90..=0x9f
            0x90..=0x9f => {
                let count = (tag & 0x0f) as usize;
                push_container(&mut stack, &mut pending, count, buf.len() - pos, max_depth)?;
            }
            // fixstr 0xa0..=0xbf
            0xa0..=0xbf => {
                let len = (tag & 0x1f) as usize;
                pos = check_utf8_slice(buf, pos, len)?;
            }
            // bin8
            0xc4 => {
                let len = read_u8(buf, &mut pos)? as usize;
                pos = skip_bytes(buf, pos, len)?;
            }
            // bin16
            0xc5 => {
                let len = read_u16(buf, &mut pos)? as usize;
                pos = skip_bytes(buf, pos, len)?;
            }
            // bin32
            0xc6 => {
                let len = read_u32(buf, &mut pos)? as usize;
                pos = skip_bytes(buf, pos, len)?;
            }
            // ext8
            0xc7 => {
                let len = read_u8(buf, &mut pos)? as usize;
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, len)?;
            }
            // ext16
            0xc8 => {
                let len = read_u16(buf, &mut pos)? as usize;
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, len)?;
            }
            // ext32
            0xc9 => {
                let len = read_u32(buf, &mut pos)? as usize;
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, len)?;
            }
            // float32 / uint32 / int32
            0xca | 0xce | 0xd2 => pos = skip_bytes(buf, pos, 4)?,
            // float64 / uint64 / int64
            0xcb | 0xcf | 0xd3 => pos = skip_bytes(buf, pos, 8)?,
            // uint8 / int8
            0xcc | 0xd0 => pos = skip_bytes(buf, pos, 1)?,
            // uint16 / int16
            0xcd | 0xd1 => pos = skip_bytes(buf, pos, 2)?,
            // fixext 1, 2, 4, 8, 16
            0xd4 => {
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, 1)?;
            }
            0xd5 => {
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, 2)?;
            }
            0xd6 => {
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, 4)?;
            }
            0xd7 => {
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, 8)?;
            }
            0xd8 => {
                let ext_type = read_i8(buf, &mut pos)?;
                check_ext_type(ext_type)?;
                pos = skip_bytes(buf, pos, 16)?;
            }
            // str8
            0xd9 => {
                let len = read_u8(buf, &mut pos)? as usize;
                pos = check_utf8_slice(buf, pos, len)?;
            }
            // str16
            0xda => {
                let len = read_u16(buf, &mut pos)? as usize;
                pos = check_utf8_slice(buf, pos, len)?;
            }
            // str32
            0xdb => {
                let len = read_u32(buf, &mut pos)? as usize;
                pos = check_utf8_slice(buf, pos, len)?;
            }
            // array16
            0xdc => {
                let count = read_u16(buf, &mut pos)? as usize;
                push_container(&mut stack, &mut pending, count, buf.len() - pos, max_depth)?;
            }
            // array32
            0xdd => {
                let count = read_u32(buf, &mut pos)? as usize;
                push_container(&mut stack, &mut pending, count, buf.len() - pos, max_depth)?;
            }
            // map16
            0xde => {
                let count = read_u16(buf, &mut pos)? as usize;
                push_container(&mut stack, &mut pending, count * 2, buf.len() - pos, max_depth)?;
            }
            // map32
            0xdf => {
                let count = read_u32(buf, &mut pos)? as usize;
                let needed = count
                    .checked_mul(2)
                    .ok_or_else(|| XQueueError::InvalidFrame("Map length overflow".into()))?;
                push_container(&mut stack, &mut pending, needed, buf.len() - pos, max_depth)?;
            }
        }
    }

    Ok(pos)
}

#[inline]
fn push_container(
    stack: &mut Vec<usize>,
    pending: &mut usize,
    needed: usize,
    remaining_bytes: usize,
    max_depth: usize,
) -> XResult<()> {
    if needed == 0 {
        return Ok(());
    }
    if stack.len() >= max_depth {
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
    stack.push(needed);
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
fn check_utf8_slice(buf: &[u8], pos: usize, len: usize) -> XResult<usize> {
    let end = skip_bytes(buf, pos, len)?;
    std::str::from_utf8(&buf[pos..end])
        .map_err(|_| XQueueError::InvalidFrame("Invalid UTF-8 in MessagePack string".into()))?;
    Ok(end)
}
