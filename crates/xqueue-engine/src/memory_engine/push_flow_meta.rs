//! Zero-AST raw MessagePack metadata validator for atomic `PUSHF` flow graphs.
//! Verifies `__parentId`, `__parentQueue`, and `__childrenIds` directly on raw bytes.

use ahash::AHashMap;
use xqueue_core::codec::scan_msgpack_value;
use xqueue_core::error::{XQueueError, XResult};
use xqueue_core::{AtomicFlowJobInput, CompactJobId, MAX_MSGPACK_DEPTH};

#[inline]
fn mp_read_len(
    buf: &[u8],
    pos: &mut usize,
    fix_lo: u8,
    fix_hi: u8,
    u16_tag: u8,
    u32_tag: u8,
) -> Option<usize> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    if (fix_lo..=fix_hi).contains(&tag) {
        Some((tag - fix_lo) as usize)
    } else if tag == u16_tag {
        let b = buf.get(*pos..*pos + 2)?;
        *pos += 2;
        Some(u16::from_be_bytes([b[0], b[1]]) as usize)
    } else if tag == u32_tag {
        let b = buf.get(*pos..*pos + 4)?;
        *pos += 4;
        Some(u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize)
    } else {
        None
    }
}

#[inline]
fn mp_read_str<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a str> {
    let tag = *buf.get(*pos)?;
    *pos += 1;
    let len = match tag {
        0xa0..=0xbf => (tag & 0x1f) as usize,
        0xd9 => {
            let v = *buf.get(*pos)? as usize;
            *pos += 1;
            v
        }
        0xda => {
            let b = buf.get(*pos..*pos + 2)?;
            *pos += 2;
            u16::from_be_bytes([b[0], b[1]]) as usize
        }
        0xdb => {
            let b = buf.get(*pos..*pos + 4)?;
            *pos += 4;
            u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize
        }
        _ => return None,
    };
    let end = pos.checked_add(len)?;
    let s = std::str::from_utf8(buf.get(*pos..end)?).ok()?;
    *pos = end;
    Some(s)
}

pub(super) fn validate_flow_data_metadata(
    jobs: &[AtomicFlowJobInput],
    by_id: &AHashMap<CompactJobId, usize>,
) -> XResult<()> {
    for node in jobs {
        let buf = &node.input.data_msgpack;
        let mut pos = 0usize;
        let Some(pairs) = mp_read_len(buf, &mut pos, 0x80, 0x8f, 0xde, 0xdf) else {
            return Err(XQueueError::validation("flow job data must be an object"));
        };
        let mut got_pid: Option<&str> = None;
        let mut got_pq: Option<&str> = None;
        let mut children_matched = node.input.children_ids.is_empty();

        for _ in 0..pairs {
            let key = match mp_read_str(buf, &mut pos) {
                Some(k) => k,
                None => {
                    pos = scan_msgpack_value(buf, pos, MAX_MSGPACK_DEPTH)?;
                    pos = scan_msgpack_value(buf, pos, MAX_MSGPACK_DEPTH)?;
                    continue;
                }
            };
            match key {
                "__parentId" => {
                    let saved = pos;
                    if let Some(s) = mp_read_str(buf, &mut pos) {
                        got_pid = Some(s);
                    } else {
                        pos = scan_msgpack_value(buf, saved, MAX_MSGPACK_DEPTH)?;
                    }
                }
                "__parentQueue" => {
                    let saved = pos;
                    if let Some(s) = mp_read_str(buf, &mut pos) {
                        got_pq = Some(s);
                    } else {
                        pos = scan_msgpack_value(buf, saved, MAX_MSGPACK_DEPTH)?;
                    }
                }
                "__childrenIds" if !node.input.children_ids.is_empty() => {
                    let saved = pos;
                    if let Some(arr_len) = mp_read_len(buf, &mut pos, 0x90, 0x9f, 0xdc, 0xdd)
                        && arr_len == node.input.children_ids.len()
                    {
                        let mut ok = true;
                        for cid in &node.input.children_ids {
                            match mp_read_str(buf, &mut pos) {
                                Some(s) if cid.with_str(|cs| s == cs) => {}
                                _ => {
                                    ok = false;
                                    break;
                                }
                            }
                        }
                        children_matched = ok;
                        if !ok {
                            pos = scan_msgpack_value(buf, saved, MAX_MSGPACK_DEPTH)?;
                        }
                    } else {
                        children_matched = false;
                        pos = scan_msgpack_value(buf, saved, MAX_MSGPACK_DEPTH)?;
                    }
                }
                _ => {
                    pos = scan_msgpack_value(buf, pos, MAX_MSGPACK_DEPTH)?;
                }
            }
        }

        if let Some(ref pid) = node.input.parent_id {
            let parent = &jobs[by_id[pid]];
            let ok_pid = got_pid.is_some_and(|s| pid.with_str(|ps| s == ps));
            let ok_pq = got_pq == Some(parent.queue.as_str());
            if !ok_pid || !ok_pq {
                return Err(XQueueError::validation(format!(
                    "flow child {} metadata does not match parent {pid}",
                    node.id
                )));
            }
        }
        if !children_matched {
            return Err(XQueueError::validation(format!(
                "flow parent {} children does not match the canonical flow topology",
                node.id
            )));
        }
    }
    Ok(())
}
