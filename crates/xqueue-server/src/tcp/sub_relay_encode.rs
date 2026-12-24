//! Direct MessagePack frame encoders for TCP `RelaySubscribe` live and replay messages
//! using pre-encoded static fixstr keys and zero-allocation `CompactRelayEntry` fields.

use bytes::{BufMut, BytesMut};
use xqueue_core::codec::{write_js_safe_i64, write_js_safe_u64};
use xqueue_core::relay::{CompactRelayEntry, RelayInboxEntry};

#[inline]
fn write_str_fast(buf: &mut BytesMut, s: &str) {
    let b = s.as_bytes();
    let len = b.len();
    if len < 32 {
        buf.extend_from_slice(&[0xa0 | (len as u8)]);
        buf.extend_from_slice(b);
    } else if len <= 255 {
        buf.extend_from_slice(&[0xd9, len as u8]);
        buf.extend_from_slice(b);
    } else {
        let _ = rmp::encode::write_str(&mut buf.writer(), s);
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_relay_fields_into(
    buf: &mut BytesMut,
    ns: &str,
    nid: &str,
    seq: u64,
    topic: &str,
    data: &str,
    mid: &str,
    ts: i64,
    ep_len: u32,
    write_eps: impl FnOnce(&mut BytesMut),
    bl: usize,
    dr: u64,
    lag: bool,
) {
    buf.reserve(176 + ns.len() + nid.len() + topic.len() + data.len());
    let start = buf.len();
    buf.put_u32(0);
    buf.extend_from_slice(b"\x89\xa4type\xacrelayMessage\xa9namespace");
    write_str_fast(buf, ns);
    buf.extend_from_slice(b"\xa6nodeId");
    write_str_fast(buf, nid);
    buf.extend_from_slice(b"\xa3seq");
    let _ = write_js_safe_u64(&mut buf.writer(), seq);
    buf.extend_from_slice(b"\xabendpointIds");
    let _ = rmp::encode::write_array_len(&mut buf.writer(), ep_len);
    write_eps(buf);
    buf.extend_from_slice(b"\xa7message\x85\xa5topic");
    write_str_fast(buf, topic);
    buf.extend_from_slice(b"\xa4data");
    write_str_fast(buf, data);
    buf.extend_from_slice(b"\xa3mid");
    write_str_fast(buf, mid);
    buf.extend_from_slice(b"\xa2ts");
    let _ = write_js_safe_i64(&mut buf.writer(), ts);
    buf.extend_from_slice(b"\xa8retained\xc2\xa7backlog");
    let _ = write_js_safe_u64(&mut buf.writer(), bl as u64);
    buf.extend_from_slice(b"\xa7dropped");
    let _ = write_js_safe_u64(&mut buf.writer(), dr);
    buf.extend_from_slice(if lag { b"\xa7lagging\xc3" } else { b"\xa7lagging\xc2" });
    let payload_len = (buf.len() - start - 4) as u32;
    buf[start..start + 4].copy_from_slice(&payload_len.to_be_bytes());
}

pub(super) fn encode_relay_msg_into(
    buf: &mut BytesMut,
    ns: &str,
    nid: &str,
    e: &RelayInboxEntry,
    bl: usize,
    dr: u64,
    lag: bool,
) {
    encode_relay_fields_into(
        buf,
        ns,
        nid,
        e.seq,
        &e.topic,
        &e.data,
        &e.mid,
        e.ts,
        e.endpoint_ids.len() as u32,
        |b| {
            for ep in &e.endpoint_ids {
                write_str_fast(b, ep);
            }
        },
        bl,
        dr,
        lag,
    );
}

pub(super) fn encode_compact_relay_msg_into(
    buf: &mut BytesMut,
    ns: &str,
    nid: &str,
    e: &CompactRelayEntry,
    bl: usize,
    dr: u64,
    lag: bool,
) {
    e.mid.with_str(|mid| {
        encode_relay_fields_into(
            buf,
            ns,
            nid,
            e.seq,
            e.topic.as_str(),
            e.data.as_str(),
            mid,
            e.ts,
            e.endpoint_ids.len() as u32,
            |b| {
                for ep in &e.endpoint_ids {
                    write_str_fast(b, ep.as_str());
                }
            },
            bl,
            dr,
            lag,
        );
    });
}
