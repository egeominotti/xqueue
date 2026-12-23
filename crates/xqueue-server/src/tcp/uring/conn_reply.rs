//! Inline zero-alloc MessagePack direct reply encoders for `UringConn`.

use super::conn::UringConn;
use xqueue_core::codec::write_js_safe_u64;
use xqueue_core::{CompactJobId, now_ms};

impl UringConn {
    pub(super) fn queue_ok_direct(&mut self, req_id: Option<&str>) -> bool {
        self.write_framed_inline(32 + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 2 } else { 1 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_ok_id_direct(&mut self, id: &CompactJobId, req_id: Option<&str>) -> bool {
        const PFX_2: &[u8] = &[0x82, 0xa2, b'o', b'k', 0xc3, 0xa2, b'i', b'd'];
        const PFX_3: &[u8] = &[0x83, 0xa2, b'o', b'k', 0xc3, 0xa2, b'i', b'd'];
        const REQ_ID_KEY: &[u8] = &[0xa5, b'r', b'e', b'q', b'I', b'd'];
        id.with_str(|s| {
            let rid_len = req_id.map_or(0, str::len);
            self.write_framed_inline(24 + s.len() + rid_len, |w| {
                w.extend_from_slice(if req_id.is_some() { PFX_3 } else { PFX_2 });
                if s.len() <= 31 {
                    w.push(0xa0 | s.len() as u8);
                    w.extend_from_slice(s.as_bytes());
                } else if s.len() <= 255 {
                    w.push(0xd9);
                    w.push(s.len() as u8);
                    w.extend_from_slice(s.as_bytes());
                } else {
                    let _ = rmp::encode::write_str(w, s);
                }
                if let Some(rid) = req_id {
                    w.extend_from_slice(REQ_ID_KEY);
                    if rid.len() <= 31 {
                        w.push(0xa0 | rid.len() as u8);
                        w.extend_from_slice(rid.as_bytes());
                    } else {
                        let _ = rmp::encode::write_str(w, rid);
                    }
                }
            })
        })
    }

    pub(super) fn queue_ok_ids_direct(&mut self, ids: &[CompactJobId], req_id: Option<&str>) -> bool {
        self.write_framed_inline(32 + ids.len() * 38, |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "ids");
            let _ = rmp::encode::write_array_len(w, ids.len() as u32);
            for id in ids {
                id.with_str(|s| { let _ = rmp::encode::write_str(w, s); });
            }
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_ping_direct(&mut self, req_id: Option<&str>) -> bool {
        self.write_framed_inline(48 + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "data");
            let _ = rmp::encode::write_map_len(w, 2);
            let _ = rmp::encode::write_str(w, "pong");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "time");
            let _ = rmp::encode::write_u64(w, now_ms().max(0) as u64);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_state_direct(&mut self, id: &str, state: &str, req_id: Option<&str>) -> bool {
        self.write_framed_inline(48 + id.len() + state.len() + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 4 } else { 3 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "id");
            let _ = rmp::encode::write_str(w, id);
            let _ = rmp::encode::write_str(w, "state");
            let _ = rmp::encode::write_str(w, state);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_relay_publish_direct(
        &mut self, mid: &str, nodes: u64, endpoints: u64, req_id: Option<&str>,
    ) -> bool {
        self.write_framed_inline(80 + mid.len() + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "data");
            let _ = rmp::encode::write_map_len(w, 3);
            let _ = rmp::encode::write_str(w, "mid");
            let _ = rmp::encode::write_str(w, mid);
            let _ = rmp::encode::write_str(w, "nodes");
            let _ = write_js_safe_u64(w, nodes);
            let _ = rmp::encode::write_str(w, "endpoints");
            let _ = write_js_safe_u64(w, endpoints);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }

    pub(super) fn queue_relay_ack_direct(&mut self, acked: u64, req_id: Option<&str>) -> bool {
        self.write_framed_inline(56 + req_id.map_or(0, str::len), |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "data");
            let _ = rmp::encode::write_map_len(w, 1);
            let _ = rmp::encode::write_str(w, "acked");
            let _ = write_js_safe_u64(w, acked);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        })
    }
}
