//! Direct framed MessagePack reply encoders for remote SPSC cross-core responses.

use crate::tcp_dispatch::error_reply;
use xqueue_core::codec::encode_job_into;
use xqueue_core::error::XQueueError;
use xqueue_core::{CompactJobId, Job};

pub(super) fn append_payload_frame(out: &mut Vec<u8>, payload: &[u8]) {
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
}

pub(super) fn append_err_frame(out: &mut Vec<u8>, err: XQueueError, req_id: Option<&str>) {
    append_payload_frame(out, &error_reply(err, req_id).into_msgpack());
}

fn append_framed(out: &mut Vec<u8>, f: impl FnOnce(&mut Vec<u8>)) {
    let start = out.len();
    out.extend_from_slice(&[0u8; 4]);
    f(out);
    let len = (out.len() - start - 4) as u32;
    out[start..start + 4].copy_from_slice(&len.to_be_bytes());
}

pub(super) fn append_ok_frame(out: &mut Vec<u8>, req_id: Option<&str>) {
    append_framed(out, |w| {
        let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 2 } else { 1 });
        let _ = rmp::encode::write_str(w, "ok");
        let _ = rmp::encode::write_bool(w, true);
        if let Some(rid) = req_id {
            let _ = rmp::encode::write_str(w, "reqId");
            let _ = rmp::encode::write_str(w, rid);
        }
    });
}

pub(super) fn append_ok_id_frame(out: &mut Vec<u8>, id: &CompactJobId, req_id: Option<&str>) {
    id.with_str(|s| {
        append_framed(out, |w| {
            let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
            let _ = rmp::encode::write_str(w, "ok");
            let _ = rmp::encode::write_bool(w, true);
            let _ = rmp::encode::write_str(w, "id");
            let _ = rmp::encode::write_str(w, s);
            if let Some(rid) = req_id {
                let _ = rmp::encode::write_str(w, "reqId");
                let _ = rmp::encode::write_str(w, rid);
            }
        });
    });
}

pub(super) fn append_ok_ids_frame(out: &mut Vec<u8>, ids: &[CompactJobId], req_id: Option<&str>) {
    append_framed(out, |w| {
        let _ = rmp::encode::write_map_len(w, if req_id.is_some() { 3 } else { 2 });
        let _ = rmp::encode::write_str(w, "ok");
        let _ = rmp::encode::write_bool(w, true);
        let _ = rmp::encode::write_str(w, "ids");
        let _ = rmp::encode::write_array_len(w, ids.len() as u32);
        for id in ids {
            id.with_str(|s| {
                let _ = rmp::encode::write_str(w, s);
            });
        }
        if let Some(rid) = req_id {
            let _ = rmp::encode::write_str(w, "reqId");
            let _ = rmp::encode::write_str(w, rid);
        }
    });
}

pub(super) fn append_jobs_frame(
    out: &mut Vec<u8>,
    items: &[(Job, Option<String>)],
    has_owner: bool,
    req_id: Option<&str>,
) {
    append_framed(out, |w| {
        let mut fields = 2u32;
        if has_owner { fields += 1; }
        if req_id.is_some() { fields += 1; }
        let _ = rmp::encode::write_map_len(w, fields);
        let _ = rmp::encode::write_str(w, "ok");
        let _ = rmp::encode::write_bool(w, true);
        let _ = rmp::encode::write_str(w, "jobs");
        let _ = rmp::encode::write_array_len(w, items.len() as u32);
        for (job, _) in items {
            let _ = encode_job_into(w, job, false);
        }
        if has_owner {
            let _ = rmp::encode::write_str(w, "tokens");
            let _ = rmp::encode::write_array_len(w, items.len() as u32);
            for (_, tok) in items {
                match tok {
                    Some(s) => { let _ = rmp::encode::write_str(w, s); }
                    None => { let _ = rmp::encode::write_nil(w); }
                }
            }
        }
        if let Some(rid) = req_id {
            let _ = rmp::encode::write_str(w, "reqId");
            let _ = rmp::encode::write_str(w, rid);
        }
    });
}
