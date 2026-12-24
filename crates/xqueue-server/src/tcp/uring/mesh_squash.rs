//! Dragonfly-style cross-core command squashing & L1-local shard execution for `CoreMesh`.
//!
//! When multiple cores forward `PushMicroBatch` commands targeting the same queue in one
//! reactor tick, `execute_spsc_batch` squashes them into ONE single `try_push_plain_batch_sync`
//! critical section (1 shard write, 1 `job_index` write, 1 UUIDv7 batch CAS) before slicing
//! replies back to each originating socket over zero-syscall SPSC.

use super::UringShared;
use super::mesh::{CoreMesh, CoreMsg, PullBatchMsg};
use super::mesh_encode::{
    append_err_frame, append_jobs_frame, append_ok_frame, append_ok_id_frame, append_ok_ids_frame,
    append_payload_frame,
};
use crate::tcp_dispatch::{json_data, json_error};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use xqueue_core::{CompactStr, MAX_BATCH_COMMAND_ITEMS, PlainJobInput, PullOptions};

struct PendingPushSlice {
    from: usize,
    slot: usize,
    generation: u32,
    req_ids: Vec<Option<CompactStr>>,
    inputs: Vec<PlainJobInput>,
}

struct SquashGroup {
    queue: CompactStr,
    total_inputs: usize,
    slices: Vec<PendingPushSlice>,
}

/// Drain and execute a batch of SPSC messages on their exclusive owner core `my_id`.
/// Local `ReplyFrame`s are delivered immediately via `on_reply`; same-queue `PushMicroBatch`es
/// are squashed into a single shard operation before replying over zero-syscall SPSC.
pub(super) fn execute_spsc_batch(
    my_id: usize,
    msgs: &mut Vec<CoreMsg>,
    mesh: &Arc<CoreMesh>,
    shared: &Arc<UringShared>,
    mut on_reply: impl FnMut(usize, u32, Vec<u8>),
) {
    let mut push_groups: Vec<SquashGroup> = Vec::new();

    for msg in msgs.drain(..) {
        match msg {
            CoreMsg::ReplyFrame {
                slot,
                generation,
                frame,
            } => on_reply(slot, generation, frame),
            CoreMsg::PushMicroBatch {
                from,
                slot,
                generation,
                queue,
                inputs,
                req_ids,
            } => {
                let n = inputs.len();
                let slice = PendingPushSlice {
                    from,
                    slot,
                    generation,
                    req_ids,
                    inputs,
                };
                if let Some(grp) = push_groups
                    .iter_mut()
                    .find(|g| g.queue == queue && g.total_inputs + n <= MAX_BATCH_COMMAND_ITEMS)
                {
                    grp.total_inputs += n;
                    grp.slices.push(slice);
                } else {
                    push_groups.push(SquashGroup {
                        queue,
                        total_inputs: n,
                        slices: vec![slice],
                    });
                }
            }
            other => execute_single_remote(my_id, other, mesh, shared),
        }
    }

    for grp in push_groups {
        execute_squashed_pushes(my_id, grp, mesh, shared);
    }
}

fn execute_squashed_pushes(
    my_id: usize,
    mut grp: SquashGroup,
    mesh: &Arc<CoreMesh>,
    shared: &Arc<UringShared>,
) {
    if grp.slices.len() == 1 {
        let s = grp.slices.pop().unwrap();
        let mut frame = Vec::with_capacity(s.inputs.len() * 64);
        if s.inputs.len() == 1 {
            let inp = s.inputs.into_iter().next().unwrap();
            if let Some(res) = shared.backend.try_push_plain_sync(grp.queue.as_str(), inp) {
                match res {
                    Ok(id) => append_ok_id_frame(&mut frame, &id, s.req_ids[0].as_deref()),
                    Err(e) => append_err_frame(&mut frame, e, s.req_ids[0].as_deref()),
                }
            }
        } else if let Some(res) = shared
            .backend
            .try_push_plain_batch_sync(grp.queue.as_str(), s.inputs)
        {
            match res {
                Ok(ids) => {
                    for (id, rid) in ids.into_iter().zip(s.req_ids) {
                        append_ok_id_frame(&mut frame, &id, rid.as_deref());
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for rid in s.req_ids {
                        append_payload_frame(
                            &mut frame,
                            &json_error(msg.clone(), rid.as_deref()).into_msgpack(),
                        );
                    }
                }
            }
        }
        mesh.send_reply(my_id, s.from, s.slot, s.generation, frame);
        return;
    }

    // Dragonfly cross-core squash: combine all slices into 1 single shard batch push!
    let mut combined = Vec::with_capacity(grp.total_inputs);
    for s in &mut grp.slices {
        combined.append(&mut s.inputs);
    }
    if let Some(res) = shared
        .backend
        .try_push_plain_batch_sync(grp.queue.as_str(), combined)
    {
        match res {
            Ok(ids) => {
                let mut id_iter = ids.into_iter();
                for s in grp.slices {
                    let mut frame = Vec::with_capacity(s.req_ids.len() * 64);
                    for rid in s.req_ids {
                        if let Some(id) = id_iter.next() {
                            append_ok_id_frame(&mut frame, &id, rid.as_deref());
                        }
                    }
                    mesh.send_reply(my_id, s.from, s.slot, s.generation, frame);
                }
            }
            Err(e) => {
                let msg = e.to_string();
                for s in grp.slices {
                    let mut frame = Vec::with_capacity(s.req_ids.len() * 64);
                    for rid in s.req_ids {
                        append_payload_frame(
                            &mut frame,
                            &json_error(msg.clone(), rid.as_deref()).into_msgpack(),
                        );
                    }
                    mesh.send_reply(my_id, s.from, s.slot, s.generation, frame);
                }
            }
        }
    }
}

fn execute_single_remote(
    my_id: usize,
    msg: CoreMsg,
    mesh: &Arc<CoreMesh>,
    shared: &Arc<UringShared>,
) {
    match msg {
        CoreMsg::PushPlainBatch {
            from,
            slot,
            generation,
            queue,
            inputs,
            req_id,
        } => {
            let mut frame = Vec::with_capacity(64 + inputs.len() * 38);
            if let Some(res) = shared
                .backend
                .try_push_plain_batch_sync(queue.as_str(), inputs)
            {
                match res {
                    Ok(ids) => append_ok_ids_frame(&mut frame, &ids, req_id.as_deref()),
                    Err(e) => append_err_frame(&mut frame, e, req_id.as_deref()),
                }
            }
            mesh.send_reply(my_id, from, slot, generation, frame);
        }
        CoreMsg::PullBatch(req) => {
            let PullBatchMsg {
                from,
                slot,
                generation,
                conn_dead,
                queue,
                count,
                owner,
                lock_ttl_ms,
                tags,
                client_id,
                req_id,
                _permit,
            } = *req;
            if conn_dead.load(Ordering::Acquire) {
                return;
            }
            let has_owner = owner.is_some();
            let opts = PullOptions {
                timeout_ms: 0,
                owner: owner.map(CompactStr::into_string),
                lock_ttl_ms,
                tags: tags.into_iter().map(CompactStr::into_string).collect(),
                client_id: Some(client_id.into_string()),
                ..PullOptions::default()
            };
            let mut frame = Vec::with_capacity(64 + count.min(64) * 768);
            match shared.backend.try_pull_batch_encoded_sync(
                queue.as_str(),
                count,
                opts.clone(),
                has_owner,
                req_id.as_deref(),
                &mut frame,
            ) {
                Some(Ok(())) => mesh.send_reply(my_id, from, slot, generation, frame),
                Some(Err(e)) => {
                    frame.clear();
                    append_err_frame(&mut frame, e, req_id.as_deref());
                    mesh.send_reply(my_id, from, slot, generation, frame);
                }
                None => {
                    let mesh_c = Arc::clone(mesh);
                    let backend = Arc::clone(&shared.backend);
                    let q_owned = queue.into_string();
                    let rid_owned = req_id.map(CompactStr::into_string);
                    shared.tokio_handle.spawn(async move {
                        let _p = _permit;
                        let mut frame = Vec::with_capacity(64 + count * 192);
                        match backend.pull_batch(&q_owned, count, opts).await {
                            Ok(items) => {
                                append_jobs_frame(&mut frame, &items, has_owner, rid_owned.as_deref())
                            }
                            Err(e) => append_err_frame(&mut frame, e, rid_owned.as_deref()),
                        }
                        mesh_c.send_reply_from_any_thread(from, slot, generation, frame);
                    });
                }
            }
        }
        CoreMsg::AckBatch { from, slot, generation, ids, tokens, results, req_id } => {
            let mut frame = Vec::with_capacity(64);
            let tok_refs: Option<Vec<Option<&str>>> = tokens
                .as_ref()
                .map(|v| v.iter().map(|o| o.as_deref()).collect());
            let res_refs: Option<Vec<Option<&[u8]>>> = results
                .as_ref()
                .map(|v| v.iter().map(|o| o.as_deref()).collect());
            if let Some(res) = shared
                .backend
                .try_ack_batch_plain_sync(ids, tok_refs.as_deref(), res_refs.as_deref())
            {
                match res {
                    Ok(out) if out.ignored_ids.is_empty() => {
                        append_ok_frame(&mut frame, req_id.as_deref());
                    }
                    Ok(out) => append_payload_frame(
                        &mut frame,
                        &json_data(
                            serde_json::json!({
                                "ignoredIds": out.ignored_ids,
                                "ignoredIndices": out.ignored_indices,
                            }),
                            req_id.as_deref(),
                        )
                        .into_msgpack(),
                    ),
                    Err(e) => append_err_frame(&mut frame, e, req_id.as_deref()),
                }
            }
            mesh.send_reply(my_id, from, slot, generation, frame);
        }
        CoreMsg::PushMicroBatch { .. } | CoreMsg::ReplyFrame { .. } => {}
    }
}
