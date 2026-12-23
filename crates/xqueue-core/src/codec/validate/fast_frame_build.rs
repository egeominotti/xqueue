//! Final validated `FastFrame` assembly from scanned single-pass fields.

use super::fast_frame::FastFrame;
use super::fast_readers::validate_plain_fields;
use crate::id::CompactJobId;
use crate::relay::{DEFAULT_RELAY_MAX_MESSAGE_SIZE, validate_relay_id_ref};
use crate::slab::{CompactBytes, CompactStr};
use crate::types::PlainJobInput;
use crate::validation::validate_queue_name;

pub(super) struct ScannedFastFields<'a> {
    pub cmd: &'a str,
    pub req_id: Option<&'a str>,
    pub queue: Option<&'a str>,
    pub id: Option<&'a str>,
    pub token: Option<&'a str>,
    pub owner: Option<&'a str>,
    pub lock_ttl_ms: Option<i64>,
    pub count: Option<usize>,
    pub job_name: Option<&'a str>,
    pub data_slice: Option<&'a [u8]>,
    pub data_str: Option<&'a str>,
    pub jobs_batch: Option<Vec<PlainJobInput>>,
    pub ids_batch: Option<Vec<CompactJobId>>,
    pub tokens_batch: Option<Vec<Option<&'a str>>>,
    pub tags: Option<Vec<&'a str>>,
    pub namespace: Option<&'a str>,
    pub topic: Option<&'a str>,
    pub node_id: Option<&'a str>,
    pub retain_ms: i64,
    pub max_size: Option<usize>,
    pub up_to_seq: Option<u64>,
    pub priority: f64,
    pub delay: i64,
    pub max_attempts: u32,
    pub timeout: Option<i64>,
    pub lifo: bool,
    pub durable: bool,
    pub weight: u64,
}

pub(super) fn build_fast_frame<'a>(f: ScannedFastFields<'a>) -> FastFrame<'a> {
    match f.cmd {
        "Ping" => FastFrame::Ping { req_id: f.req_id },
        "GetState" => match f.id {
            Some(i) => FastFrame::GetState { id: i, req_id: f.req_id },
            None => FastFrame::Fallback,
        },
        "PUSH" => {
            let (Some(q), Some(name)) = (f.queue, f.job_name) else {
                return FastFrame::Fallback;
            };
            if validate_queue_name(q).is_err() || !validate_plain_fields(name, f.priority) {
                return FastFrame::Fallback;
            }
            FastFrame::PlainPush {
                queue: q,
                req_id: f.req_id,
                input: PlainJobInput {
                    name: CompactStr::from_str_slice(name),
                    data_msgpack: f
                        .data_slice
                        .map(CompactBytes::from_slice)
                        .unwrap_or_else(CompactBytes::nil),
                    priority: f.priority,
                    delay: f.delay,
                    max_attempts: f.max_attempts,
                    timeout: f.timeout,
                    lifo: f.lifo,
                    durable: f.durable,
                    weight: f.weight,
                },
            }
        }
        "PUSHB" => {
            let (Some(q), Some(inputs)) = (f.queue, f.jobs_batch) else {
                return FastFrame::Fallback;
            };
            if validate_queue_name(q).is_err() {
                return FastFrame::Fallback;
            }
            FastFrame::PlainPushBatch { queue: q, req_id: f.req_id, inputs }
        }
        "PULLB" => {
            let (Some(q), Some(c)) = (f.queue, f.count) else {
                return FastFrame::Fallback;
            };
            if f.timeout.unwrap_or(0) != 0 || validate_queue_name(q).is_err() {
                return FastFrame::Fallback;
            }
            FastFrame::FastPullBatch {
                queue: q,
                count: c,
                owner: f.owner,
                lock_ttl_ms: f.lock_ttl_ms,
                tags: f.tags.unwrap_or_default(),
                req_id: f.req_id,
            }
        }
        "ACK" => match f.id {
            Some(i) if !i.is_empty() => FastFrame::PlainAck {
                id: i,
                token: f.token,
                req_id: f.req_id,
            },
            _ => FastFrame::Fallback,
        },
        "ACKB" => {
            let Some(ids) = f.ids_batch else { return FastFrame::Fallback };
            if f.tokens_batch.as_ref().is_some_and(|t| t.len() != ids.len()) {
                return FastFrame::Fallback;
            }
            FastFrame::PlainAckBatch {
                ids,
                tokens: f.tokens_batch,
                req_id: f.req_id,
            }
        }
        "RelayPublish" => {
            let (Some(ns), Some(topic), Some(data)) = (f.namespace, f.topic, f.data_str) else {
                return FastFrame::Fallback;
            };
            if validate_relay_id_ref(ns, "namespace").is_err() {
                return FastFrame::Fallback;
            }
            FastFrame::RelayPublish {
                namespace: ns,
                topic,
                data,
                retain_ms: f.retain_ms,
                max_size: f.max_size.map(|m| m.min(DEFAULT_RELAY_MAX_MESSAGE_SIZE)),
                req_id: f.req_id,
            }
        }
        "RelayAck" => {
            let (Some(ns), Some(nid), Some(up_to_seq)) = (f.namespace, f.node_id, f.up_to_seq)
            else {
                return FastFrame::Fallback;
            };
            if validate_relay_id_ref(ns, "namespace").is_err()
                || validate_relay_id_ref(nid, "nodeId").is_err()
            {
                return FastFrame::Fallback;
            }
            FastFrame::RelayAck {
                namespace: ns,
                node_id: nid,
                up_to_seq,
                req_id: f.req_id,
            }
        }
        _ => FastFrame::Fallback,
    }
}
