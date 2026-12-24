//! Final validated `FastFrame` assembly from scanned single-pass fields.

use super::fast_frame::FastFrame;
use super::fast_readers::validate_plain_fields;
use crate::id::CompactJobId;
use crate::relay::{DEFAULT_RELAY_MAX_MESSAGE_SIZE, validate_relay_id_ref};
use crate::slab::{CompactBytes, CompactStr};
use crate::types::{AtomicFlowJobInput, JobInput, PlainJobInput};
use crate::validation::validate_queue_name;

pub(super) const K_REQ_ID: u32 = 1 << 0;
pub(super) const K_QUEUE: u32 = 1 << 1;
pub(super) const K_ID: u32 = 1 << 2;
pub(super) const K_TOKEN: u32 = 1 << 3;
pub(super) const K_OWNER: u32 = 1 << 4;
pub(super) const K_LOCK_TTL: u32 = 1 << 5;
pub(super) const K_COUNT: u32 = 1 << 6;
pub(super) const K_NAME: u32 = 1 << 7;
pub(super) const K_DATA: u32 = 1 << 8;
pub(super) const K_JOBS: u32 = 1 << 9;
pub(super) const K_IDS: u32 = 1 << 10;
pub(super) const K_TOKENS: u32 = 1 << 11;
pub(super) const K_TAGS: u32 = 1 << 12;
pub(super) const K_NAMESPACE: u32 = 1 << 13;
pub(super) const K_TOPIC: u32 = 1 << 14;
pub(super) const K_NODE_ID: u32 = 1 << 15;
pub(super) const K_RETAIN_MS: u32 = 1 << 16;
pub(super) const K_MAX_SIZE: u32 = 1 << 17;
pub(super) const K_UP_TO_SEQ: u32 = 1 << 18;
pub(super) const K_PRIORITY: u32 = 1 << 19;
pub(super) const K_DELAY: u32 = 1 << 20;
pub(super) const K_ATTEMPTS: u32 = 1 << 21;
pub(super) const K_TIMEOUT: u32 = 1 << 22;
pub(super) const K_LIFO: u32 = 1 << 23;
pub(super) const K_DURABLE: u32 = 1 << 24;
pub(super) const K_WEIGHT: u32 = 1 << 25;
pub(super) const K_RESULTS: u32 = 1 << 26;

const ALLOW_PING: u32 = K_REQ_ID;
const ALLOW_GET_STATE: u32 = K_REQ_ID | K_ID;
const ALLOW_PUSH: u32 = K_REQ_ID | K_QUEUE | K_NAME | K_DATA | K_PRIORITY | K_DELAY | K_ATTEMPTS
    | K_TIMEOUT | K_LIFO | K_DURABLE | K_WEIGHT;
const ALLOW_PUSHB: u32 = K_REQ_ID | K_QUEUE | K_JOBS;
const ALLOW_PUSHF: u32 = K_REQ_ID | K_JOBS;
const ALLOW_PULLB: u32 = K_REQ_ID | K_QUEUE | K_COUNT | K_OWNER | K_LOCK_TTL | K_TAGS | K_TIMEOUT;
const ALLOW_ACK: u32 = K_REQ_ID | K_ID | K_TOKEN;
const ALLOW_ACKB: u32 = K_REQ_ID | K_IDS | K_TOKENS | K_RESULTS;
const ALLOW_RELAY_PUB: u32 = K_REQ_ID | K_NAMESPACE | K_TOPIC | K_DATA | K_RETAIN_MS | K_MAX_SIZE;
const ALLOW_RELAY_ACK: u32 = K_REQ_ID | K_NAMESPACE | K_NODE_ID | K_UP_TO_SEQ;

pub(super) struct ScannedFastFields<'a> {
    pub seen: u32,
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
    pub rich_jobs_batch: Option<Vec<JobInput>>,
    pub flow_jobs: Option<Vec<AtomicFlowJobInput>>,
    pub ids_batch: Option<Vec<CompactJobId>>,
    pub tokens_batch: Option<Vec<Option<&'a str>>>,
    pub results_batch: Option<Vec<Option<&'a [u8]>>>,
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
        "Ping" if (f.seen & !ALLOW_PING) == 0 => FastFrame::Ping { req_id: f.req_id },
        "GetState" if (f.seen & !ALLOW_GET_STATE) == 0 => match f.id {
            Some(i) => FastFrame::GetState { id: i, req_id: f.req_id },
            None => FastFrame::Fallback,
        },
        "PUSH" if (f.seen & !ALLOW_PUSH) == 0 => {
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
        "PUSHB" if (f.seen & !ALLOW_PUSHB) == 0 => {
            let Some(q) = f.queue else { return FastFrame::Fallback };
            if validate_queue_name(q).is_err() {
                return FastFrame::Fallback;
            }
            if let Some(inputs) = f.jobs_batch {
                FastFrame::PlainPushBatch { queue: q, req_id: f.req_id, inputs }
            } else if let Some(inputs) = f.rich_jobs_batch {
                FastFrame::FastPushBatch { queue: q, req_id: f.req_id, inputs }
            } else {
                FastFrame::Fallback
            }
        }
        "PUSHF" if (f.seen & !ALLOW_PUSHF) == 0 => match f.flow_jobs {
            Some(jobs) => FastFrame::FastPushFlow { jobs, req_id: f.req_id },
            None => FastFrame::Fallback,
        },
        "PULLB" if (f.seen & !ALLOW_PULLB) == 0 => {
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
        "ACK" if (f.seen & !ALLOW_ACK) == 0 => match f.id {
            Some(i) if !i.is_empty() => FastFrame::PlainAck {
                id: i,
                token: f.token,
                req_id: f.req_id,
            },
            _ => FastFrame::Fallback,
        },
        "ACKB" if (f.seen & !ALLOW_ACKB) == 0 => {
            let Some(ids) = f.ids_batch else { return FastFrame::Fallback };
            if f.tokens_batch.as_ref().is_some_and(|t| t.len() != ids.len())
                || f.results_batch.as_ref().is_some_and(|r| r.len() != ids.len())
            {
                return FastFrame::Fallback;
            }
            FastFrame::PlainAckBatch {
                ids,
                tokens: f.tokens_batch,
                results: f.results_batch,
                req_id: f.req_id,
            }
        }
        "RelayPublish" if (f.seen & !ALLOW_RELAY_PUB) == 0 => {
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
        "RelayAck" if (f.seen & !ALLOW_RELAY_ACK) == 0 => {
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
