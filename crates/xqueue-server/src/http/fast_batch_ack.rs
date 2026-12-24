//! Zero-AST synchronous HTTP REST fast path for `POST /jobs/ack-batch`.

use super::fast_batch::ok_json_bytes;
use super::fast_push_json::{DataBuf, MAX_FAST_DATA_BYTES, MsgpackJsonSeed, ZeroCopyStr};
use super::helpers::{cmd_json_resp, json_resp};
use super::server::HttpState;
use crate::tcp_dispatch::error_reply;
use axum::http::StatusCode;
use axum::response::Response;
use serde::de::{self, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor};
use std::fmt;
use xqueue_core::{CompactJobId, MAX_BATCH_COMMAND_ITEMS};

struct FastAckBatchBody {
    ids: Vec<CompactJobId>,
    tokens: Option<Vec<Option<String>>>,
    results: Option<Vec<Option<Box<[u8]>>>>,
}

struct OptResultsSeqSeed;
impl<'de> DeserializeSeed<'de> for OptResultsSeqSeed {
    type Value = Vec<Option<Box<[u8]>>>;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Vec<Option<Box<[u8]>>>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("results array")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(128));
                let mut scratch = DataBuf::new();
                loop {
                    scratch.clear();
                    if seq.next_element_seed(MsgpackJsonSeed(&mut scratch))?.is_none() {
                        break;
                    }
                    if scratch.len() > MAX_FAST_DATA_BYTES || out.len() >= MAX_BATCH_COMMAND_ITEMS {
                        return Err(de::Error::custom("fallback"));
                    }
                    out.push(Some(scratch.as_slice().to_vec().into_boxed_slice()));
                }
                Ok(out)
            }
        }
        de.deserialize_seq(V)
    }
}

struct AckBatchVisitor;
impl<'de> Visitor<'de> for AckBatchVisitor {
    type Value = FastAckBatchBody;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ack-batch body")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut ids: Option<Vec<CompactJobId>> = None;
        let mut tokens: Option<Vec<Option<String>>> = None;
        let mut results: Option<Vec<Option<Box<[u8]>>>> = None;
        while let Some(key) = map.next_key::<ZeroCopyStr<'de>>()? {
            match key.0.as_ref() {
                "ids" => {
                    let raw: Vec<ZeroCopyStr<'de>> = map.next_value()?;
                    if raw.len() > MAX_BATCH_COMMAND_ITEMS || raw.iter().any(|s| s.0.is_empty()) {
                        return Err(de::Error::custom("fallback"));
                    }
                    ids = Some(
                        raw.into_iter()
                            .map(|s| CompactJobId::from_str_smart(&s.0))
                            .collect(),
                    );
                }
                "tokens" => tokens = map.next_value::<Option<Vec<Option<String>>>>()?,
                "results" => results = Some(map.next_value_seed(OptResultsSeqSeed)?),
                _ => return Err(de::Error::custom("fallback")),
            }
        }
        let ids = ids.ok_or_else(|| de::Error::custom("fallback"))?;
        if tokens.as_ref().is_some_and(|t| t.len() != ids.len())
            || results.as_ref().is_some_and(|r| r.len() != ids.len())
        {
            return Err(de::Error::custom("fallback"));
        }
        Ok(FastAckBatchBody { ids, tokens, results })
    }
}

pub(super) fn try_fast_http_ack_batch(
    state: &HttpState,
    bytes: &[u8],
    req_origin: Option<&str>,
) -> Option<Response> {
    if !state.backend.supports_sync_fast_path() || bytes.is_empty() {
        return None;
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let body = de.deserialize_map(AckBatchVisitor).ok()?;
    de.end().ok()?;
    let tok_refs: Option<Vec<Option<&str>>> = body
        .tokens
        .as_ref()
        .map(|v| v.iter().map(|o| o.as_deref()).collect());
    let res_refs: Option<Vec<Option<&[u8]>>> = body
        .results
        .as_ref()
        .map(|v| v.iter().map(|o| o.as_deref()).collect());
    let res = state
        .backend
        .try_ack_batch_plain_sync(body.ids, tok_refs.as_deref(), res_refs.as_deref())?;
    Some(match res {
        Ok(out) if out.ignored_ids.is_empty() => {
            ok_json_bytes(b"{\"ok\":true}".to_vec(), state, req_origin)
        }
        Ok(out) => json_resp(
            serde_json::json!({
                "ok": true,
                "data": { "ignoredIds": out.ignored_ids, "ignoredIndices": out.ignored_indices }
            }),
            StatusCode::OK,
            &state.cors,
            req_origin,
        ),
        Err(e) => cmd_json_resp(
            error_reply(e, None).into_json(),
            StatusCode::BAD_REQUEST,
            &state.cors,
            req_origin,
        ),
    })
}
