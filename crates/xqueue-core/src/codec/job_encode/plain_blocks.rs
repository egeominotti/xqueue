//! Pre-encoded static MessagePack field blocks for plain `JobRecord` serialization
//! (`PULLB` hot path). Replaces 32 consecutive `write_kv_*` calls with 2 `write_all` copies,
//! guaranteed bit-for-bit identical by building each block with the exact same writers.

use super::writers::{
    write_backoff_config, write_keep_jobs_policy, write_kv_bool, write_kv_opt_i64,
    write_kv_opt_str, write_kv_u64,
};
use crate::slab::{JobExtras, JobFlags, JobRecord, UNLINKED};
use crate::types::{DEFAULT_STACK_TRACE_LIMIT, KeepJobsPolicy};
use std::sync::OnceLock;

static PLAIN_MID_14_TO_30: OnceLock<Vec<u8>> = OnceLock::new();
static PLAIN_MID_PRE_TAGS: OnceLock<Vec<u8>> = OnceLock::new();
static PLAIN_MID_POST_GROUP: OnceLock<Vec<u8>> = OnceLock::new();
static PLAIN_TAIL_32_TO_46: OnceLock<Vec<u8>> = OnceLock::new();

/// True when fields 14..=22 and 25..=30 hold plain defaults (allowing non-empty `tags`/`groupId`).
#[inline]
pub(super) fn is_plain_mid_except_tags_group(rec: &JobRecord, ex: Option<&JobExtras>) -> bool {
    rec.progress == 0
        && !rec.flags.has(JobFlags::REMOVE_ON_COMPLETE | JobFlags::REMOVE_ON_FAIL)
        && ex.is_none_or(|e| {
            e.backoff_config.is_none()
                && e.ttl.is_none()
                && e.timeout.is_none()
                && e.unique_key.is_none()
                && e.custom_id.is_none()
                && e.depends_on.is_empty()
                && e.parent_id.is_none()
                && e.children_ids.is_empty()
                && e.children_completed == 0
                && e.progress_message.is_none()
                && e.stacktrace.is_none()
                && e.remove_on_complete_policy.is_none()
                && e.remove_on_fail_policy.is_none()
                && e.repeat.is_none()
        })
}

/// True when fields 14..=30 (`backoffConfig`..=`repeat`) all hold their default plain values.
#[inline]
pub(super) fn is_plain_mid(rec: &JobRecord, ex: Option<&JobExtras>) -> bool {
    rec.group_sym == UNLINKED
        && ex.is_none_or(|e| e.tags.is_empty())
        && is_plain_mid_except_tags_group(rec, ex)
}

/// True when fields 32..=46 (`stallTimeout`..=`durable`) all hold their default plain values.
#[inline]
pub(super) fn is_plain_tail(rec: &JobRecord, ex: Option<&JobExtras>) -> bool {
    rec.stall_count == 0
        && !rec.flags.has(
            JobFlags::FAIL_PARENT_ON_FAILURE
                | JobFlags::REMOVE_DEP_ON_FAILURE
                | JobFlags::CONTINUE_PARENT_ON_FAILURE
                | JobFlags::IGNORE_DEP_ON_FAILURE
                | JobFlags::DEDUP_EXTEND
                | JobFlags::DEDUP_REPLACE
                | JobFlags::DURABLE,
        )
        && ex.is_none_or(|e| {
            e.stall_timeout.is_none()
                && e.stack_trace_limit == DEFAULT_STACK_TRACE_LIMIT
                && e.keep_logs.is_none()
                && e.size_limit.is_none()
                && e.deduplication_ttl.is_none()
                && e.debounce_id.is_none()
                && e.debounce_ttl.is_none()
        })
}

#[inline]
pub(super) fn plain_mid_pre_tags_bytes() -> &'static [u8] {
    PLAIN_MID_PRE_TAGS
        .get_or_init(|| {
            let mut w = Vec::with_capacity(144);
            let _ = write_backoff_config(&mut w, None);
            let _ = write_kv_opt_i64(&mut w, "ttl", None);
            let _ = write_kv_opt_i64(&mut w, "timeout", None);
            let _ = write_kv_opt_str(&mut w, "uniqueKey", None);
            let _ = write_kv_opt_str(&mut w, "customId", None);
            let _ = rmp::encode::write_str(&mut w, "dependsOn");
            let _ = rmp::encode::write_array_len(&mut w, 0);
            let _ = rmp::encode::write_str(&mut w, "parentId");
            let _ = rmp::encode::write_nil(&mut w);
            let _ = rmp::encode::write_str(&mut w, "childrenIds");
            let _ = rmp::encode::write_array_len(&mut w, 0);
            let _ = write_kv_u64(&mut w, "childrenCompleted", 0);
            w
        })
        .as_slice()
}

#[inline]
pub(super) fn plain_mid_post_group_bytes() -> &'static [u8] {
    PLAIN_MID_POST_GROUP
        .get_or_init(|| {
            let mut w = Vec::with_capacity(112);
            let _ = write_kv_u64(&mut w, "progress", 0);
            let _ = write_kv_opt_str(&mut w, "progressMessage", None);
            let _ = rmp::encode::write_str(&mut w, "stacktrace");
            let _ = rmp::encode::write_nil(&mut w);
            let _ = write_keep_jobs_policy(&mut w, "removeOnComplete", &KeepJobsPolicy::Bool(false));
            let _ = write_keep_jobs_policy(&mut w, "removeOnFail", &KeepJobsPolicy::Bool(false));
            let _ = rmp::encode::write_str(&mut w, "repeat");
            let _ = rmp::encode::write_nil(&mut w);
            w
        })
        .as_slice()
}

#[inline]
pub(super) fn plain_mid_bytes() -> &'static [u8] {
    PLAIN_MID_14_TO_30
        .get_or_init(|| {
            let mut w = Vec::with_capacity(256);
            w.extend_from_slice(plain_mid_pre_tags_bytes());
            let _ = rmp::encode::write_str(&mut w, "tags");
            let _ = rmp::encode::write_array_len(&mut w, 0);
            let _ = rmp::encode::write_str(&mut w, "groupId");
            let _ = rmp::encode::write_nil(&mut w);
            w.extend_from_slice(plain_mid_post_group_bytes());
            w
        })
        .as_slice()
}

#[inline]
pub(super) fn plain_tail_bytes() -> &'static [u8] {
    PLAIN_TAIL_32_TO_46
        .get_or_init(|| {
            let mut w = Vec::with_capacity(288);
            let _ = write_kv_opt_i64(&mut w, "stallTimeout", None);
            let _ = write_kv_u64(&mut w, "stallCount", 0);
            let _ = write_kv_u64(&mut w, "stackTraceLimit", DEFAULT_STACK_TRACE_LIMIT as u64);
            let _ = write_kv_opt_i64(&mut w, "keepLogs", None);
            let _ = write_kv_opt_i64(&mut w, "sizeLimit", None);
            let _ = write_kv_bool(&mut w, "failParentOnFailure", false);
            let _ = write_kv_bool(&mut w, "removeDependencyOnFailure", false);
            let _ = write_kv_bool(&mut w, "continueParentOnFailure", false);
            let _ = write_kv_bool(&mut w, "ignoreDependencyOnFailure", false);
            let _ = write_kv_opt_i64(&mut w, "deduplicationTtl", None);
            let _ = write_kv_bool(&mut w, "deduplicationExtend", false);
            let _ = write_kv_bool(&mut w, "deduplicationReplace", false);
            let _ = write_kv_opt_str(&mut w, "debounceId", None);
            let _ = write_kv_opt_i64(&mut w, "debounceTtl", None);
            let _ = write_kv_bool(&mut w, "durable", false);
            w
        })
        .as_slice()
}
