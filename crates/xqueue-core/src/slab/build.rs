use super::inline_buf::CompactBytes;
use super::record::{JobExtras, JobFlags, JobRecord, UNLINKED};
use crate::id::{CompactJobId, NameId, QueueId, SymbolInterner};
use crate::types::{JobInput, JobState, KeepJobsPolicy, PlainJobInput};

impl JobRecord {
    /// Construct a compact `JobRecord` directly from a validated `PlainJobInput` with a
    /// pre-interned `NameId` (avoids repeated `SymbolInterner` lookups in `PUSHB` loops).
    #[inline]
    pub fn from_plain_with_name_id(
        id: CompactJobId,
        queue: QueueId,
        name: NameId,
        input: PlainJobInput,
        now: i64,
    ) -> Self {
        let run_at = now.saturating_add(input.delay);
        let mut flags = JobFlags::default();
        if input.lifo {
            flags.set(JobFlags::LIFO, true);
        }
        if input.durable {
            flags.set(JobFlags::DURABLE, true);
        }
        let state = if run_at > now {
            JobState::Delayed
        } else if input.priority > 0.0 {
            JobState::Prioritized
        } else {
            JobState::Waiting
        };
        let needs_extras =
            input.max_attempts > u16::MAX as u32 || input.timeout.is_some() || input.weight > 1;
        let extras = if needs_extras {
            let mut ex = JobExtras::new(now);
            if input.max_attempts > u16::MAX as u32 {
                ex.max_attempts_overflow = Some(input.max_attempts);
            }
            ex.timeout = input.timeout;
            ex.weight = input.weight;
            Some(Box::new(ex))
        } else {
            None
        };
        Self {
            id,
            data_msgpack: input.data_msgpack,
            priority: input.priority,
            created_at: now,
            run_at,
            queue,
            name,
            group_sym: UNLINKED,
            processed_by_sym: UNLINKED,
            flags,
            backoff_ms: 1000,
            started_delta_ms: UNLINKED,
            completed_delta_ms: UNLINKED,
            heartbeat_delta_ms: 0,
            heap_pos: UNLINKED,
            delayed_pos: UNLINKED,
            prev_temporal: UNLINKED,
            next_temporal: UNLINKED,
            attempts: 0,
            max_attempts: input.max_attempts.min(u16::MAX as u32) as u16,
            stall_count: 0,
            attempts_started: 0,
            progress: 0,
            state,
            extras,
        }
    }

    /// Construct a compact `JobRecord` directly from a validated `PlainJobInput`.
    #[inline]
    pub fn from_plain(
        id: CompactJobId,
        queue: QueueId,
        input: PlainJobInput,
        now: i64,
        interner: &SymbolInterner,
    ) -> Self {
        let name = interner.intern_name(input.name.as_str());
        Self::from_plain_with_name_id(id, queue, name, input, now)
    }

    /// Construct a compact `JobRecord` from a validated `JobInput` without allocating `JobExtras`
    /// unless cold/optional fields are actually used!
    pub fn from_input(
        id: CompactJobId,
        queue: QueueId,
        input: JobInput,
        now: i64,
        interner: &SymbolInterner,
    ) -> Self {
        let created_at = input.timestamp.unwrap_or(now);
        let run_at = created_at.saturating_add(input.delay);
        let name = interner.intern_name(&input.name);
        let group_sym = input
            .group_id
            .as_deref()
            .map(|g| interner.intern_group(g).0)
            .unwrap_or(UNLINKED);

        let mut flags = JobFlags::default();
        flags.set(JobFlags::LIFO, input.lifo && group_sym == UNLINKED);
        flags.set(
            JobFlags::REMOVE_ON_COMPLETE,
            input.remove_on_complete.removes_immediately(),
        );
        flags.set(
            JobFlags::REMOVE_ON_FAIL,
            input.remove_on_fail.removes_immediately(),
        );
        flags.set(JobFlags::DURABLE, input.durable);
        flags.set(JobFlags::FAIL_PARENT_ON_FAILURE, input.fail_parent_on_failure);
        flags.set(
            JobFlags::REMOVE_DEP_ON_FAILURE,
            input.remove_dependency_on_failure,
        );
        flags.set(
            JobFlags::CONTINUE_PARENT_ON_FAILURE,
            input.continue_parent_on_failure,
        );
        flags.set(
            JobFlags::IGNORE_DEP_ON_FAILURE,
            input.ignore_dependency_on_failure,
        );
        if let Some(ref d) = input.dedup {
            flags.set(JobFlags::DEDUP_EXTEND, d.extend);
            flags.set(JobFlags::DEDUP_REPLACE, d.replace);
            flags.set(JobFlags::DEDUP_KEEP_LAST_IF_ACTIVE, d.keep_last_if_active);
            flags.set(JobFlags::DEDUP_RESCHEDULE, d.reschedule);
        }

        let state = if !input.depends_on.is_empty() {
            JobState::WaitingChildren
        } else if run_at > now {
            JobState::Delayed
        } else if input.priority > 0.0 && group_sym == UNLINKED {
            JobState::Prioritized
        } else {
            JobState::Waiting
        };

        let non_bool_roc = !matches!(input.remove_on_complete, KeepJobsPolicy::Bool(_));
        let non_bool_rof = !matches!(input.remove_on_fail, KeepJobsPolicy::Bool(_));
        let backoff_val = if input.backoff.is_finite() && input.backoff >= 0.0 {
            input.backoff
        } else {
            0.0
        };
        let backoff_overflow = backoff_val > u32::MAX as f64 || backoff_val.fract() != 0.0;

        let needs_extras = input.max_attempts > u16::MAX as u32
            || backoff_overflow
            || input.backoff_config.is_some()
            || input.ttl.is_some()
            || input.timeout.is_some()
            || input.stall_timeout.is_some()
            || input.unique_key.is_some()
            || input.custom_id.is_some()
            || input.cron_name.is_some()
            || !input.depends_on.is_empty()
            || input.parent_id.is_some()
            || !input.children_ids.is_empty()
            || !input.tags.is_empty()
            || input.repeat.is_some()
            || input.stack_trace_limit != crate::types::DEFAULT_STACK_TRACE_LIMIT
            || input.keep_logs.is_some()
            || input.size_limit.is_some()
            || input.dedup.as_ref().and_then(|d| d.ttl).is_some()
            || input.debounce_id.is_some()
            || input.debounce_ttl.is_some()
            || input.weight > 1
            || input.deferred_failure.is_some()
            || input.telemetry.is_some()
            || non_bool_roc
            || non_bool_rof;

        let extras = if needs_extras {
            let mut ex = JobExtras::new(created_at);
            if input.max_attempts > u16::MAX as u32 {
                ex.max_attempts_overflow = Some(input.max_attempts);
            }
            if backoff_overflow {
                ex.backoff_overflow = Some(backoff_val);
            }
            ex.backoff_config = input.backoff_config;
            ex.ttl = input.ttl;
            ex.timeout = input.timeout;
            ex.stall_timeout = input.stall_timeout;
            ex.unique_key = input.unique_key.map(Into::into);
            ex.custom_id = input.custom_id.map(Into::into);
            ex.cron_name = input.cron_name.map(Into::into);
            ex.depends_on = input.depends_on;
            ex.parent_id = input.parent_id;
            ex.children_ids = input.children_ids;
            for t in &input.tags {
                ex.tags.push(interner.intern_tag(t));
            }
            ex.repeat = input.repeat;
            ex.stack_trace_limit = input.stack_trace_limit;
            ex.keep_logs = input.keep_logs;
            ex.size_limit = input.size_limit;
            ex.deduplication_ttl = input.dedup.and_then(|d| d.ttl);
            ex.debounce_id = input.debounce_id.map(Into::into);
            ex.debounce_ttl = input.debounce_ttl;
            ex.weight = input.weight;
            ex.deferred_failure = input.deferred_failure.map(Into::into);
            ex.telemetry = input.telemetry;
            if non_bool_roc {
                ex.remove_on_complete_policy = Some(input.remove_on_complete);
            }
            if non_bool_rof {
                ex.remove_on_fail_policy = Some(input.remove_on_fail);
            }
            Some(Box::new(ex))
        } else {
            None
        };

        Self {
            id,
            data_msgpack: CompactBytes::from_boxed(input.data_msgpack),
            priority: input.priority,
            created_at,
            run_at,
            queue,
            name,
            group_sym,
            processed_by_sym: UNLINKED,
            flags,
            backoff_ms: backoff_val.clamp(0.0, u32::MAX as f64) as u32,
            started_delta_ms: UNLINKED,
            completed_delta_ms: UNLINKED,
            heartbeat_delta_ms: 0,
            heap_pos: UNLINKED,
            delayed_pos: UNLINKED,
            prev_temporal: UNLINKED,
            next_temporal: UNLINKED,
            attempts: 0,
            max_attempts: input.max_attempts.min(u16::MAX as u32) as u16,
            stall_count: 0,
            attempts_started: 0,
            progress: 0,
            state,
            extras,
        }
    }
}
