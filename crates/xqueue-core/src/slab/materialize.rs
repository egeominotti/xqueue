use super::inline_buf::CompactBytes;
use super::record::{JobExtras, JobFlags, JobRecord, UNLINKED};
use crate::id::SymbolInterner;
use crate::types::{Job, JobState, KeepJobsPolicy};

impl JobRecord {
    /// Materialize a full `Job` view (used when answering `PULL`/`GetJob`/`GetJobs`).
    pub fn to_job_view(&self, interner: &SymbolInterner) -> Job {
        let ex = self.extras.as_deref();
        let queue = interner.resolve(self.queue.0).unwrap_or_default();
        let name = interner
            .resolve(self.name.0)
            .unwrap_or_else(|| "default".to_string());
        let group_id = if self.group_sym == UNLINKED {
            None
        } else {
            interner.resolve(self.group_sym)
        };
        let tags = ex
            .map(|e| {
                e.tags
                    .iter()
                    .filter_map(|t| interner.resolve(t.0))
                    .collect()
            })
            .unwrap_or_default();
        let weight = ex.map(|e| e.weight).unwrap_or(1);

        let processed_by = self.resolved_processed_by(interner);
        let timeline = if self.uses_inline_timeline() {
            self.synthesize_inline_timeline(processed_by.as_ref())
        } else {
            ex.map(|e| e.timeline.to_vec()).unwrap_or_default()
        };
        let attempts_started_val = self.attempts_started_u32();

        Job {
            id: self.id.clone(),
            queue,
            name,
            data_msgpack: self.data_msgpack.to_boxed_slice(),
            priority: self.priority,
            created_at: self.created_at,
            lifo: self.flags.has(JobFlags::LIFO),
            run_at: self.run_at,
            started_at: self.started_at(),
            completed_at: self.completed_at(),
            attempts: self.attempts as u32,
            attempts_started: (attempts_started_val > 0).then_some(attempts_started_val),
            max_attempts: self.max_attempts_u32(),
            backoff: self.backoff_f64(),
            backoff_config: ex.and_then(|e| e.backoff_config.as_deref().cloned()),
            ttl: ex.and_then(|e| e.ttl),
            timeout: ex.and_then(|e| e.timeout),
            unique_key: ex.and_then(|e| e.unique_key.as_deref().map(str::to_string)),
            cron_name: ex.and_then(|e| e.cron_name.as_deref().map(str::to_string)),
            manually_parked: if self.flags.has(JobFlags::MANUALLY_PARKED) {
                Some(true)
            } else {
                None
            },
            custom_id: ex.and_then(|e| e.custom_id.as_deref().map(str::to_string)),
            depends_on: ex.map(|e| e.depends_on.clone()).unwrap_or_default(),
            parent_id: ex.and_then(|e| e.parent_id.clone()),
            children_ids: ex.map(|e| e.children_ids.clone()).unwrap_or_default(),
            children_completed: ex.map(|e| e.children_completed).unwrap_or(0),
            tags,
            group_id,
            progress: self.progress,
            progress_message: ex.and_then(|e| e.progress_message.as_deref().map(str::to_string)),
            stacktrace: ex.and_then(|e| e.stacktrace.clone()),
            remove_on_complete: self.remove_on_complete_policy(),
            remove_on_fail: self.remove_on_fail_policy(),
            repeat: ex.and_then(|e| e.repeat.as_deref().cloned()),
            last_heartbeat: self.last_heartbeat(),
            stall_timeout: ex.and_then(|e| e.stall_timeout),
            stall_count: self.stall_count as u32,
            stack_trace_limit: ex
                .map(|e| e.stack_trace_limit)
                .unwrap_or(crate::types::DEFAULT_STACK_TRACE_LIMIT),
            keep_logs: ex.and_then(|e| e.keep_logs),
            size_limit: ex.and_then(|e| e.size_limit),
            fail_parent_on_failure: self.flags.has(JobFlags::FAIL_PARENT_ON_FAILURE),
            remove_dependency_on_failure: self.flags.has(JobFlags::REMOVE_DEP_ON_FAILURE),
            continue_parent_on_failure: self.flags.has(JobFlags::CONTINUE_PARENT_ON_FAILURE),
            ignore_dependency_on_failure: self.flags.has(JobFlags::IGNORE_DEP_ON_FAILURE),
            deduplication_ttl: ex.and_then(|e| e.deduplication_ttl),
            deduplication_extend: self.flags.has(JobFlags::DEDUP_EXTEND),
            deduplication_replace: self.flags.has(JobFlags::DEDUP_REPLACE),
            deduplication_keep_last_if_active: if self
                .flags
                .has(JobFlags::DEDUP_KEEP_LAST_IF_ACTIVE)
            {
                Some(true)
            } else {
                None
            },
            deduplication_next_job: ex.and_then(|e| e.deduplication_next_job_id.clone()),
            deduplication_reschedule: if self.flags.has(JobFlags::DEDUP_RESCHEDULE) {
                Some(true)
            } else {
                None
            },
            debounce_id: ex.and_then(|e| e.debounce_id.as_deref().map(str::to_string)),
            debounce_ttl: ex.and_then(|e| e.debounce_ttl),
            weight: if weight > 1 { Some(weight) } else { None },
            durable: self.flags.has(JobFlags::DURABLE),
            processed_by: processed_by.map(|c| c.into_string()),
            checkpoint_result_msgpack: ex.and_then(|e| e.checkpoint_result_msgpack.clone()),
            deferred_failure: ex.and_then(|e| e.deferred_failure.as_deref().map(str::to_string)),
            telemetry: ex.and_then(|e| e.telemetry.as_deref().cloned()),
            timeline,
            state: None,
            returnvalue_msgpack: None,
            failed_reason: None,
            group_fifo_order: ex.map(|e| e.group_fifo_order).unwrap_or(0),
        }
    }

    /// Reconstruct a `JobRecord` from a persisted `Job` (used during SQLite startup recovery).
    pub fn from_job(job: Job, interner: &SymbolInterner) -> Self {
        let queue = interner.intern_queue(&job.queue);
        let name = interner.intern_name(&job.name);
        let group_sym = job
            .group_id
            .as_deref()
            .map(|g| interner.intern_group(g).0)
            .unwrap_or(UNLINKED);

        let mut flags = JobFlags::default();
        flags.set(JobFlags::LIFO, job.lifo);
        flags.set(
            JobFlags::REMOVE_ON_COMPLETE,
            job.remove_on_complete.removes_immediately(),
        );
        flags.set(
            JobFlags::REMOVE_ON_FAIL,
            job.remove_on_fail.removes_immediately(),
        );
        flags.set(JobFlags::DURABLE, job.durable);
        flags.set(JobFlags::FAIL_PARENT_ON_FAILURE, job.fail_parent_on_failure);
        flags.set(
            JobFlags::REMOVE_DEP_ON_FAILURE,
            job.remove_dependency_on_failure,
        );
        flags.set(
            JobFlags::CONTINUE_PARENT_ON_FAILURE,
            job.continue_parent_on_failure,
        );
        flags.set(
            JobFlags::IGNORE_DEP_ON_FAILURE,
            job.ignore_dependency_on_failure,
        );
        flags.set(JobFlags::DEDUP_EXTEND, job.deduplication_extend);
        flags.set(JobFlags::DEDUP_REPLACE, job.deduplication_replace);
        flags.set(
            JobFlags::DEDUP_KEEP_LAST_IF_ACTIVE,
            job.deduplication_keep_last_if_active.unwrap_or(false),
        );
        flags.set(
            JobFlags::DEDUP_RESCHEDULE,
            job.deduplication_reschedule.unwrap_or(false),
        );
        flags.set(
            JobFlags::MANUALLY_PARKED,
            job.manually_parked.unwrap_or(false),
        );

        let mut ex = JobExtras::new(job.created_at);
        ex.started_at = job.started_at;
        ex.completed_at = job.completed_at;
        ex.last_heartbeat = job.last_heartbeat;
        if job.max_attempts > u16::MAX as u32 {
            ex.max_attempts_overflow = Some(job.max_attempts);
        }
        let backoff_val = if job.backoff.is_finite() && job.backoff >= 0.0 {
            job.backoff
        } else {
            0.0
        };
        if backoff_val > u32::MAX as f64 || backoff_val.fract() != 0.0 {
            ex.backoff_overflow = Some(backoff_val);
        }
        ex.attempts_started = job.attempts_started.unwrap_or(0);
        ex.backoff_config = job.backoff_config.map(Box::new);
        ex.ttl = job.ttl;
        ex.timeout = job.timeout;
        ex.stall_timeout = job.stall_timeout;
        ex.unique_key = job.unique_key.map(Into::into);
        ex.custom_id = job.custom_id.map(Into::into);
        ex.cron_name = job.cron_name.map(Into::into);
        ex.depends_on = job.depends_on;
        ex.parent_id = job.parent_id;
        ex.children_ids = job.children_ids;
        ex.children_completed = job.children_completed;
        for t in &job.tags {
            ex.tags.push(interner.intern_tag(t));
        }
        ex.progress_message = job.progress_message.map(Into::into);
        ex.stacktrace = job.stacktrace;
        ex.repeat = job.repeat.map(Box::new);
        ex.stack_trace_limit = job.stack_trace_limit;
        ex.keep_logs = job.keep_logs;
        ex.size_limit = job.size_limit;
        ex.deduplication_ttl = job.deduplication_ttl;
        ex.deduplication_next_job_id = job.deduplication_next_job;
        ex.debounce_id = job.debounce_id.map(Into::into);
        ex.debounce_ttl = job.debounce_ttl;
        ex.weight = job.weight.unwrap_or(1);
        ex.processed_by = job.processed_by.map(Into::into);
        ex.checkpoint_result_msgpack = job.checkpoint_result_msgpack;
        ex.deferred_failure = job.deferred_failure.map(Into::into);
        ex.telemetry = job.telemetry.map(Box::new);
        ex.timeline = job.timeline;
        ex.group_fifo_order = job.group_fifo_order;
        if !matches!(job.remove_on_complete, KeepJobsPolicy::Bool(_)) {
            ex.remove_on_complete_policy = Some(job.remove_on_complete);
        }
        if !matches!(job.remove_on_fail, KeepJobsPolicy::Bool(_)) {
            ex.remove_on_fail_policy = Some(job.remove_on_fail);
        }

        let needs_extras = ex.started_at.is_some()
            || ex.completed_at.is_some()
            || ex.last_heartbeat != job.created_at
            || ex.max_attempts_overflow.is_some()
            || ex.backoff_overflow.is_some()
            || ex.attempts_started > 0
            || ex.backoff_config.is_some()
            || ex.ttl.is_some()
            || ex.timeout.is_some()
            || ex.stall_timeout.is_some()
            || ex.unique_key.is_some()
            || ex.custom_id.is_some()
            || ex.cron_name.is_some()
            || !ex.depends_on.is_empty()
            || ex.parent_id.is_some()
            || !ex.children_ids.is_empty()
            || !ex.tags.is_empty()
            || ex.progress_message.is_some()
            || ex.stacktrace.is_some()
            || ex.repeat.is_some()
            || ex.stack_trace_limit != crate::types::DEFAULT_STACK_TRACE_LIMIT
            || ex.keep_logs.is_some()
            || ex.size_limit.is_some()
            || ex.deduplication_ttl.is_some()
            || ex.deduplication_next_job_id.is_some()
            || ex.debounce_id.is_some()
            || ex.debounce_ttl.is_some()
            || ex.weight > 1
            || ex.processed_by.is_some()
            || ex.checkpoint_result_msgpack.is_some()
            || ex.deferred_failure.is_some()
            || ex.telemetry.is_some()
            || !ex.timeline.is_empty()
            || ex.group_fifo_order > 0
            || ex.remove_on_complete_policy.is_some()
            || ex.remove_on_fail_policy.is_some();

        if !ex.timeline.is_empty() || job.started_at.is_some() || job.completed_at.is_some() {
            flags.set(JobFlags::HAS_EXPLICIT_TIMELINE, true);
        }
        Self {
            id: job.id,
            data_msgpack: CompactBytes::from_boxed(job.data_msgpack),
            priority: job.priority,
            created_at: job.created_at,
            run_at: job.run_at,
            queue,
            name,
            group_sym,
            processed_by_sym: UNLINKED,
            flags,
            backoff_ms: backoff_val.clamp(0.0, u32::MAX as f64) as u32,
            started_delta_ms: UNLINKED,
            completed_delta_ms: UNLINKED,
            heartbeat_delta_ms: if needs_extras { UNLINKED } else { 0 },
            heap_pos: UNLINKED,
            delayed_pos: UNLINKED,
            prev_temporal: UNLINKED,
            next_temporal: UNLINKED,
            attempts: job.attempts.min(u16::MAX as u32) as u16,
            max_attempts: job.max_attempts.min(u16::MAX as u32) as u16,
            stall_count: job.stall_count.min(u16::MAX as u32) as u16,
            attempts_started: if needs_extras { u16::MAX } else { 0 },
            progress: job.progress,
            state: job.state.unwrap_or(JobState::Waiting),
            extras: if needs_extras {
                Some(Box::new(ex))
            } else {
                None
            },
        }
    }
}
