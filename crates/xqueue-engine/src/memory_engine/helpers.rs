//! Shared internal helpers for `ShardedMemoryEngine`: shard routing, waiter wakeups,
//! event/webhook emission, and cron `JobInput` construction.

use crate::events_compact::CompactEvent;
use crate::memory_engine::ShardedMemoryEngine;
use std::sync::atomic::Ordering;
use xqueue_core::{
    CompactJobId, CronBackoff, CronJob, EventType, JobEvent, JobInput, now_ms, shard_index,
};

impl ShardedMemoryEngine {
    #[inline]
    pub(crate) fn queue_shard_idx(&self, queue: &str) -> usize {
        shard_index(queue, self.shards.len())
    }

    #[inline]
    pub(crate) fn proc_shard_idx(&self, id: &CompactJobId) -> usize {
        id.shard_for(self.processing_shards.len())
    }

    #[inline]
    pub(crate) fn is_queue_shard_contended_impl(&self, queue: &str) -> bool {
        self.shards[self.queue_shard_idx(queue)].is_locked_exclusive()
    }

    #[inline]
    pub(crate) fn is_proc_shard_contended_impl(&self, id: &CompactJobId) -> bool {
        self.processing_shards[self.proc_shard_idx(id)].is_locked_exclusive()
    }

    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub(crate) fn notify_wait_job(&self, id: &CompactJobId) {
        if let Some((_, list)) = self.wait_job_notifiers.remove(id) {
            for n in list {
                n.notify_one();
            }
        }
    }

    pub(crate) fn emit_rich_event(&self, ev: JobEvent) {
        if self.webhooks.is_empty() {
            self.events.emit_discard(ev);
            return;
        }
        let event_type = ev.event_type.clone();
        let queue = ev.queue.clone();
        let jid_str = ev.job_id.clone();
        let data = ev.data.clone();
        let error = ev.error.clone();
        let progress = ev.progress;
        self.events.emit_discard(ev);

        let wh_ev = match event_type.as_str() {
            "pushed" => Some("job.pushed"),
            "pulled" => Some("job.started"),
            "completed" => Some("job.completed"),
            "failed" => Some("job.failed"),
            "progress" => Some("job.progress"),
            _ => None,
        };
        if let Some(wev) = wh_ev {
            self.webhooks.trigger(
                wev,
                &queue,
                &jid_str,
                data.unwrap_or_else(|| serde_json::json!({ "error": error, "progress": progress })),
            );
        }
    }

    pub(crate) fn emit_compact_one(&self, queue: &str, ev: CompactEvent) {
        if self.webhooks.is_empty() {
            self.events.emit_compact_one(queue, ev);
            return;
        }
        let full = ev.materialize(queue, Some(&self.interner));
        self.emit_rich_event(full);
    }

    pub(crate) fn emit_compact_batch(&self, queue: &str, events: Vec<CompactEvent>) {
        if self.webhooks.is_empty() {
            self.events.emit_compact_batch(queue, events);
            return;
        }
        for ev in events {
            let full = ev.materialize(queue, Some(&self.interner));
            self.emit_rich_event(full);
        }
    }

    pub(crate) fn emit_batch_rich_events(&self, queue: &str, events: Vec<JobEvent>) {
        if self.webhooks.is_empty() {
            self.events.emit_batch_discard(queue, events);
            return;
        }
        for ev in events {
            self.emit_rich_event(ev);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn emit_event(
        &self,
        event_type: EventType,
        queue: &str,
        job_id: &CompactJobId,
        data: Option<serde_json::Value>,
        error: Option<String>,
        progress: Option<u8>,
        group_id: Option<String>,
    ) {
        self.emit_rich_event(JobEvent {
            event_type: event_type.as_str().to_string(),
            queue: queue.to_string(),
            job_id: job_id.to_string_owned(),
            timestamp: now_ms(),
            data,
            error,
            progress,
            group_id,
            ..Default::default()
        });
    }
}

pub(crate) fn build_cron_job_input(cron: &CronJob) -> JobInput {
    let mut inp = JobInput {
        name: cron.job_name.clone(),
        data_msgpack: cron.data_msgpack.clone(),
        priority: cron.priority,
        unique_key: cron.unique_key.clone().or_else(|| {
            if cron.prevent_overlap {
                Some(format!("cron:{}", cron.name))
            } else {
                None
            }
        }),
        dedup: cron.dedup.clone(),
        cron_name: Some(cron.name.clone()),
        ..Default::default()
    };
    if let Some(ref jo) = cron.job_options {
        if let Some(ma) = jo.max_attempts {
            inp.max_attempts = ma;
        }
        if let Some(ref b) = jo.backoff {
            match b {
                CronBackoff::FixedMs(ms) => inp.backoff = *ms,
                CronBackoff::Config(cfg) => {
                    inp.backoff = cfg.delay;
                    inp.backoff_config = Some(cfg.clone());
                }
            }
        }
        if let Some(ref bc) = jo.backoff_config {
            inp.backoff = bc.delay;
            inp.backoff_config = Some(bc.clone());
        }
        if let Some(to) = jo.timeout {
            inp.timeout = Some(to);
        }
        if let Some(d) = jo.delay {
            inp.delay = d;
        }
        if let Some(st) = jo.stall_timeout {
            inp.stall_timeout = Some(st);
        }
        if let Some(ref roc) = jo.remove_on_complete {
            inp.remove_on_complete = roc.clone();
        }
        if let Some(ref rof) = jo.remove_on_fail {
            inp.remove_on_fail = rof.clone();
        }
    }
    inp
}
