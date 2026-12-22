//! MCP Tool Policy Catalog part B: queues (12), dlq (5), cron (4), limits (5).

use super::{ToolSpec, dst, rd, wr};

pub(super) const CATALOG_B: [ToolSpec; 26] = [
    // queues (12)
    rd("bunqueue_list_queues", "queues", "List all known queue names."),
    rd("bunqueue_count_jobs", "queues", "Count waiting/delayed/active jobs in a queue."),
    rd("bunqueue_get_jobs", "queues", "List jobs in a queue filtered by state."),
    rd("bunqueue_list_jobs_page", "queues", "Paginated list of jobs in a queue with nextOffset cursor."),
    rd("bunqueue_get_job_counts", "queues", "Get per-state job counts for a queue."),
    rd("bunqueue_get_counts_per_priority", "queues", "Get ready job counts grouped by priority."),
    rd("bunqueue_is_paused", "queues", "Check whether a queue is paused."),
    wr("bunqueue_pause_queue", "queues", true, "Pause job delivery for a queue."),
    wr("bunqueue_resume_queue", "queues", true, "Resume job delivery for a paused queue."),
    dst("bunqueue_drain_queue", "queues", true, "queue", "Remove all waiting and delayed jobs from a queue."),
    dst("bunqueue_clean_queue", "queues", false, "queue", "Clean jobs older than grace period in a given state."),
    dst("bunqueue_obliterate_queue", "queues", true, "queue", "Permanently delete a queue and all of its data."),
    // dlq (5)
    rd("bunqueue_get_dlq", "dlq", "Inspect dead letter queue entries and failure metadata."),
    rd("bunqueue_get_dlq_stats", "dlq", "Get DLQ breakdown counts by failure reason."),
    wr("bunqueue_retry_dlq", "dlq", false, "Retry one or more failed jobs from the DLQ."),
    dst("bunqueue_purge_dlq", "dlq", true, "queue", "Permanently purge all entries from a queue DLQ."),
    ToolSpec {
        name: "bunqueue_retry_completed",
        toolset: "dlq",
        description: "Re-enqueue one or all completed jobs in a queue.",
        read_only: false,
        destructive: false,
        idempotent: false,
        open_world: false,
        confirm_target: Some("queue"),
        optional: false,
    },
    // cron (4)
    wr("bunqueue_add_cron", "cron", true, "Create or update a cron or interval schedule."),
    rd("bunqueue_list_crons", "cron", "List all registered cron/interval schedules."),
    rd("bunqueue_get_cron", "cron", "Get a single cron schedule by name."),
    dst("bunqueue_delete_cron", "cron", true, "name", "Delete a cron schedule by name."),
    // limits (5)
    wr("bunqueue_set_rate_limit", "limits", true, "Set a per-window rate limit on a queue."),
    wr("bunqueue_clear_rate_limit", "limits", true, "Clear the rate limit on a queue."),
    wr("bunqueue_set_concurrency", "limits", true, "Set maximum concurrent active jobs on a queue."),
    wr("bunqueue_clear_concurrency", "limits", true, "Clear the concurrency limit on a queue."),
    rd("bunqueue_get_queue_limits", "limits", "Inspect active rate/concurrency limits and wait status."),
];
