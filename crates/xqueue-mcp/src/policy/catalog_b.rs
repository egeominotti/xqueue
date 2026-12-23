//! MCP Tool Policy Catalog part B: queues (12), dlq (5), cron (4), limits (5).

use super::{ToolSpec, dst, rd, wr};

pub(super) const CATALOG_B: [ToolSpec; 26] = [
    // queues (12)
    rd("xqueue_list_queues", "queues", "List all known queue names."),
    rd("xqueue_count_jobs", "queues", "Count waiting/delayed/active jobs in a queue."),
    rd("xqueue_get_jobs", "queues", "List jobs in a queue filtered by state."),
    rd("xqueue_list_jobs_page", "queues", "Paginated list of jobs in a queue with nextOffset cursor."),
    rd("xqueue_get_job_counts", "queues", "Get per-state job counts for a queue."),
    rd("xqueue_get_counts_per_priority", "queues", "Get ready job counts grouped by priority."),
    rd("xqueue_is_paused", "queues", "Check whether a queue is paused."),
    wr("xqueue_pause_queue", "queues", true, "Pause job delivery for a queue."),
    wr("xqueue_resume_queue", "queues", true, "Resume job delivery for a paused queue."),
    dst("xqueue_drain_queue", "queues", true, "queue", "Remove all waiting and delayed jobs from a queue."),
    dst("xqueue_clean_queue", "queues", false, "queue", "Clean jobs older than grace period in a given state."),
    dst("xqueue_obliterate_queue", "queues", true, "queue", "Permanently delete a queue and all of its data."),
    // dlq (5)
    rd("xqueue_get_dlq", "dlq", "Inspect dead letter queue entries and failure metadata."),
    rd("xqueue_get_dlq_stats", "dlq", "Get DLQ breakdown counts by failure reason."),
    wr("xqueue_retry_dlq", "dlq", false, "Retry one or more failed jobs from the DLQ."),
    dst("xqueue_purge_dlq", "dlq", true, "queue", "Permanently purge all entries from a queue DLQ."),
    ToolSpec {
        name: "xqueue_retry_completed",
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
    wr("xqueue_add_cron", "cron", true, "Create or update a cron or interval schedule."),
    rd("xqueue_list_crons", "cron", "List all registered cron/interval schedules."),
    rd("xqueue_get_cron", "cron", "Get a single cron schedule by name."),
    dst("xqueue_delete_cron", "cron", true, "name", "Delete a cron schedule by name."),
    // limits (5)
    wr("xqueue_set_rate_limit", "limits", true, "Set a per-window rate limit on a queue."),
    wr("xqueue_clear_rate_limit", "limits", true, "Clear the rate limit on a queue."),
    wr("xqueue_set_concurrency", "limits", true, "Set maximum concurrent active jobs on a queue."),
    wr("xqueue_clear_concurrency", "limits", true, "Clear the concurrency limit on a queue."),
    rd("xqueue_get_queue_limits", "limits", "Inspect active rate/concurrency limits and wait status."),
];
