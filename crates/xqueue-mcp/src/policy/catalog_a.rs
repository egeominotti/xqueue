//! MCP Tool Policy Catalog part A: capabilities, jobs (13), job-control (7), processing (8).

use super::{ToolSpec, dst, rd, wr};

pub(super) const CATALOG_A: [ToolSpec; 29] = [
    rd("bunqueue_get_capabilities", "monitoring", "Return broker capabilities, enabled toolsets, and server version."),
    // jobs (13)
    wr("bunqueue_add_job", "jobs", false, "Enqueue a single job into a queue."),
    wr("bunqueue_add_jobs_bulk", "jobs", false, "Enqueue multiple jobs into a queue in one batch."),
    rd("bunqueue_get_job", "jobs", "Get full details of a job by ID."),
    rd("bunqueue_get_job_state", "jobs", "Get current lifecycle state of a job."),
    rd("bunqueue_get_job_result", "jobs", "Get the return value of a completed job."),
    rd("bunqueue_get_job_by_custom_id", "jobs", "Look up a job by its custom jobId."),
    rd("bunqueue_wait_for_job", "jobs", "Wait up to timeoutMs for a job to complete."),
    rd("bunqueue_observe_job", "jobs", "Inspect job state, progress, logs, and suggested remediation tools."),
    rd("bunqueue_get_progress", "jobs", "Read current progress percentage and message of an active job."),
    wr("bunqueue_update_progress", "jobs", true, "Update progress percentage (0-100) and message of an active job."),
    rd("bunqueue_get_job_logs", "jobs", "Read log entries recorded for a job."),
    wr("bunqueue_add_job_log", "jobs", false, "Append a log line to a job."),
    dst("bunqueue_clear_job_logs", "jobs", true, "jobId", "Clear stored log lines for a job."),
    // job-control (7)
    dst("bunqueue_cancel_job", "job-control", true, "jobId", "Cancel and remove a waiting, delayed, or completed job."),
    wr("bunqueue_discard_job", "job-control", true, "Discard a job directly into the dead letter queue."),
    wr("bunqueue_promote_job", "job-control", true, "Promote a delayed job to run immediately."),
    ToolSpec {
        name: "bunqueue_update_job_data",
        toolset: "job-control",
        description: "Overwrite the payload data of an existing job.",
        read_only: false,
        destructive: true,
        idempotent: true,
        open_world: false,
        confirm_target: None,
        optional: false,
    },
    wr("bunqueue_change_job_priority", "job-control", true, "Change priority of a waiting job."),
    wr("bunqueue_move_to_delayed", "job-control", false, "Move an active job to delayed state."),
    wr("bunqueue_change_delay", "job-control", false, "Reschedule delay of an existing delayed job."),
    // processing (8)
    wr("bunqueue_pull_job", "processing", false, "Claim one ready job from a queue."),
    wr("bunqueue_pull_job_batch", "processing", false, "Claim up to N ready jobs from a queue."),
    wr("bunqueue_ack_job", "processing", false, "Acknowledge successful completion of an active job."),
    wr("bunqueue_ack_job_batch", "processing", false, "Acknowledge multiple active jobs in one batch."),
    wr("bunqueue_fail_job", "processing", false, "Mark an active job as failed (retries or moves to DLQ)."),
    wr("bunqueue_job_heartbeat", "processing", true, "Renew lock lease / heartbeat for an active job."),
    wr("bunqueue_job_heartbeat_batch", "processing", true, "Renew lock leases for multiple active jobs."),
    wr("bunqueue_extend_lock", "processing", false, "Extend lease lock duration for an active job."),
];
