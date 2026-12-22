//! Helper sections for Prometheus text exposition: per-queue families, backup telemetry,
//! and SI-second latency histograms (every `# TYPE` preceded by `# HELP`).

use crate::backend::{DashboardQueuesEntry, PrometheusBackupMetrics};
use std::fmt::Write;
use xqueue_core::metrics::{LATENCY_BUCKETS_MS, LatencyHistogram};

pub(super) fn escape_label(val: &str) -> String {
    if val.is_empty() || val.contains('\0') {
        return "[invalid]".to_string();
    }
    let mut out = String::with_capacity(val.len());
    for ch in val.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

pub(super) fn write_scalar(out: &mut String, name: &str, kind: &str, help: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    let _ = writeln!(out, "{name} {value}");
}

/// Emit per-queue gauges grouped strictly by metric family (never interleaved!).
pub(super) fn write_per_queue_metrics(
    out: &mut String,
    queues: &[DashboardQueuesEntry],
    max_queues: usize,
) {
    let exported = queues.len().min(max_queues);
    let omitted = queues.len().saturating_sub(exported);
    if exported > 0 {
        let slice = &queues[..exported];

        let _ = writeln!(out, "# HELP bunqueue_queue_jobs_waiting Number of waiting jobs per queue");
        let _ = writeln!(out, "# TYPE bunqueue_queue_jobs_waiting gauge");
        for q in slice {
            let lbl = escape_label(&q.name);
            let _ = writeln!(out, "bunqueue_queue_jobs_waiting{{queue=\"{lbl}\"}} {}", q.waiting);
        }

        let _ = writeln!(out, "# HELP bunqueue_queue_jobs_prioritized Number of prioritized jobs per queue");
        let _ = writeln!(out, "# TYPE bunqueue_queue_jobs_prioritized gauge");
        for q in slice {
            let lbl = escape_label(&q.name);
            let _ = writeln!(out, "bunqueue_queue_jobs_prioritized{{queue=\"{lbl}\"}} {}", q.prioritized);
        }

        let _ = writeln!(out, "# HELP bunqueue_queue_jobs_delayed Number of delayed jobs per queue");
        let _ = writeln!(out, "# TYPE bunqueue_queue_jobs_delayed gauge");
        for q in slice {
            let lbl = escape_label(&q.name);
            let _ = writeln!(out, "bunqueue_queue_jobs_delayed{{queue=\"{lbl}\"}} {}", q.delayed);
        }

        let _ = writeln!(out, "# HELP bunqueue_queue_jobs_active Number of active jobs per queue");
        let _ = writeln!(out, "# TYPE bunqueue_queue_jobs_active gauge");
        for q in slice {
            let lbl = escape_label(&q.name);
            let _ = writeln!(out, "bunqueue_queue_jobs_active{{queue=\"{lbl}\"}} {}", q.active);
        }

        let _ = writeln!(out, "# HELP bunqueue_queue_jobs_dlq Number of DLQ jobs per queue");
        let _ = writeln!(out, "# TYPE bunqueue_queue_jobs_dlq gauge");
        for q in slice {
            let lbl = escape_label(&q.name);
            let _ = writeln!(out, "bunqueue_queue_jobs_dlq{{queue=\"{lbl}\"}} {}", q.dlq);
        }
    }
    write_scalar(
        out,
        "bunqueue_queue_metrics_exported",
        "gauge",
        "Number of queues exported in per-queue Prometheus metrics",
        exported,
    );
    write_scalar(
        out,
        "bunqueue_queue_metrics_omitted",
        "gauge",
        "Number of queues omitted due to per-queue metrics limit",
        omitted,
    );
}

pub(super) fn write_backup_metrics(out: &mut String, backup: &PrometheusBackupMetrics) {
    write_scalar(out, "bunqueue_backup_enabled", "gauge", "Whether automated backups are enabled", u8::from(backup.enabled));
    write_scalar(out, "bunqueue_backup_scheduler_running", "gauge", "Whether backup scheduler loop is running", u8::from(backup.scheduler_running));
    write_scalar(out, "bunqueue_backup_in_progress", "gauge", "Whether a backup is currently in progress", u8::from(backup.in_progress));
    write_scalar(out, "bunqueue_backup_interval_seconds", "gauge", "Configured backup interval in seconds", backup.interval_seconds);
    write_scalar(out, "bunqueue_backup_retention", "gauge", "Configured backup retention count", backup.retention);
    write_scalar(out, "bunqueue_backup_attempts_total", "counter", "Total backup attempts", backup.attempts_total);
    write_scalar(out, "bunqueue_backup_successes_total", "counter", "Total successful backups", backup.successes_total);
    write_scalar(out, "bunqueue_backup_failures_total", "counter", "Total failed backups", backup.failures_total);
    write_scalar(out, "bunqueue_backup_overlap_rejections_total", "counter", "Total backup attempts rejected due to overlap", backup.overlap_rejections_total);
    write_scalar(out, "bunqueue_backup_consecutive_failures", "gauge", "Number of consecutive backup failures", backup.consecutive_failures);
    write_scalar(out, "bunqueue_backup_last_success_timestamp_seconds", "gauge", "Unix timestamp of last successful backup", backup.last_success_timestamp_seconds);
    write_scalar(out, "bunqueue_backup_last_failure_timestamp_seconds", "gauge", "Unix timestamp of last failed backup", backup.last_failure_timestamp_seconds);
    write_scalar(out, "bunqueue_backup_last_duration_seconds", "gauge", "Duration of last backup in seconds", format_args!("{:.6}", backup.last_duration_seconds));
    write_scalar(out, "bunqueue_backup_last_size_bytes", "gauge", "Size of last backup in bytes", backup.last_size_bytes);
}

pub(super) fn write_histogram(out: &mut String, name: &str, help: &str, h: &LatencyHistogram) {
    let (cum, total) = h.cumulative_buckets();
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} histogram");
    for (i, &ms) in LATENCY_BUCKETS_MS.iter().enumerate() {
        let secs = ms * 0.001;
        let _ = writeln!(out, "{name}_bucket{{le=\"{secs}\"}} {}", cum[i]);
    }
    let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {total}");
    let _ = writeln!(out, "{name}_sum {:.6}", h.sum_seconds());
    let _ = writeln!(out, "{name}_count {total}");
}
