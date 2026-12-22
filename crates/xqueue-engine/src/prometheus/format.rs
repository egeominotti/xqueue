//! Prometheus exposition formatter for broker stats, per-queue gauges, backup telemetry, and histograms.

use crate::backend::{BrokerStatsSnapshot, DashboardQueuesEntry, PrometheusBackupMetrics};
use crate::prometheus::sections::{
    write_backup_metrics, write_histogram, write_per_queue_metrics, write_scalar,
};
use crate::prometheus::sys_stats::{process_cpu_seconds, process_rss_bytes};
use crate::workers::WorkerSummaryStats;
use std::fmt::Write;
use xqueue_core::metrics::LatencyHistogram;
use xqueue_core::{StorageHealthStatus, XQUEUE_VERSION};

#[allow(clippy::too_many_arguments)]
pub fn format_prometheus_metrics(
    stats: &BrokerStatsSnapshot,
    queues: &[DashboardQueuesEntry],
    max_queues: usize,
    workers: &WorkerSummaryStats,
    cron_count: usize,
    webhooks_total: usize,
    webhooks_enabled: usize,
    storage: &StorageHealthStatus,
    sqlite_size_bytes: Option<u64>,
    start_time_secs: f64,
    tcp_conns: usize,
    ws_conns: usize,
    sse_conns: usize,
    push_hist: &LatencyHistogram,
    pull_hist: &LatencyHistogram,
    ack_hist: &LatencyHistogram,
    backup: &PrometheusBackupMetrics,
) -> String {
    let mut out = String::with_capacity(6144);
    let rss = process_rss_bytes();
    let cpu = process_cpu_seconds();

    // Job state gauges
    write_scalar(&mut out, "bunqueue_jobs_waiting", "gauge", "Number of jobs waiting in queue", stats.waiting);
    write_scalar(&mut out, "bunqueue_jobs_prioritized", "gauge", "Number of prioritized jobs (priority > 0)", stats.prioritized);
    write_scalar(&mut out, "bunqueue_jobs_delayed", "gauge", "Number of delayed jobs", stats.delayed);
    write_scalar(&mut out, "bunqueue_jobs_active", "gauge", "Number of jobs being processed", stats.active);
    write_scalar(&mut out, "bunqueue_jobs_dlq", "gauge", "Number of jobs in dead letter queue", stats.dlq);
    write_scalar(&mut out, "bunqueue_jobs_completed", "gauge", "Number of completed jobs", stats.completed);

    // Lifetime counters
    write_scalar(&mut out, "bunqueue_jobs_pushed_total", "counter", "Total jobs pushed", stats.total_pushed);
    write_scalar(&mut out, "bunqueue_jobs_pulled_total", "counter", "Total jobs pulled", stats.total_pulled);
    write_scalar(&mut out, "bunqueue_jobs_completed_total", "counter", "Total jobs completed", stats.total_completed);
    write_scalar(&mut out, "bunqueue_jobs_failed_total", "counter", "Total jobs failed", stats.total_failed);

    // Per-queue gauges (grouped strictly by metric family)
    write_per_queue_metrics(&mut out, queues, max_queues);

    // Server, workers, crons, webhooks (`stats.uptime` is in ms -> convert to seconds)
    write_scalar(&mut out, "bunqueue_uptime_seconds", "gauge", "Server uptime in seconds", stats.uptime / 1000);
    write_scalar(&mut out, "bunqueue_cron_jobs_registered", "gauge", "Number of registered cron jobs", cron_count);
    write_scalar(&mut out, "bunqueue_workers_registered", "gauge", "Number of registered workers", workers.total);
    write_scalar(&mut out, "bunqueue_workers_active", "gauge", "Number of active workers", workers.active);
    write_scalar(&mut out, "bunqueue_worker_active_jobs", "gauge", "Number of jobs currently processed by workers", workers.active_jobs);
    write_scalar(&mut out, "bunqueue_worker_concurrency_slots", "gauge", "Configured worker concurrency capacity", workers.concurrency_slots);
    write_scalar(&mut out, "bunqueue_workers_processed_total", "counter", "Total jobs processed by workers", workers.total_processed);
    write_scalar(&mut out, "bunqueue_workers_failed_total", "counter", "Total jobs failed by workers", workers.total_failed);
    write_scalar(&mut out, "bunqueue_webhooks_registered", "gauge", "Number of registered webhooks", webhooks_total);
    write_scalar(&mut out, "bunqueue_webhooks_enabled", "gauge", "Number of enabled webhooks", webhooks_enabled);

    // Storage & connections
    let degraded = u8::from(storage.disk_full || storage.error.is_some());
    let disk_full = u8::from(storage.disk_full);
    write_scalar(&mut out, "bunqueue_storage_degraded", "gauge", "Whether persistent storage is degraded", degraded);
    write_scalar(&mut out, "bunqueue_storage_disk_full", "gauge", "Whether persistent storage reported a full disk", disk_full);
    if let Some(sz) = sqlite_size_bytes {
        write_scalar(&mut out, "bunqueue_sqlite_database_size_bytes", "gauge", "SQLite database file size in bytes", sz);
    }
    let _ = writeln!(out, "# HELP bunqueue_connections Active client connections by transport");
    let _ = writeln!(out, "# TYPE bunqueue_connections gauge");
    let _ = writeln!(out, "bunqueue_connections{{transport=\"tcp\"}} {tcp_conns}");
    let _ = writeln!(out, "bunqueue_connections{{transport=\"websocket\"}} {ws_conns}");
    let _ = writeln!(out, "bunqueue_connections{{transport=\"sse\"}} {sse_conns}");

    // Process & build info
    write_scalar(&mut out, "bunqueue_process_heap_used_bytes", "gauge", "Process heap bytes currently used", rss);
    write_scalar(&mut out, "bunqueue_process_heap_total_bytes", "gauge", "Total process heap bytes", rss);
    write_scalar(&mut out, "bunqueue_process_resident_memory_bytes", "gauge", "Process resident memory size in bytes", rss);
    write_scalar(&mut out, "process_cpu_seconds_total", "counter", "Total user and system CPU time spent in seconds", format_args!("{cpu:.6}"));
    write_scalar(&mut out, "process_start_time_seconds", "gauge", "Start time of the process since unix epoch in seconds", format_args!("{start_time_secs:.3}"));
    write_scalar(&mut out, "process_resident_memory_bytes", "gauge", "Resident memory size in bytes", rss);
    write_scalar(&mut out, "process_heap_bytes", "gauge", "Process heap size in bytes", rss);
    let _ = writeln!(out, "# HELP bunqueue_build_info Build and runtime version information");
    let _ = writeln!(out, "# TYPE bunqueue_build_info gauge");
    let _ = writeln!(out, "bunqueue_build_info{{bun_version=\"rust\",version=\"{XQUEUE_VERSION}\"}} 1");

    // Backup telemetry & histograms (SI seconds)
    write_backup_metrics(&mut out, backup);
    write_histogram(&mut out, "bunqueue_push_duration_seconds", "Job push operation latency in seconds", push_hist);
    write_histogram(&mut out, "bunqueue_pull_duration_seconds", "Job pull operation latency in seconds", pull_hist);
    write_histogram(&mut out, "bunqueue_ack_duration_seconds", "Job acknowledgement operation latency in seconds", ack_hist);

    out
}
