//! Exact Prometheus text exposition format (`text/plain; version=0.0.4; charset=utf-8`)
//! matching every bunqueue v2.10.2 metric name, label, and 15-bucket latency histogram.

pub mod format;
mod sections;
pub mod sys_stats;

pub use format::format_prometheus_metrics;
pub use sys_stats::{process_cpu_seconds, process_rss_bytes};
