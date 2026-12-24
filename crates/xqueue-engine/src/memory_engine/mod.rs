//! High-performance multi-core `ShardedMemoryEngine` implementing `CoreBackend`,
//! `OpsBackend`, and `RelayBackend` (and therefore `BrokerBackend`).
//!
//! Uses `N = next_pow2(cpus).clamp(4, 64)` `parking_lot::RwLock<QueueShard>`s and
//! `N` `parking_lot::RwLock<ProcessingShard>`s with strict lock hierarchy:
//! `job_index -> completed_jobs -> shards[N] (sorted asc) -> processing_shards[N]`.

mod ack_batch_commit;
mod ack_batch_fast;
mod ack_batch_ops;
mod ack_ops;
mod background_reclaim;
mod background_ticks;
mod clean_ops;
mod core_backend_impl;
mod cron_ops;
mod dashboard_ops;
mod dlq_ops;
mod fail_ops;
mod fail_terminal_ops;
mod flow_failure_ops;
mod group_admin;
mod group_limits;
mod group_queries;
mod helpers;
mod job_discard_wait_ops;
mod job_mutate_ops;
mod job_requeue_ops;
mod job_transition_ops;
mod limits_ops;
mod lock_ops;
mod logs_streams_ops;
mod monitoring_ops;
mod ops_backend_impl;
mod pull_batch;
mod pull_encoded;
mod pull_select;
mod pull_single;
mod push_batch;
mod push_dedup;
mod push_flow;
mod push_flow_dedup;
mod push_flow_encoded;
mod push_flow_meta;
mod push_flow_validate;
mod push_plain;
mod push_single;
mod query_ops;
mod queue_ctrl_ops;
mod queue_query_ops;
mod recovery;
mod recovery_phases;
mod retention_ops;
mod state;
mod workers_webhooks_ops;

pub use state::ShardedMemoryEngine;
