//! Auxiliary PostgreSQL schema v31 tables: crons, workers, brokers, events, logs, streams,
//! metrics, and multi-broker native Relay tables.

pub const TABLES_AUX_DDL: &str = r#"
CREATE TABLE IF NOT EXISTS bunqueue_crons (
    namespace TEXT NOT NULL,
    name TEXT NOT NULL,
    payload BYTEA NOT NULL,
    next_run BIGINT NOT NULL,
    executions BIGINT NOT NULL DEFAULT 0,
    max_limit BIGINT,
    PRIMARY KEY (namespace, name)
);
CREATE INDEX IF NOT EXISTS bunqueue_crons_due_idx
    ON bunqueue_crons (namespace, next_run, name);

CREATE TABLE IF NOT EXISTS bunqueue_workers (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    broker_id TEXT NOT NULL,
    broker_session_id TEXT NOT NULL,
    client_id TEXT,
    queues TEXT[] NOT NULL DEFAULT '{}',
    payload BYTEA NOT NULL,
    last_seen BIGINT NOT NULL,
    PRIMARY KEY (namespace, id)
);
CREATE INDEX IF NOT EXISTS bunqueue_workers_session_idx
    ON bunqueue_workers (namespace, broker_id, broker_session_id);

CREATE TABLE IF NOT EXISTS bunqueue_brokers (
    namespace TEXT NOT NULL,
    broker_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    started_at BIGINT NOT NULL,
    heartbeat_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, broker_id)
);

CREATE TABLE IF NOT EXISTS bunqueue_events (
    id BIGSERIAL PRIMARY KEY,
    namespace TEXT NOT NULL,
    queue TEXT NOT NULL,
    event_type TEXT NOT NULL,
    job_id TEXT NOT NULL,
    payload BYTEA,
    created_at BIGINT NOT NULL,
    transaction_id BIGINT NOT NULL DEFAULT pg_current_xact_id()::text::bigint
);
CREATE INDEX IF NOT EXISTS bunqueue_events_ns_tx_idx
    ON bunqueue_events (namespace, transaction_id, id);

CREATE TABLE IF NOT EXISTS bunqueue_event_commits (
    namespace TEXT NOT NULL,
    transaction_id BIGINT NOT NULL,
    commit_seq BIGINT,
    PRIMARY KEY (namespace, transaction_id)
);
CREATE INDEX IF NOT EXISTS bunqueue_event_commits_replay_idx
    ON bunqueue_event_commits (namespace, commit_seq, transaction_id);

CREATE TABLE IF NOT EXISTS bunqueue_event_prune_watermarks (
    namespace TEXT NOT NULL,
    queue TEXT NOT NULL,
    source_event_id BIGINT NOT NULL DEFAULT 0,
    pruned_through BIGINT NOT NULL DEFAULT 0,
    transaction_id BIGINT,
    commit_seq BIGINT,
    pruned_commit_seq BIGINT,
    self_pruned_commit_seq BIGINT,
    prunes_current_transaction BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (namespace, queue, source_event_id)
);
CREATE INDEX IF NOT EXISTS bunqueue_event_prune_watermarks_commit_idx
    ON bunqueue_event_prune_watermarks (namespace, queue, commit_seq DESC);
CREATE INDEX IF NOT EXISTS bunqueue_event_prune_watermarks_transaction_idx
    ON bunqueue_event_prune_watermarks (namespace, transaction_id);

CREATE TABLE IF NOT EXISTS bunqueue_job_logs (
    id BIGSERIAL PRIMARY KEY,
    namespace TEXT NOT NULL,
    job_id TEXT NOT NULL,
    level TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS bunqueue_job_logs_job_idx
    ON bunqueue_job_logs (namespace, job_id, id);

CREATE TABLE IF NOT EXISTS bunqueue_job_streams (
    namespace TEXT NOT NULL,
    job_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    event TEXT NOT NULL,
    payload BYTEA NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, job_id, seq)
);

CREATE TABLE IF NOT EXISTS bunqueue_metric_buckets (
    namespace TEXT NOT NULL,
    queue TEXT NOT NULL,
    metric_type TEXT NOT NULL,
    minute BIGINT NOT NULL,
    count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (namespace, queue, metric_type, minute)
);

CREATE TABLE IF NOT EXISTS bunqueue_metric_totals (
    namespace TEXT NOT NULL,
    queue TEXT NOT NULL,
    metric_type TEXT NOT NULL,
    total_count BIGINT NOT NULL DEFAULT 0,
    prev_ts BIGINT NOT NULL DEFAULT 0,
    prev_count BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (namespace, queue, metric_type)
);

CREATE TABLE IF NOT EXISTS bunqueue_relay_nodes (
    namespace TEXT NOT NULL,
    relay_namespace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    info TEXT NOT NULL,
    registered_at BIGINT NOT NULL,
    lease_until BIGINT NOT NULL,
    last_heartbeat BIGINT,
    inbox_max_length INTEGER NOT NULL,
    dropped BIGINT NOT NULL DEFAULT 0,
    next_seq BIGINT NOT NULL DEFAULT 1,
    PRIMARY KEY (namespace, relay_namespace, node_id)
);
CREATE INDEX IF NOT EXISTS bunqueue_relay_nodes_lease_idx
    ON bunqueue_relay_nodes (namespace, relay_namespace, lease_until);
CREATE INDEX IF NOT EXISTS bunqueue_relay_nodes_registered_idx
    ON bunqueue_relay_nodes (namespace, relay_namespace, registered_at, node_id);

CREATE TABLE IF NOT EXISTS bunqueue_relay_subscriptions (
    namespace TEXT NOT NULL,
    relay_namespace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    endpoint_id TEXT NOT NULL,
    pattern TEXT NOT NULL,
    PRIMARY KEY (namespace, relay_namespace, node_id, endpoint_id, pattern)
);
CREATE INDEX IF NOT EXISTS bunqueue_relay_subscriptions_pattern_idx
    ON bunqueue_relay_subscriptions (namespace, relay_namespace, pattern, node_id, endpoint_id);

CREATE TABLE IF NOT EXISTS bunqueue_relay_retained (
    namespace TEXT NOT NULL,
    relay_namespace TEXT NOT NULL,
    topic TEXT NOT NULL,
    mid TEXT NOT NULL,
    ts BIGINT NOT NULL,
    expires_at BIGINT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (namespace, relay_namespace, topic)
);
CREATE INDEX IF NOT EXISTS bunqueue_relay_retained_expires_idx
    ON bunqueue_relay_retained (namespace, relay_namespace, expires_at, topic);

CREATE TABLE IF NOT EXISTS bunqueue_relay_inbox (
    namespace TEXT NOT NULL,
    relay_namespace TEXT NOT NULL,
    node_id TEXT NOT NULL,
    seq BIGINT NOT NULL,
    mid TEXT NOT NULL,
    topic TEXT NOT NULL,
    data TEXT NOT NULL,
    ts BIGINT NOT NULL,
    endpoint_ids TEXT NOT NULL,
    PRIMARY KEY (namespace, relay_namespace, node_id, seq)
);
"#;
