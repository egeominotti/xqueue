//! Core PostgreSQL schema v31 sequences, jobs, dependencies, flow, queue, and group tables.

pub const TABLES_CORE_DDL: &str = r#"
CREATE SEQUENCE IF NOT EXISTS xqueue_event_commit_seq AS BIGINT CACHE 1;
CREATE SEQUENCE IF NOT EXISTS xqueue_group_order_seq AS BIGINT CACHE 1;
CREATE SEQUENCE IF NOT EXISTS xqueue_relay_mid_seq AS BIGINT CACHE 1;

CREATE TABLE IF NOT EXISTS xqueue_schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at BIGINT NOT NULL,
    min_compatible_version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS xqueue_jobs (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    queue TEXT NOT NULL,
    payload BYTEA NOT NULL,
    state_meta BYTEA,
    state TEXT NOT NULL DEFAULT 'waiting',
    run_at BIGINT NOT NULL,
    created_at BIGINT NOT NULL,
    started_at BIGINT,
    completed_at BIGINT,
    last_heartbeat BIGINT,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 3,
    ttl BIGINT,
    timeout BIGINT,
    version BIGINT NOT NULL DEFAULT 1,
    priority DOUBLE PRECISION NOT NULL DEFAULT 0,
    lifo BOOLEAN NOT NULL DEFAULT FALSE,
    group_id TEXT,
    group_order BIGINT NOT NULL DEFAULT nextval('xqueue_group_order_seq'),
    weight BIGINT NOT NULL DEFAULT 1,
    tags TEXT[] NOT NULL DEFAULT '{}',
    unique_key TEXT,
    unique_expires_at BIGINT,
    custom_id TEXT,
    parent_id TEXT,
    lease_owner TEXT,
    lease_broker_id TEXT,
    lease_broker_session_id TEXT,
    lease_token TEXT,
    lease_until BIGINT,
    lease_duration_ms BIGINT,
    lease_renewals INTEGER NOT NULL DEFAULT 0,
    result BYTEA,
    dlq_entry BYTEA,
    dlq_retry_state BYTEA,
    error TEXT,
    failure_reason TEXT,
    PRIMARY KEY (namespace, id)
);

CREATE INDEX IF NOT EXISTS xqueue_jobs_ready_idx
    ON xqueue_jobs (namespace, queue, priority DESC, run_at, id)
    WHERE state IN ('waiting','prioritized','delayed');
CREATE INDEX IF NOT EXISTS xqueue_jobs_state_idx
    ON xqueue_jobs (namespace, queue, state, created_at, id);
CREATE INDEX IF NOT EXISTS xqueue_jobs_lease_idx
    ON xqueue_jobs (namespace, lease_until)
    WHERE state = 'active';
CREATE INDEX IF NOT EXISTS xqueue_jobs_broker_session_lease_idx
    ON xqueue_jobs (namespace, lease_broker_id, lease_broker_session_id, id)
    WHERE state = 'active';
CREATE INDEX IF NOT EXISTS xqueue_jobs_parent_idx
    ON xqueue_jobs (namespace, parent_id)
    WHERE parent_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS xqueue_jobs_group_ready_idx
    ON xqueue_jobs (namespace, queue, group_id, priority ASC, run_at ASC, group_order ASC, id ASC)
    WHERE group_id IS NOT NULL AND state IN ('waiting','prioritized','delayed');
CREATE INDEX IF NOT EXISTS xqueue_jobs_group_active_idx
    ON xqueue_jobs (namespace, queue, group_id)
    WHERE group_id IS NOT NULL AND state = 'active';
CREATE INDEX IF NOT EXISTS xqueue_jobs_fifo_ready_idx
    ON xqueue_jobs (namespace, queue, priority DESC, run_at ASC, id ASC)
    WHERE group_id IS NULL AND NOT lifo AND state IN ('waiting','prioritized','delayed');
CREATE INDEX IF NOT EXISTS xqueue_jobs_lifo_ready_idx
    ON xqueue_jobs (namespace, queue, priority DESC, id DESC)
    WHERE group_id IS NULL AND lifo AND state IN ('waiting','prioritized','delayed');
CREATE INDEX IF NOT EXISTS xqueue_jobs_ttl_ready_idx
    ON xqueue_jobs (namespace, queue, (created_at + ttl))
    WHERE ttl IS NOT NULL AND state IN ('waiting','prioritized','delayed');
CREATE INDEX IF NOT EXISTS xqueue_jobs_tags_gin_idx
    ON xqueue_jobs USING GIN (tags)
    WHERE state IN ('waiting','prioritized','delayed');
CREATE UNIQUE INDEX IF NOT EXISTS xqueue_jobs_live_unique_key_idx
    ON xqueue_jobs (namespace, queue, unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('waiting','prioritized','delayed','waiting-children','active');

CREATE TABLE IF NOT EXISTS xqueue_dependencies (
    namespace TEXT NOT NULL,
    job_id TEXT NOT NULL,
    dependency_id TEXT NOT NULL,
    PRIMARY KEY (namespace, job_id, dependency_id)
);
CREATE INDEX IF NOT EXISTS xqueue_dependencies_reverse_idx
    ON xqueue_dependencies (namespace, dependency_id, job_id);

CREATE TABLE IF NOT EXISTS xqueue_completions (
    namespace TEXT NOT NULL,
    job_id TEXT NOT NULL,
    queue TEXT NOT NULL,
    result BYTEA,
    completed_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, job_id)
);

CREATE TABLE IF NOT EXISTS xqueue_flow_failures (
    namespace TEXT NOT NULL,
    parent_id TEXT NOT NULL,
    child_id TEXT NOT NULL,
    child_queue TEXT NOT NULL,
    mode TEXT NOT NULL,
    error TEXT NOT NULL,
    created_at BIGINT NOT NULL,
    PRIMARY KEY (namespace, parent_id, child_id)
);

CREATE TABLE IF NOT EXISTS xqueue_repeat_links (
    namespace TEXT NOT NULL,
    original_id TEXT NOT NULL,
    successor_id TEXT NOT NULL,
    PRIMARY KEY (namespace, original_id)
);

CREATE TABLE IF NOT EXISTS xqueue_queue_state (
    namespace TEXT NOT NULL,
    queue TEXT NOT NULL,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    rate_limit BIGINT,
    rate_count BIGINT NOT NULL DEFAULT 0,
    rate_duration_ms BIGINT,
    rate_window_started_at BIGINT NOT NULL DEFAULT 0,
    rate_expires_at BIGINT,
    concurrency_limit INTEGER,
    concurrency_expires_at BIGINT,
    group_sequence BIGINT NOT NULL DEFAULT 0,
    stall_config BYTEA,
    dlq_config BYTEA,
    PRIMARY KEY (namespace, queue)
);

CREATE TABLE IF NOT EXISTS xqueue_group_state (
    namespace TEXT NOT NULL,
    queue TEXT NOT NULL,
    group_id TEXT NOT NULL,
    rate_limit BIGINT,
    rate_duration_ms BIGINT,
    rate_count BIGINT NOT NULL DEFAULT 0,
    rate_window_started_at BIGINT NOT NULL DEFAULT 0,
    concurrency_limit INTEGER,
    concurrency_expires_at BIGINT,
    last_worker_concurrency INTEGER,
    paused BOOLEAN NOT NULL DEFAULT FALSE,
    manual_rate_limit_until BIGINT,
    last_served BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (namespace, queue, group_id)
);
"#;
