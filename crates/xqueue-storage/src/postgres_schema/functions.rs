//! PostgreSQL schema v31 1-RTT linearizable PL/pgSQL helper functions.

pub const FUNCTIONS_DDL: &str = r#"
CREATE OR REPLACE FUNCTION xqueue_add_job_log(
    p_namespace TEXT,
    p_job_id TEXT,
    p_level TEXT,
    p_message TEXT,
    p_created_at BIGINT,
    p_keep_logs INTEGER
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM xqueue_jobs WHERE namespace = p_namespace AND id = p_job_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN FALSE;
    END IF;
    IF p_keep_logs IS NOT NULL AND p_keep_logs <= 0 THEN
        DELETE FROM xqueue_job_logs WHERE namespace = p_namespace AND job_id = p_job_id;
        RETURN TRUE;
    END IF;
    INSERT INTO xqueue_job_logs(namespace, job_id, level, message, created_at)
    VALUES (p_namespace, p_job_id, p_level, p_message, p_created_at);
    IF p_keep_logs IS NOT NULL AND p_keep_logs > 0 THEN
        DELETE FROM xqueue_job_logs
        WHERE namespace = p_namespace AND job_id = p_job_id
          AND id NOT IN (
              SELECT id FROM xqueue_job_logs
              WHERE namespace = p_namespace AND job_id = p_job_id
              ORDER BY id DESC LIMIT p_keep_logs
          );
    END IF;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION xqueue_clear_job_logs(
    p_namespace TEXT,
    p_job_id TEXT,
    p_keep_logs INTEGER
) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM xqueue_jobs WHERE namespace = p_namespace AND id = p_job_id FOR UPDATE;
    IF p_keep_logs IS NOT NULL AND p_keep_logs > 0 THEN
        DELETE FROM xqueue_job_logs
        WHERE namespace = p_namespace AND job_id = p_job_id
          AND id NOT IN (
              SELECT id FROM xqueue_job_logs
              WHERE namespace = p_namespace AND job_id = p_job_id
              ORDER BY id DESC LIMIT p_keep_logs
          );
    ELSE
        DELETE FROM xqueue_job_logs WHERE namespace = p_namespace AND job_id = p_job_id;
    END IF;
END;
$$;

CREATE OR REPLACE FUNCTION xqueue_select_ungrouped_fast(
    p_namespace TEXT,
    p_queue TEXT,
    p_broker_id TEXT,
    p_min_wait_ms BIGINT,
    p_tags TEXT[],
    p_limit BIGINT
) RETURNS TABLE(
    status TEXT,
    now_ms BIGINT,
    id TEXT,
    payload BYTEA,
    weight BIGINT,
    timeout BIGINT
) LANGUAGE plpgsql AS $$
DECLARE
    v_now BIGINT;
    v_paused BOOLEAN;
    v_rate_limit BIGINT;
    v_rate_exp BIGINT;
    v_conc_limit INTEGER;
    v_conc_exp BIGINT;
    v_eligible BIGINT;
    v_rows INTEGER := 0;
BEGIN
    PERFORM 1 FROM xqueue_brokers
    WHERE namespace = p_namespace AND broker_id = p_broker_id
    FOR KEY SHARE;

    SELECT qs.paused, qs.rate_limit, qs.rate_expires_at, qs.concurrency_limit, qs.concurrency_expires_at,
           floor(extract(epoch from clock_timestamp()) * 1000)::bigint
    INTO v_paused, v_rate_limit, v_rate_exp, v_conc_limit, v_conc_exp, v_now
    FROM xqueue_queue_state AS qs
    WHERE qs.namespace = p_namespace AND qs.queue = p_queue
    FOR SHARE;

    IF NOT FOUND THEN
        INSERT INTO xqueue_queue_state(namespace, queue)
        VALUES (p_namespace, p_queue) ON CONFLICT DO NOTHING;
        SELECT qs.paused, qs.rate_limit, qs.rate_expires_at, qs.concurrency_limit, qs.concurrency_expires_at,
               floor(extract(epoch from clock_timestamp()) * 1000)::bigint
        INTO v_paused, v_rate_limit, v_rate_exp, v_conc_limit, v_conc_exp, v_now
        FROM xqueue_queue_state AS qs
        WHERE qs.namespace = p_namespace AND qs.queue = p_queue
        FOR SHARE;
    END IF;

    IF v_paused THEN
        RETURN QUERY SELECT 'paused'::TEXT, v_now, NULL::TEXT, NULL::BYTEA, NULL::BIGINT, NULL::BIGINT;
        RETURN;
    END IF;

    IF (v_rate_limit IS NOT NULL AND (v_rate_exp IS NULL OR v_rate_exp > v_now))
       OR (v_conc_limit IS NOT NULL AND (v_conc_exp IS NULL OR v_conc_exp > v_now)) THEN
        RETURN QUERY SELECT 'fallback'::TEXT, v_now, NULL::TEXT, NULL::BYTEA, NULL::BIGINT, NULL::BIGINT;
        RETURN;
    END IF;

    IF EXISTS (
        SELECT 1 FROM xqueue_jobs AS j
        WHERE j.namespace = p_namespace AND j.queue = p_queue
          AND j.state IN ('waiting','prioritized','delayed')
          AND j.ttl IS NOT NULL AND j.created_at + j.ttl < v_now
    ) THEN
        RETURN QUERY SELECT 'fallback'::TEXT, v_now, NULL::TEXT, NULL::BYTEA, NULL::BIGINT, NULL::BIGINT;
        RETURN;
    END IF;

    v_eligible := v_now - GREATEST(p_min_wait_ms, 0);

    IF cardinality(p_tags) = 0 THEN
        RETURN QUERY
        WITH lifo_c AS (
            SELECT j.id, j.payload, j.weight, j.timeout, j.priority, j.lifo, j.run_at
            FROM xqueue_jobs AS j
            WHERE j.namespace = p_namespace AND j.queue = p_queue
              AND j.group_id IS NULL AND j.lifo
              AND j.state IN ('waiting','prioritized','delayed')
              AND j.run_at <= v_eligible
              AND (j.ttl IS NULL OR j.created_at + j.ttl >= v_now)
              AND NOT EXISTS (
                  SELECT 1 FROM xqueue_dependencies AS d
                  WHERE d.namespace = j.namespace AND d.job_id = j.id
                    AND NOT EXISTS (
                        SELECT 1 FROM xqueue_completions AS c
                        WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                    )
              )
            ORDER BY j.priority DESC, j.id DESC
            LIMIT p_limit
            FOR UPDATE OF j SKIP LOCKED
        ), fifo_c AS (
            SELECT j.id, j.payload, j.weight, j.timeout, j.priority, j.lifo, j.run_at
            FROM xqueue_jobs AS j
            WHERE j.namespace = p_namespace AND j.queue = p_queue
              AND j.group_id IS NULL AND NOT j.lifo
              AND j.state IN ('waiting','prioritized','delayed')
              AND j.run_at <= v_eligible
              AND (j.ttl IS NULL OR j.created_at + j.ttl >= v_now)
              AND NOT EXISTS (
                  SELECT 1 FROM xqueue_dependencies AS d
                  WHERE d.namespace = j.namespace AND d.job_id = j.id
                    AND NOT EXISTS (
                        SELECT 1 FROM xqueue_completions AS c
                        WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                    )
              )
            ORDER BY j.priority DESC, j.run_at ASC, j.id ASC
            LIMIT p_limit
            FOR UPDATE OF j SKIP LOCKED
        )
        SELECT 'row'::TEXT, v_now, m.id, m.payload, m.weight, m.timeout
        FROM (SELECT * FROM lifo_c UNION ALL SELECT * FROM fifo_c) AS m
        ORDER BY m.priority DESC,
                 CASE WHEN m.lifo THEN 0 ELSE 1 END,
                 CASE WHEN m.lifo THEN m.id END DESC,
                 CASE WHEN NOT m.lifo THEN m.run_at END ASC,
                 m.id ASC
        LIMIT p_limit;
    ELSE
        RETURN QUERY
        WITH lifo_c AS (
            SELECT j.id, j.payload, j.weight, j.timeout, j.priority, j.lifo, j.run_at
            FROM xqueue_jobs AS j
            WHERE j.namespace = p_namespace AND j.queue = p_queue
              AND j.group_id IS NULL AND j.lifo
              AND j.state IN ('waiting','prioritized','delayed')
              AND j.run_at <= v_eligible
              AND (j.ttl IS NULL OR j.created_at + j.ttl >= v_now)
              AND j.tags @> p_tags
              AND NOT EXISTS (
                  SELECT 1 FROM xqueue_dependencies AS d
                  WHERE d.namespace = j.namespace AND d.job_id = j.id
                    AND NOT EXISTS (
                        SELECT 1 FROM xqueue_completions AS c
                        WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                    )
              )
            ORDER BY j.priority DESC, j.id DESC
            LIMIT p_limit
            FOR UPDATE OF j SKIP LOCKED
        ), fifo_c AS (
            SELECT j.id, j.payload, j.weight, j.timeout, j.priority, j.lifo, j.run_at
            FROM xqueue_jobs AS j
            WHERE j.namespace = p_namespace AND j.queue = p_queue
              AND j.group_id IS NULL AND NOT j.lifo
              AND j.state IN ('waiting','prioritized','delayed')
              AND j.run_at <= v_eligible
              AND (j.ttl IS NULL OR j.created_at + j.ttl >= v_now)
              AND j.tags @> p_tags
              AND NOT EXISTS (
                  SELECT 1 FROM xqueue_dependencies AS d
                  WHERE d.namespace = j.namespace AND d.job_id = j.id
                    AND NOT EXISTS (
                        SELECT 1 FROM xqueue_completions AS c
                        WHERE c.namespace = d.namespace AND c.job_id = d.dependency_id
                    )
              )
            ORDER BY j.priority DESC, j.run_at ASC, j.id ASC
            LIMIT p_limit
            FOR UPDATE OF j SKIP LOCKED
        )
        SELECT 'row'::TEXT, v_now, m.id, m.payload, m.weight, m.timeout
        FROM (SELECT * FROM lifo_c UNION ALL SELECT * FROM fifo_c) AS m
        ORDER BY m.priority DESC,
                 CASE WHEN m.lifo THEN 0 ELSE 1 END,
                 CASE WHEN m.lifo THEN m.id END DESC,
                 CASE WHEN NOT m.lifo THEN m.run_at END ASC,
                 m.id ASC
        LIMIT p_limit;
    END IF;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    IF v_rows < p_limit AND EXISTS (
        SELECT 1 FROM xqueue_jobs AS j
        WHERE j.namespace = p_namespace AND j.queue = p_queue
          AND j.group_id IS NOT NULL
          AND j.state IN ('waiting','prioritized','delayed')
    ) THEN
        RETURN QUERY SELECT 'need_groups'::TEXT, v_now, NULL::TEXT, NULL::BYTEA, NULL::BIGINT, NULL::BIGINT;
    END IF;
END;
$$;
"#;
