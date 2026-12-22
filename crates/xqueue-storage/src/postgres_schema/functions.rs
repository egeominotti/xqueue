//! PostgreSQL schema v31 1-RTT linearizable PL/pgSQL helper functions.

pub const FUNCTIONS_DDL: &str = r#"
CREATE OR REPLACE FUNCTION bunqueue_add_job_log(
    p_namespace TEXT,
    p_job_id TEXT,
    p_level TEXT,
    p_message TEXT,
    p_created_at BIGINT,
    p_keep_logs INTEGER
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM bunqueue_jobs WHERE namespace = p_namespace AND id = p_job_id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN FALSE;
    END IF;
    IF p_keep_logs IS NOT NULL AND p_keep_logs <= 0 THEN
        DELETE FROM bunqueue_job_logs WHERE namespace = p_namespace AND job_id = p_job_id;
        RETURN TRUE;
    END IF;
    INSERT INTO bunqueue_job_logs(namespace, job_id, level, message, created_at)
    VALUES (p_namespace, p_job_id, p_level, p_message, p_created_at);
    IF p_keep_logs IS NOT NULL AND p_keep_logs > 0 THEN
        DELETE FROM bunqueue_job_logs
        WHERE namespace = p_namespace AND job_id = p_job_id
          AND id NOT IN (
              SELECT id FROM bunqueue_job_logs
              WHERE namespace = p_namespace AND job_id = p_job_id
              ORDER BY id DESC LIMIT p_keep_logs
          );
    END IF;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION bunqueue_clear_job_logs(
    p_namespace TEXT,
    p_job_id TEXT,
    p_keep_logs INTEGER
) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM bunqueue_jobs WHERE namespace = p_namespace AND id = p_job_id FOR UPDATE;
    IF p_keep_logs IS NOT NULL AND p_keep_logs > 0 THEN
        DELETE FROM bunqueue_job_logs
        WHERE namespace = p_namespace AND job_id = p_job_id
          AND id NOT IN (
              SELECT id FROM bunqueue_job_logs
              WHERE namespace = p_namespace AND job_id = p_job_id
              ORDER BY id DESC LIMIT p_keep_logs
          );
    ELSE
        DELETE FROM bunqueue_job_logs WHERE namespace = p_namespace AND job_id = p_job_id;
    END IF;
END;
$$;
"#;
