//! S3 backup and CloudAgent environment variable parsers (`config/cloud.ts`, `config/settings.ts`).

use super::env::{env_var_any, parse_env_u64};
use super::types::{CloudConfig, ServerConfig};
use xqueue_storage::s3_backup::S3BackupConfig;

/// Parse a boolean env var honoring standard words (`true`/`1`/`yes`/`on` vs `false`/`0`/`no`/`off`).
pub(super) fn parse_env_bool(keys: &[&str], default: bool) -> bool {
    let Some(raw) = env_var_any(keys) else {
        return default;
    };
    match raw.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => true,
        "false" | "0" | "no" | "off" => false,
        _ => default,
    }
}

pub(super) fn apply_env_s3(cfg: &mut ServerConfig, problems: &mut Vec<String>) {
    if !parse_env_bool(&["S3_BACKUP_ENABLED"], false) {
        return;
    }
    let mut s3 = S3BackupConfig {
        enabled: true,
        ..S3BackupConfig::default()
    };
    if let Some(dp) = &cfg.data_path {
        s3.database_path = dp.clone();
    }
    s3.endpoint = env_var_any(&["S3_ENDPOINT"]).unwrap_or_default();
    s3.bucket = env_var_any(&["S3_BUCKET"]).unwrap_or_default();
    s3.region = env_var_any(&["S3_REGION"]).unwrap_or_else(|| "us-east-1".into());
    s3.access_key_id = env_var_any(&["S3_ACCESS_KEY_ID"]).unwrap_or_default();
    s3.secret_access_key = env_var_any(&["S3_SECRET_ACCESS_KEY"]).unwrap_or_default();
    if let Some(p) = env_var_any(&["S3_PREFIX"]) {
        s3.prefix = p;
    }
    if let Some(n) = parse_env_u64(&["S3_BACKUP_INTERVAL"], "S3_BACKUP_INTERVAL", problems) {
        s3.interval_ms = n.max(60_000);
    }
    if let Some(n) = parse_env_u64(&["S3_BACKUP_RETENTION"], "S3_BACKUP_RETENTION", problems) {
        s3.retention = (n as usize).max(1);
    }
    if s3.bucket.is_empty() {
        s3.config_errors.push("S3_BUCKET is required".into());
    }
    if s3.access_key_id.is_empty() || s3.secret_access_key.is_empty() {
        s3.config_errors
            .push("S3_ACCESS_KEY_ID and S3_SECRET_ACCESS_KEY are required".into());
    }
    cfg.s3_backup = Some(s3);
}

pub(super) fn apply_env_cloud(cfg: &mut ServerConfig, problems: &mut Vec<String>) {
    let (Some(url), Some(api_key)) = (
        env_var_any(&["BUNQUEUE_CLOUD_URL", "XQUEUE_CLOUD_URL"]),
        env_var_any(&["BUNQUEUE_CLOUD_API_KEY", "XQUEUE_CLOUD_API_KEY"]),
    ) else {
        return;
    };

    // Never fall back signing_secret to api_key; keep None so X-Signature headers are omitted.
    let signing_secret = env_var_any(&["BUNQUEUE_CLOUD_SIGNING_SECRET"]);
    let instance_id =
        env_var_any(&["BUNQUEUE_CLOUD_INSTANCE_ID"]).unwrap_or_else(|| cfg.broker_id.clone());
    let instance_name =
        env_var_any(&["BUNQUEUE_CLOUD_INSTANCE_NAME"]).unwrap_or_else(|| instance_id.clone());
    let base_interval_ms = parse_env_u64(
        &["BUNQUEUE_CLOUD_INTERVAL_MS"],
        "BUNQUEUE_CLOUD_INTERVAL_MS",
        problems,
    )
    .unwrap_or(15_000)
    .max(1_000);

    let buffer_size = match parse_env_u64(
        &["BUNQUEUE_CLOUD_BUFFER_SIZE"],
        "BUNQUEUE_CLOUD_BUFFER_SIZE",
        problems,
    ) {
        Some(0) => {
            problems.push("BUNQUEUE_CLOUD_BUFFER_SIZE must be >= 1".into());
            720
        }
        Some(n) => n as usize,
        None => 720,
    };

    let circuit_breaker_threshold = match parse_env_u64(
        &["BUNQUEUE_CLOUD_CIRCUIT_BREAKER_THRESHOLD"],
        "BUNQUEUE_CLOUD_CIRCUIT_BREAKER_THRESHOLD",
        problems,
    ) {
        Some(0) => {
            problems.push("BUNQUEUE_CLOUD_CIRCUIT_BREAKER_THRESHOLD must be >= 1".into());
            5
        }
        Some(n) => n.min(u32::MAX as u64) as u32,
        None => 5,
    };

    let circuit_breaker_reset_ms = match parse_env_u64(
        &["BUNQUEUE_CLOUD_CIRCUIT_BREAKER_RESET_MS"],
        "BUNQUEUE_CLOUD_CIRCUIT_BREAKER_RESET_MS",
        problems,
    ) {
        Some(0) => {
            problems.push("BUNQUEUE_CLOUD_CIRCUIT_BREAKER_RESET_MS must be >= 1".into());
            60_000
        }
        Some(n) => n,
        None => 60_000,
    };

    let include_job_data = parse_env_bool(&["BUNQUEUE_CLOUD_INCLUDE_JOB_DATA"], true);
    let enable_commands = parse_env_bool(
        &["BUNQUEUE_CLOUD_REMOTE_COMMANDS", "BUNQUEUE_CLOUD_COMMANDS"],
        true,
    );
    let use_websocket = parse_env_bool(&["BUNQUEUE_CLOUD_USE_WEBSOCKET"], true);
    let use_http = parse_env_bool(&["BUNQUEUE_CLOUD_USE_HTTP"], true);

    let redact_fields = env_var_any(&["BUNQUEUE_CLOUD_REDACT_FIELDS"])
        .map(|v| {
            v.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let event_filter = env_var_any(&["BUNQUEUE_CLOUD_EVENTS"])
        .map(|v| {
            v.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();

    cfg.cloud = Some(CloudConfig {
        url: url.trim_end_matches('/').to_string(),
        api_key,
        signing_secret,
        instance_id,
        instance_name,
        base_interval_ms,
        include_job_data,
        redact_fields,
        event_filter,
        enable_commands,
        use_websocket,
        use_http,
        buffer_size,
        circuit_breaker_threshold,
        circuit_breaker_reset_ms,
    });
}
