//! Environment variable configuration parser.

use super::env_cloud::{apply_env_cloud, apply_env_s3, parse_env_bool};
use super::types::{ServerConfig, StorageDriverChoice, TcpIoEngine, TlsConfig};
use std::path::PathBuf;

pub(super) fn env_var_any(keys: &[&str]) -> Option<String> {
    for k in keys {
        if let Ok(v) = std::env::var(k) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub(super) fn parse_env_u64(
    keys: &[&str],
    label: &str,
    problems: &mut Vec<String>,
) -> Option<u64> {
    let raw = env_var_any(keys)?;
    match raw.parse::<u64>() {
        Ok(v) => Some(v),
        Err(_) => {
            problems.push(format!("{label} must be a non-negative integer (got '{raw}')"));
            None
        }
    }
}

pub(super) fn parse_driver(raw: &str, problems: &mut Vec<String>) -> StorageDriverChoice {
    match raw.to_ascii_lowercase().as_str() {
        "auto" => StorageDriverChoice::Auto,
        "memory" | "mem" => StorageDriverChoice::Memory,
        "sqlite" | "sqlite3" => StorageDriverChoice::Sqlite,
        "postgres" | "postgresql" | "pg" => StorageDriverChoice::Postgres,
        other => {
            problems.push(format!(
                "Invalid storage driver '{other}' (expected auto|memory|sqlite|postgres)"
            ));
            StorageDriverChoice::Auto
        }
    }
}

pub(super) fn apply_env_config(cfg: &mut ServerConfig, problems: &mut Vec<String>) {
    if let Some(h) = env_var_any(&["XQUEUE_HOST", "HOST"]) {
        cfg.host = h;
    }
    if let Some(p) = parse_env_u64(&["XQUEUE_TCP_PORT", "TCP_PORT"], "TCP_PORT", problems) {
        if p > u16::MAX as u64 {
            problems.push(format!("TCP_PORT out of range: {p}"));
        } else {
            cfg.tcp_port = p as u16;
        }
    }
    if let Some(p) = parse_env_u64(&["XQUEUE_HTTP_PORT", "HTTP_PORT"], "HTTP_PORT", problems) {
        if p > u16::MAX as u64 {
            problems.push(format!("HTTP_PORT out of range: {p}"));
        } else {
            cfg.http_port = p as u16;
        }
    }
    if let Some(s) = env_var_any(&["XQUEUE_TCP_SOCKET_PATH", "TCP_SOCKET_PATH"]) {
        cfg.tcp_socket_path = Some(PathBuf::from(s));
    }
    if let Some(s) = env_var_any(&["XQUEUE_HTTP_SOCKET_PATH", "HTTP_SOCKET_PATH"]) {
        cfg.http_socket_path = Some(PathBuf::from(s));
    }
    for key in ["XQUEUE_AUTH_TOKENS", "AUTH_TOKENS"] {
        if let Ok(raw) = std::env::var(key) {
            if !raw.is_empty() {
                let tokens: Vec<String> = raw
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if tokens.is_empty() {
                    problems.push(format!(
                        "Invalid {key}: expected a comma-separated list of non-empty tokens"
                    ));
                } else {
                    cfg.auth_tokens = tokens;
                }
                break;
            }
        }
    }
    if let Some(cors) = env_var_any(&["CORS_ALLOW_ORIGIN", "XQUEUE_CORS_ALLOW_ORIGIN"]) {
        cfg.cors_origins = Some(
            cors.split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
        );
    }
    if env_var_any(&["METRICS_AUTH"]).is_some() {
        cfg.require_auth_for_metrics = parse_env_bool(&["METRICS_AUTH"], false);
    }
    if let Some(n) = parse_env_u64(&["METRICS_MAX_QUEUES"], "METRICS_MAX_QUEUES", problems) {
        cfg.metrics_max_queues = n as usize;
    }
    if env_var_any(&["TRUST_PROXY"]).is_some() {
        cfg.trust_proxy = parse_env_bool(&["TRUST_PROXY"], false);
    }
    if let Some(n) = parse_env_u64(&["TRUST_PROXY_HOPS"], "TRUST_PROXY_HOPS", problems) {
        cfg.trust_proxy_hops = (n as usize).max(1);
    }
    if let Some(n) = parse_env_u64(
        &["RATE_LIMIT_MAX_REQUESTS"],
        "RATE_LIMIT_MAX_REQUESTS",
        problems,
    ) {
        if n == 0 || n > 10_000_000 {
            problems.push("RATE_LIMIT_MAX_REQUESTS must be in 1..=10000000".into());
        } else {
            cfg.rate_limit_max_requests = n as u32;
        }
    }
    // RATE_LIMIT_WINDOW_MS=0 disables rate limiting (matching rateLimiter.ts:44-48).
    if let Some(n) = parse_env_u64(&["RATE_LIMIT_WINDOW_MS"], "RATE_LIMIT_WINDOW_MS", problems) {
        cfg.rate_limit_window_ms = n;
    }
    if let Some(n) = parse_env_u64(&["TCP_MAX_CONNECTIONS"], "TCP_MAX_CONNECTIONS", problems) {
        cfg.tcp_max_connections = (n as usize).max(1);
    }
    if let Some(n) = parse_env_u64(&["TCP_AUTH_TIMEOUT_MS"], "TCP_AUTH_TIMEOUT_MS", problems) {
        cfg.tcp_auth_timeout_ms = n.max(100);
    }
    if let Some(raw) = env_var_any(&["XQUEUE_TCP_IO_ENGINE", "TCP_IO_ENGINE"]) {
        match raw.to_ascii_lowercase().as_str() {
            "auto" => cfg.tcp_io_engine = TcpIoEngine::Auto,
            "io_uring" | "iouring" | "uring" => cfg.tcp_io_engine = TcpIoEngine::IoUring,
            "tokio" => cfg.tcp_io_engine = TcpIoEngine::Tokio,
            other => problems.push(format!(
                "Invalid XQUEUE_TCP_IO_ENGINE '{other}' (expected auto|io_uring|tokio)"
            )),
        }
    }
    if let Some(n) = parse_env_u64(
        &["XQUEUE_TCP_WORKERS", "TCP_WORKERS"],
        "XQUEUE_TCP_WORKERS",
        problems,
    ) {
        cfg.tcp_workers = Some((n as usize).clamp(1, 128));
    }
    if let Some(n) = parse_env_u64(&["SHUTDOWN_TIMEOUT_MS"], "SHUTDOWN_TIMEOUT_MS", problems) {
        cfg.shutdown_timeout_ms = n.max(500);
    }
    if let Some(d) = env_var_any(&["XQUEUE_STORAGE_DRIVER"]) {
        cfg.storage_driver = parse_driver(&d, problems);
    }
    if let Some(dp) = env_var_any(&["XQUEUE_DATA_PATH", "DATA_PATH", "SQLITE_PATH"]) {
        cfg.data_path = Some(PathBuf::from(dp));
    }
    if let Some(pg) = env_var_any(&["XQUEUE_POSTGRES_URL"]) {
        cfg.postgres_url = Some(pg);
    }
    if let Some(ns) = env_var_any(&["XQUEUE_POSTGRES_NAMESPACE"]) {
        cfg.postgres_namespace = ns;
    }
    if let Some(n) = parse_env_u64(
        &["XQUEUE_POSTGRES_POOL_SIZE"],
        "XQUEUE_POSTGRES_POOL_SIZE",
        problems,
    ) {
        cfg.postgres_pool_size = (n as usize).clamp(1, 256);
    }
    if let Some(bid) = env_var_any(&["XQUEUE_BROKER_ID"]) {
        cfg.broker_id = bid;
    }
    if let Some(lvl) = env_var_any(&["LOG_LEVEL"]) {
        cfg.log_level = lvl;
    }
    if let Some(fmt) = env_var_any(&["LOG_FORMAT"]) {
        cfg.log_format = fmt;
    }

    apply_env_tls(cfg, problems);
    apply_env_s3(cfg, problems);
    apply_env_cloud(cfg, problems);
}

fn apply_env_tls(cfg: &mut ServerConfig, problems: &mut Vec<String>) {
    let env_cert = env_var_any(&["TLS_CERT_FILE", "XQUEUE_TLS_CERT_FILE"]).map(PathBuf::from);
    let env_key = env_var_any(&["TLS_KEY_FILE", "XQUEUE_TLS_KEY_FILE"]).map(PathBuf::from);
    let env_ca = env_var_any(&["TLS_CA_FILE", "XQUEUE_TLS_CA_FILE"]).map(PathBuf::from);
    let env_pass = env_var_any(&["TLS_PASSPHRASE"]);
    if env_cert.is_some() || env_key.is_some() {
        match (env_cert, env_key) {
            (Some(cert_file), Some(key_file)) => {
                cfg.tls = Some(TlsConfig {
                    cert_file,
                    key_file,
                    ca_file: env_ca,
                    passphrase: env_pass,
                });
            }
            _ => problems.push("Both TLS_CERT_FILE and TLS_KEY_FILE must be set together".into()),
        }
    }
}
