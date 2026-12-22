//! TOML and JSON configuration file loader (including `[cloud]` section).

use super::env::parse_driver;
use super::types::{CloudConfig, ServerConfig, TlsConfig};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCloudFileConfig {
    url: Option<String>,
    api_key: Option<String>,
    signing_secret: Option<String>,
    instance_id: Option<String>,
    instance_name: Option<String>,
    interval_ms: Option<u64>,
    include_job_data: Option<bool>,
    redact_fields: Option<Vec<String>>,
    event_filter: Option<Vec<String>>,
    remote_commands: Option<bool>,
    use_web_socket: Option<bool>,
    use_http: Option<bool>,
    buffer_size: Option<usize>,
    circuit_breaker_threshold: Option<u32>,
    circuit_breaker_reset_ms: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawFileConfig {
    host: Option<String>,
    tcp_port: Option<u16>,
    http_port: Option<u16>,
    tcp_socket_path: Option<String>,
    http_socket_path: Option<String>,
    auth_tokens: Option<Vec<String>>,
    cors_origins: Option<Vec<String>>,
    data_path: Option<String>,
    storage_driver: Option<String>,
    postgres_url: Option<String>,
    postgres_namespace: Option<String>,
    broker_id: Option<String>,
    tls_cert_file: Option<String>,
    tls_key_file: Option<String>,
    tls_ca_file: Option<String>,
    require_auth_for_metrics: Option<bool>,
    metrics_max_queues: Option<usize>,
    trust_proxy: Option<bool>,
    trust_proxy_hops: Option<usize>,
    rate_limit_max_requests: Option<u32>,
    rate_limit_window_ms: Option<u64>,
    tcp_max_connections: Option<usize>,
    tcp_auth_timeout_ms: Option<u64>,
    shutdown_timeout_ms: Option<u64>,
    log_level: Option<String>,
    log_format: Option<String>,
    cloud: Option<RawCloudFileConfig>,
}

fn load_file_config(path: &Path, problems: &mut Vec<String>) -> RawFileConfig {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            if path.extension().and_then(|e| e.to_str()) == Some("json") {
                serde_json::from_str(&text).unwrap_or_else(|e| {
                    problems.push(format!("Invalid JSON config file {}: {e}", path.display()));
                    RawFileConfig::default()
                })
            } else {
                toml::from_str(&text).unwrap_or_else(|e| {
                    problems.push(format!("Invalid TOML config file {}: {e}", path.display()));
                    RawFileConfig::default()
                })
            }
        }
        Err(e) => {
            problems.push(format!("Failed to read config file {}: {e}", path.display()));
            RawFileConfig::default()
        }
    }
}

pub(super) fn apply_file_config(cfg: &mut ServerConfig, path: &Path, problems: &mut Vec<String>) {
    let f = load_file_config(path, problems);
    if let Some(v) = f.host { cfg.host = v; }
    if let Some(v) = f.tcp_port { cfg.tcp_port = v; }
    if let Some(v) = f.http_port { cfg.http_port = v; }
    if let Some(v) = f.tcp_socket_path { cfg.tcp_socket_path = Some(PathBuf::from(v)); }
    if let Some(v) = f.http_socket_path { cfg.http_socket_path = Some(PathBuf::from(v)); }
    if let Some(v) = f.auth_tokens { cfg.auth_tokens = v; }
    if let Some(v) = f.cors_origins { cfg.cors_origins = Some(v); }
    if let Some(v) = f.data_path { cfg.data_path = Some(PathBuf::from(v)); }
    if let Some(v) = f.storage_driver { cfg.storage_driver = parse_driver(&v, problems); }
    if let Some(v) = f.postgres_url { cfg.postgres_url = Some(v); }
    if let Some(v) = f.postgres_namespace { cfg.postgres_namespace = v; }
    if let Some(v) = f.broker_id { cfg.broker_id = v; }
    if let (Some(c), Some(k)) = (f.tls_cert_file, f.tls_key_file) {
        cfg.tls = Some(TlsConfig {
            cert_file: PathBuf::from(c),
            key_file: PathBuf::from(k),
            ca_file: f.tls_ca_file.map(PathBuf::from),
            passphrase: None,
        });
    }
    if let Some(v) = f.require_auth_for_metrics { cfg.require_auth_for_metrics = v; }
    if let Some(v) = f.metrics_max_queues { cfg.metrics_max_queues = v; }
    if let Some(v) = f.trust_proxy { cfg.trust_proxy = v; }
    if let Some(v) = f.trust_proxy_hops { cfg.trust_proxy_hops = v.max(1); }
    if let Some(v) = f.rate_limit_max_requests { cfg.rate_limit_max_requests = v.max(1); }
    if let Some(v) = f.rate_limit_window_ms { cfg.rate_limit_window_ms = v; }
    if let Some(v) = f.tcp_max_connections { cfg.tcp_max_connections = v.max(1); }
    if let Some(v) = f.tcp_auth_timeout_ms { cfg.tcp_auth_timeout_ms = v.max(100); }
    if let Some(v) = f.shutdown_timeout_ms { cfg.shutdown_timeout_ms = v.max(500); }
    if let Some(v) = f.log_level { cfg.log_level = v; }
    if let Some(v) = f.log_format { cfg.log_format = v; }

    if let Some(fc) = f.cloud {
        apply_file_cloud(cfg, fc);
    }
}

fn apply_file_cloud(cfg: &mut ServerConfig, fc: RawCloudFileConfig) {
    let mut base = cfg.cloud.take().unwrap_or_else(|| CloudConfig {
        instance_id: cfg.broker_id.clone(),
        instance_name: cfg.broker_id.clone(),
        ..CloudConfig::default()
    });
    if let Some(v) = fc.url { base.url = v.trim().trim_end_matches('/').to_string(); }
    if let Some(v) = fc.api_key { base.api_key = v.trim().to_string(); }
    if let Some(v) = fc.signing_secret {
        let t = v.trim();
        base.signing_secret = if t.is_empty() { None } else { Some(t.to_string()) };
    }
    if let Some(v) = fc.instance_id {
        let t = v.trim();
        if !t.is_empty() {
            base.instance_id = t.to_string();
            if base.instance_name.is_empty() || base.instance_name == cfg.broker_id {
                base.instance_name = t.to_string();
            }
        }
    }
    if let Some(v) = fc.instance_name { base.instance_name = v.trim().to_string(); }
    if let Some(v) = fc.interval_ms { base.base_interval_ms = v.max(1_000); }
    if let Some(v) = fc.include_job_data { base.include_job_data = v; }
    if let Some(v) = fc.redact_fields { base.redact_fields = v; }
    if let Some(v) = fc.event_filter { base.event_filter = v; }
    if let Some(v) = fc.remote_commands { base.enable_commands = v; }
    if let Some(v) = fc.use_web_socket { base.use_websocket = v; }
    if let Some(v) = fc.use_http { base.use_http = v; }
    if let Some(v) = fc.buffer_size { base.buffer_size = v.max(1); }
    if let Some(v) = fc.circuit_breaker_threshold { base.circuit_breaker_threshold = v.max(1); }
    if let Some(v) = fc.circuit_breaker_reset_ms { base.circuit_breaker_reset_ms = v.max(1); }

    if !base.url.is_empty() && !base.api_key.is_empty() {
        cfg.cloud = Some(base);
    }
}
