//! Layered configuration resolution (`CLI > config file > env > defaults`) and validation.

use super::env::{apply_env_config, parse_driver};
use super::file::apply_file_config;
use super::types::{CliConfigOverrides, ServerConfig, StorageDriverChoice, TlsConfig};
use xqueue_core::error::ConfigError;

impl ServerConfig {
    /// Resolve configuration using precedence: CLI overrides > config file > environment > defaults.
    pub fn resolve(cli: CliConfigOverrides) -> Result<Self, ConfigError> {
        let mut cfg = Self::default();
        let mut problems = Vec::new();

        // 1. Environment variables (lowest non-default layer)
        apply_env_config(&mut cfg, &mut problems);

        // 2. Config file layer (overrides env)
        if let Some(ref fpath) = cli.config_file {
            apply_file_config(&mut cfg, fpath, &mut problems);
        }

        // 3. CLI overrides (highest priority)
        if let Some(v) = cli.host { cfg.host = v; }
        if let Some(v) = cli.tcp_port { cfg.tcp_port = v; }
        if let Some(v) = cli.http_port { cfg.http_port = v; }
        if let Some(v) = cli.tcp_socket_path { cfg.tcp_socket_path = Some(v); }
        if let Some(v) = cli.http_socket_path { cfg.http_socket_path = Some(v); }
        if let Some(v) = cli.data_path { cfg.data_path = Some(v); }
        if let Some(v) = cli.storage_driver {
            cfg.storage_driver = parse_driver(&v, &mut problems);
        }
        if let Some(v) = cli.postgres_url { cfg.postgres_url = Some(v); }
        if let Some(v) = cli.auth_tokens { cfg.auth_tokens = v; }
        if cli.tls_cert_file.is_some() || cli.tls_key_file.is_some() {
            match (cli.tls_cert_file, cli.tls_key_file) {
                (Some(cert_file), Some(key_file)) => {
                    cfg.tls = Some(TlsConfig {
                        cert_file,
                        key_file,
                        ca_file: cfg.tls.as_ref().and_then(|t| t.ca_file.clone()),
                        passphrase: cfg.tls.as_ref().and_then(|t| t.passphrase.clone()),
                    });
                }
                _ => problems.push("Both --tls-cert and --tls-key must be specified together".into()),
            }
        }

        // Cross-field validation
        if cfg.storage_driver == StorageDriverChoice::Postgres && cfg.postgres_url.is_none() {
            problems.push(
                "BUNQUEUE_POSTGRES_URL is required when storage driver is 'postgres'".into(),
            );
        }
        if cfg.tcp_socket_path.is_none()
            && cfg.http_socket_path.is_none()
            && cfg.tcp_port != 0
            && cfg.http_port != 0
            && cfg.tcp_port == cfg.http_port
        {
            problems.push(format!(
                "TCP_PORT and HTTP_PORT cannot be identical ({})",
                cfg.tcp_port
            ));
        }

        if !problems.is_empty() {
            return Err(ConfigError { problems });
        }
        Ok(cfg)
    }
}
