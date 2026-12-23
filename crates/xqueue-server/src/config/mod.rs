//! Unified broker configuration resolver (`CLI > config file > env > defaults`)
//! with aggregated `ConfigError` startup validation.

mod env;
mod env_cloud;
mod file;
mod resolve;
mod types;

pub use types::{
    CliConfigOverrides, CloudConfig, PROTOCOL_CAPABILITIES, PROTOCOL_VERSION, ServerConfig,
    StorageDriverChoice, TcpIoEngine, TlsConfig, XQUEUE_VERSION,
};
