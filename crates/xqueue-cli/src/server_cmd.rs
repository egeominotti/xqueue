//! Broker server boot, tracing setup, and OS signal handling (`SIGINT`/`SIGTERM`/`SIGHUP`).

use xqueue_server::boot_server;
use xqueue_server::config::{CliConfigOverrides, ServerConfig};

pub async fn run_broker_server(overrides: CliConfigOverrides) -> i32 {
    let cfg = match ServerConfig::resolve(overrides) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("{e}");
            return 2;
        }
    };

    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&cfg.log_level));
    if cfg.log_format.eq_ignore_ascii_case("json") {
        let _ = tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    }

    let handle = match boot_server(cfg, true).await {
        Ok(h) => h,
        Err(e) => {
            eprintln!("Failed to start xqueue: {e}");
            return 1;
        }
    };

    // Wait for SIGINT / SIGTERM while honoring SIGHUP for zero-downtime TLS cert hot-reload!
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
        let mut sighup = signal(SignalKind::hangup()).expect("SIGHUP handler");
        loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => break,
                _ = sigterm.recv() => break,
                _ = sighup.recv() => {
                    match handle.reload_tls() {
                        Ok(()) => tracing::info!("TLS certificate reloaded on SIGHUP"),
                        Err(e) => tracing::error!(error = %e, "SIGHUP TLS reload failed; keeping active certs"),
                    }
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }

    if let Err(e) = handle.shutdown().await {
        eprintln!("Shutdown warning: {e}");
    }
    0
}
