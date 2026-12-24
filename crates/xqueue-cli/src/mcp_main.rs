//! Standalone `xqueue-mcp` binary with `mimalloc`, stdio & Streamable HTTP transports,
//! and `--doctor [--json]` diagnostics.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use clap::Parser;
use std::sync::Arc;
use tracing_subscriber::filter::{LevelFilter, Targets};
use tracing_subscriber::prelude::*;
use xqueue_client::{ClientTransport, ConnectionOptions};
use xqueue_mcp::{
    McpConfig, McpContext, McpTransport, run_mcp_doctor, run_stdio_server, start_http_mcp_server,
};

#[derive(Parser, Debug)]
#[command(name = "xqueue-mcp", version = env!("CARGO_PKG_VERSION"), about = "Native Rust MCP server for xqueue")]
struct Args {
    /// Transport mode (`stdio` or `http`).
    #[arg(long)]
    transport: Option<String>,
    /// Bind host for Streamable HTTP mode.
    #[arg(long)]
    host: Option<String>,
    /// Bind port for Streamable HTTP mode.
    #[arg(long)]
    port: Option<u16>,
    /// Endpoint path for Streamable HTTP mode.
    #[arg(long)]
    path: Option<String>,
    /// Run diagnostics and exit.
    #[arg(long)]
    doctor: bool,
    /// Output JSON for `--doctor`.
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    // Strictly send logs to stderr so stdout stays 100% pure JSON-RPC in stdio mode!
    let filter: Targets = std::env::var("RUST_LOG")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| Targets::new().with_default(LevelFilter::WARN));
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_writer(std::io::stderr))
        .try_init();

    let mut cfg = match McpConfig::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("xqueue-mcp config error: {e}");
            std::process::exit(2);
        }
    };
    if let Some(t) = args.transport {
        match t.trim().to_ascii_lowercase().as_str() {
            "stdio" => cfg.transport = McpTransport::Stdio,
            "http" => cfg.transport = McpTransport::Http,
            other => {
                eprintln!("xqueue-mcp error: invalid --transport '{other}' (expected stdio|http)");
                std::process::exit(2);
            }
        }
    }
    if let Some(h) = args.host {
        let trimmed = h.trim();
        cfg.host = trimmed
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(trimmed)
            .to_string();
    }
    if let Some(p) = args.port {
        cfg.port = p;
    }
    if let Some(path) = args.path {
        let trimmed = path.trim();
        let with_slash = if trimmed.starts_with('/') {
            trimmed.to_string()
        } else {
            format!("/{trimmed}")
        };
        let normalized = with_slash.trim_end_matches('/');
        cfg.path = if normalized.is_empty() { "/".to_string() } else { normalized.to_string() };
    }

    if args.doctor {
        let report = run_mcp_doctor(&cfg).await;
        if args.json {
            println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
        } else {
            eprintln!(
                "xqueue-mcp doctor: {}",
                if report["ok"].as_bool().unwrap_or(false) { "OK" } else { "FAILED" }
            );
            println!("{}", serde_json::to_string_pretty(&report).unwrap_or_default());
        }
        std::process::exit(if report["ok"].as_bool().unwrap_or(false) { 0 } else { 1 });
    }

    if let Err(e) = cfg.validate() {
        eprintln!("xqueue-mcp error: {e}");
        std::process::exit(2);
    }

    let tr = match ClientTransport::connect_tcp(ConnectionOptions {
        host: cfg.broker_host.clone(),
        port: cfg.broker_port,
        socket_path: cfg.broker_socket.clone(),
        token: cfg.broker_token.clone(),
        ..Default::default()
    })
    .await
    {
        Ok(t) => t,
        Err(e) => {
            eprintln!("xqueue-mcp failed to connect to broker: {e}");
            std::process::exit(1);
        }
    };

    let ctx = match McpContext::new(cfg.clone(), tr) {
        Ok(c) => Arc::new(c),
        Err(e) => {
            eprintln!("xqueue-mcp init failed: {e}");
            std::process::exit(1);
        }
    };

    match cfg.transport {
        McpTransport::Stdio => {
            if let Err(e) = run_stdio_server(ctx).await {
                eprintln!("xqueue-mcp stdio error: {e}");
                std::process::exit(1);
            }
        }
        McpTransport::Http => {
            let handle = match start_http_mcp_server(ctx).await {
                Ok(h) => h,
                Err(e) => {
                    eprintln!("xqueue-mcp HTTP bind error: {e}");
                    std::process::exit(1);
                }
            };
            eprintln!(
                "xqueue-mcp listening on http://{}{}",
                handle.local_addr, cfg.path
            );
            wait_for_shutdown_signal().await;
            handle.stop();
        }
    }
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
