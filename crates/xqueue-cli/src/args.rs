//! CLI argument definitions and connection/port resolution for `xqueue`.

use clap::{Parser, Subcommand};
use std::path::PathBuf;
use xqueue_client::ConnectionOptions;
use xqueue_server::config::BUNQUEUE_COMPAT_VERSION;

#[derive(Parser, Debug)]
#[command(
    name = "xqueue",
    version = BUNQUEUE_COMPAT_VERSION,
    about = "High-performance, low-RAM Rust job queue & workflow engine (100% bunqueue v2.10.2 wire-compatible)"
)]
pub struct Cli {
    /// Broker host (for client commands or server bind).
    #[arg(long, global = true)]
    pub host: Option<String>,
    /// TCP port (default 6789).
    #[arg(long, short = 'p', global = true)]
    pub port: Option<u16>,
    /// HTTP port (default 6790).
    #[arg(long, global = true)]
    pub http_port: Option<u16>,
    /// Auth token.
    #[arg(long, short = 't', global = true)]
    pub token: Option<String>,
    /// Unix socket path.
    #[arg(long, global = true)]
    pub socket: Option<PathBuf>,
    /// Output machine-readable JSON.
    #[arg(long, global = true)]
    pub json: bool,

    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Start the xqueue broker server (default when invoked without subcommand).
    Start {
        #[arg(long)]
        tcp_port: Option<u16>,
        #[arg(long)]
        data_path: Option<PathBuf>,
        #[arg(long)]
        storage_driver: Option<String>,
        #[arg(long)]
        postgres_url: Option<String>,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
        #[arg(long, short = 'c')]
        config: Option<PathBuf>,
    },
    /// Print version and compatibility info.
    Version,
    /// Probe HTTP /health and exit 0 (healthy) or 1 (unhealthy).
    Healthcheck,
    /// Run live terminal monitoring dashboard (`top`).
    Top {
        #[arg(long, default_value = "cyber")]
        theme: String,
        #[arg(long, default_value_t = 1000)]
        interval: u64,
        #[arg(long)]
        demo: bool,
        #[arg(long)]
        once: bool,
    },
    /// Run broker self-diagnostics (`doctor [--deep]`).
    Doctor {
        #[arg(long)]
        deep: bool,
    },
    /// Push a single job to a queue.
    Push {
        queue: String,
        #[arg(default_value = "{}")]
        data: String,
        #[arg(long, default_value = "default")]
        name: String,
        #[arg(long, default_value_t = 0.0)]
        priority: f64,
        #[arg(long, default_value_t = 0)]
        delay: i64,
        #[arg(long)]
        attempts: Option<u32>,
        #[arg(long)]
        job_id: Option<String>,
        #[arg(long)]
        durable: bool,
    },
    /// Pull one ready job from a queue.
    Pull {
        queue: String,
        #[arg(long, default_value_t = 0)]
        timeout: u64,
        #[arg(long)]
        owner: Option<String>,
    },
    /// Acknowledge a job.
    Ack {
        id: String,
        #[arg(long)]
        result: Option<String>,
        #[arg(long)]
        token: Option<String>,
    },
    /// Fail a job.
    Fail {
        id: String,
        #[arg(long)]
        error: Option<String>,
        #[arg(long)]
        token: Option<String>,
    },
    /// Job inspection and control commands.
    Job {
        action: String,
        id: String,
        #[arg(long)]
        value: Option<String>,
    },
    /// Queue management commands (`list`, `pause`, `resume`, `drain`, `obliterate`, `count`, `counts`, `jobs`, `clean`).
    Queue {
        action: String,
        queue: Option<String>,
        #[arg(long)]
        state: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Dead Letter Queue commands (`list`, `stats`, `retry`, `purge`).
    Dlq {
        action: String,
        queue: String,
        #[arg(long)]
        job_id: Option<String>,
    },
    /// Cron commands (`list`, `get`, `delete`, `add`).
    Cron {
        action: String,
        name: Option<String>,
        #[arg(long)]
        queue: Option<String>,
        #[arg(long)]
        schedule: Option<String>,
        #[arg(long)]
        every: Option<i64>,
    },
    /// Worker inspection commands (`list`).
    Worker {
        #[arg(default_value = "list")]
        action: String,
    },
    /// Webhook commands (`list`, `add`, `remove`).
    Webhook {
        action: String,
        #[arg(long)]
        url: Option<String>,
        #[arg(long)]
        id: Option<String>,
    },
    /// Rate-limit commands (`set`, `clear`).
    RateLimit {
        action: String,
        queue: String,
        #[arg(long)]
        limit: Option<u64>,
        #[arg(long)]
        duration: Option<i64>,
    },
    /// Concurrency commands (`set`, `clear`).
    Concurrency {
        action: String,
        queue: String,
        #[arg(long)]
        limit: Option<usize>,
    },
    /// Show global broker statistics.
    Stats,
    /// Show global broker metrics.
    Metrics,
    /// Query HTTP /health.
    Health,
    /// Ping broker over TCP v3.
    Ping,
    /// S3 Backup operations (`now`, `list`, `restore`, `status`).
    Backup {
        action: String,
        #[arg(long)]
        key: Option<String>,
        #[arg(long)]
        force: bool,
    },
}

pub fn resolve_client_opts(cli: &Cli) -> ConnectionOptions {
    let host = cli
        .host
        .clone()
        .or_else(|| std::env::var("XQUEUE_HOST").ok())
        .or_else(|| std::env::var("BUNQUEUE_HOST").ok())
        .unwrap_or_else(|| "127.0.0.1".into());
    let port = cli
        .port
        .or_else(|| {
            std::env::var("XQUEUE_TCP_PORT")
                .ok()
                .and_then(|s| s.parse().ok())
        })
        .or_else(|| std::env::var("TCP_PORT").ok().and_then(|s| s.parse().ok()))
        .unwrap_or(6789);
    let token = cli.token.clone().or_else(|| {
        std::env::var("XQUEUE_TOKEN")
            .or_else(|_| std::env::var("BUNQUEUE_TOKEN"))
            .or_else(|_| std::env::var("AUTH_TOKENS"))
            .ok()
            .and_then(|s| s.split(',').next().map(|t| t.trim().to_string()))
            .filter(|s| !s.is_empty())
    });
    ConnectionOptions {
        host,
        port,
        socket_path: cli.socket.clone(),
        token,
        auto_reconnect: false,
        ..Default::default()
    }
}

pub fn resolve_http_port(cli: &Cli) -> u16 {
    cli.http_port
        .or_else(|| {
            std::env::var("XQUEUE_HTTP_PORT")
                .ok()
                .and_then(|s| s.parse().ok())
        })
        .or_else(|| std::env::var("HTTP_PORT").ok().and_then(|s| s.parse().ok()))
        .unwrap_or(6790)
}
