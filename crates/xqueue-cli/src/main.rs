//! `xqueue` unified CLI + broker server binary with `mimalloc` global allocator.
//!
//! Supports:
//! - Bare `xqueue` / `xqueue start` (with `SIGINT`/`SIGTERM` graceful active-job drain + `SIGHUP` TLS reload)
//! - All network CLI verbs (`push`, `pull`, `ack`, `fail`, `job`, `queue`, `rate-limit`, `concurrency`,
//!   `dlq`, `cron`, `worker`, `webhook`, `stats`, `metrics`, `health`, `ping`)
//! - Local verbs (`version`, `healthcheck`, `backup`, `doctor [--deep]`, `top`, `mcp`)

#[cfg(not(feature = "prof-alloc"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "prof-alloc")]
mod prof_alloc;
#[cfg(feature = "prof-alloc")]
#[global_allocator]
static GLOBAL: prof_alloc::CountingMiMalloc = prof_alloc::CountingMiMalloc;

unsafe extern "C" {
    fn mi_collect(force: bool);
}

fn mimalloc_gc_hook(force: bool) {
    unsafe { mi_collect(force) };
}

mod admin_cmds;
mod args;
mod backup_cmd;
mod client_cmds;
mod doctor;
mod server_cmd;
mod top;

use args::{Cli, Commands, resolve_client_opts, resolve_http_port};
use clap::Parser;
use client_cmds::{PushParams, send_cli_cmd};
use xqueue_server::config::CliConfigOverrides;

fn main() {
    xqueue_core::set_allocator_gc_hook(mimalloc_gc_hook);
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2);
    let workers = std::env::var("TOKIO_WORKER_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or_else(|| cpus.clamp(2, 8));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let code = rt.block_on(async_main());
    #[cfg(feature = "prof-alloc")]
    prof_alloc::maybe_dump_report();
    std::process::exit(code);
}

async fn async_main() -> i32 {
    let cli = Cli::parse();
    match cli.command {
        None => {
            server_cmd::run_broker_server(CliConfigOverrides {
                host: cli.host.clone(),
                tcp_port: cli.port,
                http_port: cli.http_port,
                auth_tokens: cli.token.clone().map(|t| vec![t]),
                tcp_socket_path: cli.socket.clone(),
                ..Default::default()
            })
            .await
        }
        Some(Commands::Start {
            tcp_port,
            data_path,
            storage_driver,
            postgres_url,
            tls_cert,
            tls_key,
            config,
        }) => {
            server_cmd::run_broker_server(CliConfigOverrides {
                host: cli.host.clone(),
                tcp_port: tcp_port.or(cli.port),
                http_port: cli.http_port,
                data_path,
                storage_driver,
                postgres_url,
                auth_tokens: cli.token.clone().map(|t| vec![t]),
                tcp_socket_path: cli.socket.clone(),
                tls_cert_file: tls_cert,
                tls_key_file: tls_key,
                config_file: config,
                ..Default::default()
            })
            .await
        }
        Some(Commands::Version) => {
            if cli.json {
                println!(
                    "{}",
                    serde_json::json!({
                        "name": "xqueue",
                        "version": env!("CARGO_PKG_VERSION"),
                        "protocolVersion": 3
                    })
                );
            } else {
                println!("xqueue {} (protocol v3)", env!("CARGO_PKG_VERSION"));
            }
            0
        }
        Some(Commands::Healthcheck) | Some(Commands::Health) => {
            client_cmds::run_healthcheck(&cli).await
        }
        Some(Commands::Top {
            ref theme,
            interval,
            demo,
            once,
        }) => {
            let co = resolve_client_opts(&cli);
            top::run_top(top::TopOptions {
                host: co.host,
                port: co.port,
                token: co.token,
                socket: co.socket_path,
                theme: top::TopTheme::from_name(theme),
                interval_ms: interval,
                demo,
                once,
                json: cli.json,
            })
            .await
        }
        Some(Commands::Doctor { deep }) => {
            let co = resolve_client_opts(&cli);
            doctor::run_doctor(doctor::DoctorOptions {
                host: co.host,
                tcp_port: co.port,
                http_port: resolve_http_port(&cli),
                token: co.token,
                socket: co.socket_path,
                deep,
                json: cli.json,
            })
            .await
        }
        Some(Commands::Push {
            ref queue,
            ref data,
            ref name,
            priority,
            delay,
            attempts,
            ref job_id,
            durable,
        }) => {
            client_cmds::run_push(
                &cli,
                PushParams {
                    queue,
                    data,
                    name,
                    priority,
                    delay,
                    attempts,
                    job_id: job_id.as_deref(),
                    durable,
                },
            )
            .await
        }
        Some(Commands::Pull {
            ref queue,
            timeout,
            ref owner,
        }) => client_cmds::run_pull(&cli, queue, timeout, owner.as_deref()).await,
        Some(Commands::Ack {
            ref id,
            ref result,
            ref token,
        }) => client_cmds::run_ack(&cli, id, result.as_deref(), token.as_deref()).await,
        Some(Commands::Fail {
            ref id,
            ref error,
            ref token,
        }) => client_cmds::run_fail(&cli, id, error.as_deref(), token.as_deref()).await,
        Some(Commands::Job {
            ref action,
            ref id,
            ref value,
        }) => client_cmds::run_job(&cli, action, id, value.as_deref()).await,
        Some(Commands::Queue {
            ref action,
            ref queue,
            ref state,
            limit,
        }) => {
            admin_cmds::run_queue(&cli, action, queue.as_deref(), state.as_deref(), limit).await
        }
        Some(Commands::Dlq {
            ref action,
            ref queue,
            ref job_id,
        }) => admin_cmds::run_dlq(&cli, action, queue, job_id.as_deref()).await,
        Some(Commands::Cron {
            ref action,
            ref name,
            ref queue,
            ref schedule,
            every,
        }) => {
            admin_cmds::run_cron(
                &cli,
                action,
                name.as_deref(),
                queue.as_deref(),
                schedule.as_deref(),
                every,
            )
            .await
        }
        Some(Commands::Worker { ref action }) => admin_cmds::run_worker(&cli, action).await,
        Some(Commands::Webhook {
            ref action,
            ref url,
            ref id,
        }) => admin_cmds::run_webhook(&cli, action, url.as_deref(), id.as_deref()).await,
        Some(Commands::RateLimit {
            ref action,
            ref queue,
            limit,
            duration,
        }) => admin_cmds::run_rate_limit(&cli, action, queue, limit, duration).await,
        Some(Commands::Concurrency {
            ref action,
            ref queue,
            limit,
        }) => admin_cmds::run_concurrency(&cli, action, queue, limit).await,
        Some(Commands::Stats) => send_cli_cmd(&cli, serde_json::json!({ "cmd": "Stats" })).await,
        Some(Commands::Metrics) => {
            send_cli_cmd(&cli, serde_json::json!({ "cmd": "Metrics" })).await
        }
        Some(Commands::Ping) => send_cli_cmd(&cli, serde_json::json!({ "cmd": "Ping" })).await,
        Some(Commands::Backup {
            ref action,
            ref key,
            force,
        }) => backup_cmd::run_backup(action, key.as_deref(), force).await,
    }
}
