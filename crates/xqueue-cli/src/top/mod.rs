//! Live `ratatui` `xqueue top` TUI Dashboard with all 8 tabs (`Queues`, `Workers`,
//! `Crons`, `DLQ`, `Webhooks`, `Activity`, `Workflows`, `Nodes`), 4 color themes
//! (`cyber`/`tokyo`/`amber`/`mono`), throughput sparkline, search `/`, command palette `:`,
//! `--demo`, `--once`, and `--json`.

mod input;
mod render;
mod snapshot;
mod theme;

pub use theme::TopTheme;

use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use input::{InputAction, poll_input};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use render::{TopUiState, draw_ui};
use snapshot::fetch_snapshot;
use std::io;
use std::time::{Duration, Instant};
use xqueue_client::{ClientTransport, ConnectionOptions};

#[derive(Debug, Clone)]
pub struct TopOptions {
    pub host: String,
    pub port: u16,
    pub token: Option<String>,
    pub socket: Option<std::path::PathBuf>,
    pub theme: TopTheme,
    pub interval_ms: u64,
    pub demo: bool,
    pub once: bool,
    pub json: bool,
}

pub async fn run_top(opts: TopOptions) -> i32 {
    let tr = if opts.demo {
        None
    } else {
        match ClientTransport::connect_tcp(ConnectionOptions {
            host: opts.host.clone(),
            port: opts.port,
            socket_path: opts.socket.clone(),
            token: opts.token.clone(),
            connect_timeout_ms: 3_000,
            command_timeout_ms: 3_000,
            auto_reconnect: true,
            ..Default::default()
        })
        .await
        {
            Ok(t) => Some(t),
            Err(e) => {
                eprintln!(
                    "xqueue top: failed to connect to {}:{}: {e}",
                    opts.host, opts.port
                );
                return 1;
            }
        }
    };

    if opts.json || opts.once {
        let snap = fetch_snapshot(tr.as_ref(), opts.demo).await;
        if opts.json {
            println!("{}", serde_json::to_string_pretty(&snap).unwrap_or_default());
        } else {
            println!(
                "xqueue top | waiting={} active={} delayed={} completed={} dlq={} | push={:.1}/s pull={:.1}/s | rss={}MB | queues={}",
                snap.waiting,
                snap.active,
                snap.delayed,
                snap.completed,
                snap.dlq,
                snap.push_per_sec,
                snap.pull_per_sec,
                snap.rss_mb,
                snap.queues.len()
            );
        }
        if let Some(t) = tr {
            t.close();
        }
        return 0;
    }

    if enable_raw_mode().is_err() {
        eprintln!("xqueue top: terminal raw mode unavailable (use --once or --json)");
        return 1;
    }
    let mut stdout = io::stdout();
    let _ = crossterm::execute!(stdout, EnterAlternateScreen);
    let backend = CrosstermBackend::new(stdout);
    let Ok(mut terminal) = Terminal::new(backend) else {
        let _ = disable_raw_mode();
        return 1;
    };

    let mut ui = TopUiState::new(opts.theme);
    let mut last_tick = Instant::now() - Duration::from_secs(10);
    let mut snap = fetch_snapshot(tr.as_ref(), opts.demo).await;
    let tick_dur = Duration::from_millis(opts.interval_ms.max(250));

    loop {
        if last_tick.elapsed() >= tick_dur {
            snap = fetch_snapshot(tr.as_ref(), opts.demo).await;
            ui.record_throughput(snap.push_per_sec.round() as u64);
            last_tick = Instant::now();
        }

        let _ = terminal.draw(|f| draw_ui(f, &opts, &snap, &ui));

        match poll_input(&mut ui) {
            InputAction::Quit => break,
            InputAction::Refresh => last_tick = Instant::now() - Duration::from_secs(10),
            InputAction::Continue => {}
        }
    }

    let _ = disable_raw_mode();
    let _ = crossterm::execute!(terminal.backend_mut(), LeaveAlternateScreen);
    let _ = terminal.show_cursor();
    if let Some(t) = tr {
        t.close();
    }
    0
}
