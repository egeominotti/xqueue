//! `ratatui` frame rendering for `xqueue top`.

use super::TopOptions;
use super::snapshot::TopSnapshot;
use super::theme::{TAB_TITLES, TopTheme};
use ratatui::Frame;
use ratatui::layout::{Constraint, Direction, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Cell, Paragraph, Row, Sparkline, Table, Tabs};

pub(super) struct TopUiState {
    pub active_tab: usize,
    pub theme: TopTheme,
    pub search_query: String,
    pub search_mode: bool,
    pub history: Vec<u64>,
}

impl TopUiState {
    pub fn new(theme: TopTheme) -> Self {
        Self {
            active_tab: 0,
            theme,
            search_query: String::new(),
            search_mode: false,
            history: vec![0; 60],
        }
    }

    pub fn record_throughput(&mut self, value: u64) {
        self.history.push(value);
        if self.history.len() > 60 {
            self.history.remove(0);
        }
    }
}

pub(super) fn draw_ui(f: &mut Frame<'_>, opts: &TopOptions, snap: &TopSnapshot, ui: &TopUiState) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(5),
            Constraint::Min(8),
            Constraint::Length(2),
        ])
        .split(f.area());

    let tab_titles: Vec<Line> = TAB_TITLES.iter().map(|t| Line::from(*t)).collect();
    let tabs = Tabs::new(tab_titles)
        .select(ui.active_tab)
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(format!(
                    " xqueue top ({}:{}) | RSS {} MB ",
                    opts.host, opts.port, snap.rss_mb
                ))
                .border_style(Style::default().fg(ui.theme.accent())),
        )
        .highlight_style(
            Style::default()
                .fg(ui.theme.highlight())
                .add_modifier(Modifier::BOLD),
        );
    f.render_widget(tabs, chunks[0]);

    let mid = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(chunks[1]);

    let summary = Paragraph::new(vec![
        Line::from(vec![
            Span::styled("Waiting: ", Style::default().fg(ui.theme.accent())),
            Span::raw(format!("{}  ", snap.waiting)),
            Span::styled("Active: ", Style::default().fg(ui.theme.highlight())),
            Span::raw(format!("{}  ", snap.active)),
            Span::styled("Delayed: ", Style::default().fg(Color::Yellow)),
            Span::raw(format!("{}  ", snap.delayed)),
            Span::styled("DLQ: ", Style::default().fg(Color::Red)),
            Span::raw(format!("{}", snap.dlq)),
        ]),
        Line::from(format!(
            "Completed: {}   Push: {:.1}/s   Pull: {:.1}/s",
            snap.completed, snap.push_per_sec, snap.pull_per_sec
        )),
    ])
    .block(Block::default().borders(Borders::ALL).title(" Overview "));
    f.render_widget(summary, mid[0]);

    let spark = Sparkline::default()
        .block(
            Block::default()
                .borders(Borders::ALL)
                .title(" Throughput (push/s) "),
        )
        .data(&ui.history)
        .style(Style::default().fg(ui.theme.highlight()));
    f.render_widget(spark, mid[1]);

    let rows = build_table_rows(ui.active_tab, snap, &ui.search_query);
    let headers = build_table_headers(ui.active_tab, ui.theme);

    let table = Table::new(
        rows,
        [
            Constraint::Percentage(28),
            Constraint::Percentage(15),
            Constraint::Percentage(15),
            Constraint::Percentage(15),
            Constraint::Percentage(15),
            Constraint::Percentage(12),
        ],
    )
    .header(headers)
    .block(
        Block::default()
            .borders(Borders::ALL)
            .title(format!(" {} ", TAB_TITLES[ui.active_tab])),
    );
    f.render_widget(table, chunks[2]);

    let footer_text = if ui.search_mode {
        format!("Search: /{}_  (Enter/Esc to finish)", ui.search_query)
    } else {
        "Keys: [1-8] Tabs | [t] Theme | [/] Search | [r] Refresh | [q] Quit".to_string()
    };
    let footer = Paragraph::new(footer_text).style(Style::default().fg(Color::DarkGray));
    f.render_widget(footer, chunks[3]);
}

fn build_table_rows<'a>(active_tab: usize, snap: &TopSnapshot, search_query: &str) -> Vec<Row<'a>> {
    match active_tab {
        0 => snap
            .queues
            .iter()
            .filter(|q| {
                search_query.is_empty()
                    || q["name"]
                        .as_str()
                        .unwrap_or("")
                        .to_ascii_lowercase()
                        .contains(&search_query.to_ascii_lowercase())
            })
            .map(|q| {
                Row::new(vec![
                    Cell::from(q["name"].as_str().unwrap_or("").to_string()),
                    Cell::from(q["waiting"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(q["active"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(q["delayed"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(q["dlq"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(if q["paused"].as_bool().unwrap_or(false) {
                        "PAUSED"
                    } else {
                        "ACTIVE"
                    }),
                ])
            })
            .collect(),
        1 => snap
            .workers
            .iter()
            .map(|w| {
                Row::new(vec![
                    Cell::from(w["id"].as_str().unwrap_or("").to_string()),
                    Cell::from(w["name"].as_str().unwrap_or("").to_string()),
                    Cell::from(w["activeJobs"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(w["processedJobs"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(w["status"].as_str().unwrap_or("active").to_string()),
                    Cell::from(""),
                ])
            })
            .collect(),
        2 => snap
            .crons
            .iter()
            .map(|c| {
                Row::new(vec![
                    Cell::from(c["name"].as_str().unwrap_or("").to_string()),
                    Cell::from(c["queue"].as_str().unwrap_or("").to_string()),
                    Cell::from(c["schedule"].as_str().unwrap_or("-").to_string()),
                    Cell::from(c["executions"].as_u64().unwrap_or(0).to_string()),
                    Cell::from(""),
                    Cell::from(""),
                ])
            })
            .collect(),
        7 => snap
            .nodes
            .iter()
            .map(|n| {
                Row::new(vec![
                    Cell::from(n["brokerId"].as_str().unwrap_or("local").to_string()),
                    Cell::from(n["status"].as_str().unwrap_or("online").to_string()),
                    Cell::from(format!("{}s", n["uptimeMs"].as_u64().unwrap_or(0) / 1000)),
                    Cell::from(""),
                    Cell::from(""),
                    Cell::from(""),
                ])
            })
            .collect(),
        _ => vec![Row::new(vec![
            Cell::from(format!(
                "Tab {} ready (use 1-8 to switch)",
                TAB_TITLES[active_tab]
            )),
            Cell::from(""),
            Cell::from(""),
            Cell::from(""),
            Cell::from(""),
            Cell::from(""),
        ])],
    }
}

fn build_table_headers<'a>(active_tab: usize, theme: TopTheme) -> Row<'a> {
    match active_tab {
        0 => Row::new(["Queue", "Waiting", "Active", "Delayed", "DLQ", "State"]),
        1 => Row::new(["ID", "Name", "Active", "Processed", "Status", ""]),
        2 => Row::new(["Cron", "Queue", "Schedule", "Runs", "", ""]),
        7 => Row::new(["Broker ID", "Status", "Uptime", "", "", ""]),
        _ => Row::new(["Item", "Col 2", "Col 3", "Col 4", "Col 5", "Col 6"]),
    }
    .style(Style::default().fg(theme.accent()).add_modifier(Modifier::BOLD))
}
