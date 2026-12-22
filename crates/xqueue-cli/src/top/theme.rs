//! Color themes and tab titles for `xqueue top`.

use ratatui::style::Color;

pub(super) const TAB_TITLES: [&str; 8] = [
    "1:Queues",
    "2:Workers",
    "3:Crons",
    "4:DLQ",
    "5:Webhooks",
    "6:Activity",
    "7:Workflows",
    "8:Nodes",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TopTheme {
    Cyber,
    Tokyo,
    Amber,
    Mono,
}

impl TopTheme {
    pub fn from_name(s: &str) -> Self {
        match s.to_ascii_lowercase().as_str() {
            "tokyo" => Self::Tokyo,
            "amber" => Self::Amber,
            "mono" => Self::Mono,
            _ => Self::Cyber,
        }
    }

    pub fn next(self) -> Self {
        match self {
            Self::Cyber => Self::Tokyo,
            Self::Tokyo => Self::Amber,
            Self::Amber => Self::Mono,
            Self::Mono => Self::Cyber,
        }
    }

    pub(super) fn accent(self) -> Color {
        match self {
            Self::Cyber => Color::Cyan,
            Self::Tokyo => Color::Magenta,
            Self::Amber => Color::Yellow,
            Self::Mono => Color::White,
        }
    }

    pub(super) fn highlight(self) -> Color {
        match self {
            Self::Cyber => Color::LightGreen,
            Self::Tokyo => Color::LightBlue,
            Self::Amber => Color::LightYellow,
            Self::Mono => Color::Gray,
        }
    }
}
