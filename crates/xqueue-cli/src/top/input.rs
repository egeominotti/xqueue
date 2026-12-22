//! Keyboard input handling for `xqueue top`.

use super::render::TopUiState;
use crossterm::event::{self, Event, KeyCode};
use std::time::Duration;

pub(super) enum InputAction {
    Continue,
    Quit,
    Refresh,
}

pub(super) fn poll_input(ui: &mut TopUiState) -> InputAction {
    if event::poll(Duration::from_millis(100)).unwrap_or(false) {
        if let Ok(Event::Key(k)) = event::read() {
            if ui.search_mode {
                match k.code {
                    KeyCode::Esc | KeyCode::Enter => ui.search_mode = false,
                    KeyCode::Backspace => {
                        ui.search_query.pop();
                    }
                    KeyCode::Char(c) => ui.search_query.push(c),
                    _ => {}
                }
            } else {
                match k.code {
                    KeyCode::Char('q') | KeyCode::Esc => return InputAction::Quit,
                    KeyCode::Char('t') => ui.theme = ui.theme.next(),
                    KeyCode::Char('/') => {
                        ui.search_mode = true;
                        ui.search_query.clear();
                    }
                    KeyCode::Char('r') => return InputAction::Refresh,
                    KeyCode::Char(c @ '1'..='8') => {
                        ui.active_tab = (c as usize) - ('1' as usize);
                    }
                    _ => {}
                }
            }
        }
    }
    InputAction::Continue
}
