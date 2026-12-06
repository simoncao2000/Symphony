//! One restrained palette plus the small text formatters the dashboard uses.

use std::path::Path;

use ratatui::style::{Color, Modifier, Style};
use symphony_core::JournalState;

/// Grey for chrome, yellow for numbers, cyan for identifiers and paths, and state colours
/// only on dots and badges. With `NO_COLOR` every style keeps its modifiers but drops colour.
#[derive(Clone, Copy)]
pub(super) struct Theme {
    color: bool,
}

impl Theme {
    pub(super) fn new(no_color: bool) -> Self {
        Self { color: !no_color }
    }

    fn fg(self, color: Color) -> Style {
        if self.color {
            Style::new().fg(color)
        } else {
            Style::new()
        }
    }

    /// Labels, rules and separators.
    pub(super) fn dim(self) -> Style {
        if self.color {
            Style::new().fg(Color::DarkGray)
        } else {
            Style::new().add_modifier(Modifier::DIM)
        }
    }

    pub(super) fn bold(self) -> Style {
        Style::new().add_modifier(Modifier::BOLD)
    }

    pub(super) fn number(self) -> Style {
        self.fg(Color::Yellow)
    }

    pub(super) fn id(self) -> Style {
        self.fg(Color::Cyan)
    }

    pub(super) fn good(self) -> Style {
        self.fg(Color::Green)
    }

    pub(super) fn error(self) -> Style {
        self.fg(Color::Red)
    }

    pub(super) fn warning(self) -> Style {
        self.fg(Color::Yellow)
    }

    pub(super) fn selected(self) -> Style {
        if self.color {
            Style::new().bg(Color::Indexed(236))
        } else {
            Style::new().add_modifier(Modifier::REVERSED)
        }
    }

    /// The state dot in the task table.
    pub(super) fn dot(self, state: JournalState) -> Style {
        match state_color(state) {
            Some(color) => self.fg(color),
            None if is_finished(state) => self.dim(),
            None => Style::new(),
        }
    }

    /// A filled badge for the detail card.
    pub(super) fn badge(self, state: JournalState) -> Style {
        let bold = Style::new().add_modifier(Modifier::BOLD);
        match state_color(state) {
            Some(color) if self.color => bold.fg(Color::Black).bg(color),
            _ if is_finished(state) && self.color => bold.fg(Color::Black).bg(Color::DarkGray),
            _ => bold.add_modifier(Modifier::REVERSED),
        }
    }
}

fn is_finished(state: JournalState) -> bool {
    matches!(state, JournalState::Done | JournalState::Canceled)
}

fn state_color(state: JournalState) -> Option<Color> {
    match state {
        JournalState::Preparing
        | JournalState::Running
        | JournalState::Verifying
        | JournalState::Canceling
        | JournalState::Recovering => Some(Color::Green),
        JournalState::RetryWait | JournalState::AwaitingHuman | JournalState::HumanReview => {
            Some(Color::Yellow)
        }
        JournalState::Blocked | JournalState::BudgetExhausted => Some(Color::Red),
        JournalState::Queued | JournalState::Done | JournalState::Canceled => None,
    }
}

/// `68387` -> `68,387`.
pub(super) fn thousands(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// Two most significant units: `18s`, `1m 19s`, `4h`, `2h 5m`, `3d 4h`.
pub(super) fn duration(seconds: u64) -> String {
    let units = [(86_400, "d"), (3_600, "h"), (60, "m"), (1, "s")];
    let Some(first) = units.iter().position(|(size, _)| seconds >= *size) else {
        return "0s".to_owned();
    };
    let (size, unit) = units[first];
    let major = format!("{}{unit}", seconds / size);
    match units.get(first + 1) {
        Some((next, next_unit)) if seconds % size / next > 0 => {
            format!("{major} {}{next_unit}", seconds % size / next)
        }
        _ => major,
    }
}

/// Replaces the home directory prefix with `~`.
pub(super) fn tilde(path: &Path) -> String {
    let home = std::env::var_os("HOME").map(std::path::PathBuf::from);
    match home
        .as_deref()
        .and_then(|home| path.strip_prefix(home).ok())
    {
        Some(rest) if rest.as_os_str().is_empty() => "~".to_owned(),
        Some(rest) => format!("~/{}", rest.display()),
        None => path.display().to_string(),
    }
}

/// Truncates with `…` and pads to exactly `width` characters.
// shortcut: counts chars, not display cells; wide CJK titles may overrun by a cell.
pub(super) fn fit(text: &str, width: usize) -> String {
    let count = text.chars().count();
    if count > width {
        let mut out: String = text.chars().take(width.saturating_sub(1)).collect();
        if width > 0 {
            out.push('…');
        }
        out
    } else {
        format!("{text:<width$}")
    }
}
