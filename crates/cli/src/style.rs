//! Terminal colours for mkctl's output.
//!
//! Colours are used only when the output goes to a terminal and `NO_COLOR`
//! is not set (<https://no-color.org>). Piped or redirected output (scripts,
//! `grep`, tests) stays plain text, byte for byte the same as without colours.

use std::io::IsTerminal;

use common::{NodeStatus, PodPhase};

/// ANSI text styles used by mkctl.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Color {
    Bold,
    Green,
    Yellow,
    Red,
    Grey,
}

impl Color {
    fn code(self) -> &'static str {
        match self {
            Color::Bold => "1",
            Color::Green => "32",
            Color::Yellow => "33",
            Color::Red => "1;31",
            Color::Grey => "90",
        }
    }
}

/// Whether to colour, decided once per output stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Style {
    color: bool,
}

impl Style {
    /// No colours.
    pub const PLAIN: Style = Style { color: false };
    /// Always colours (tests).
    #[cfg(test)]
    pub const COLOR: Style = Style { color: true };

    /// Colours if stdout is a terminal and `NO_COLOR` is not set.
    pub fn for_stdout() -> Style {
        Style::when(std::io::stdout().is_terminal() && !no_color())
    }

    /// Colours if stderr is a terminal and `NO_COLOR` is not set.
    pub fn for_stderr() -> Style {
        Style::when(std::io::stderr().is_terminal() && !no_color())
    }

    fn when(color: bool) -> Style {
        if color {
            Style { color: true }
        } else {
            Style::PLAIN
        }
    }

    /// `text` in `color` (or unchanged without colours). Empty text stays empty.
    pub fn paint(self, text: &str, color: Color) -> String {
        if self.color && !text.is_empty() {
            format!("\x1b[{}m{text}\x1b[0m", color.code())
        } else {
            text.to_string()
        }
    }
}

/// `NO_COLOR` set to anything non-empty turns colours off.
fn no_color() -> bool {
    std::env::var_os("NO_COLOR").is_some_and(|value| !value.is_empty())
}

pub fn phase_color(phase: PodPhase) -> Color {
    match phase {
        PodPhase::Running => Color::Green,
        PodPhase::Pending => Color::Yellow,
        PodPhase::Failed => Color::Red,
        PodPhase::Terminating => Color::Grey,
    }
}

pub fn node_status_color(status: NodeStatus) -> Color {
    match status {
        NodeStatus::Ready => Color::Green,
        NodeStatus::NotReady => Color::Red,
    }
}

/// `get pods --watch` event types: `Added`, `Modified`, `Deleted`.
pub fn event_color(event_type: &str) -> Option<Color> {
    match event_type {
        "Added" => Some(Color::Green),
        "Deleted" => Some(Color::Red),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_leaves_text_alone() {
        assert_eq!(Style::PLAIN.paint("Running", Color::Green), "Running");
    }

    #[test]
    fn color_wraps_text_in_ansi_codes() {
        assert_eq!(
            Style::COLOR.paint("Failed", Color::Red),
            "\x1b[1;31mFailed\x1b[0m"
        );
        assert_eq!(Style::COLOR.paint("", Color::Red), "");
    }

    #[test]
    fn every_status_has_a_meaningful_color() {
        assert_eq!(phase_color(PodPhase::Running), Color::Green);
        assert_eq!(phase_color(PodPhase::Failed), Color::Red);
        assert_eq!(node_status_color(NodeStatus::NotReady), Color::Red);
        assert_eq!(event_color("Modified"), None);
    }
}
