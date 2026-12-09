//! Plain-text output helpers: aligned tables and short ages like `kubectl`.

use common::Timestamp;

use crate::style::{Color, Style};

/// Space between two columns.
const GAP: &str = "   ";

/// Renders rows as left-aligned columns under `headers`, like `kubectl get`:
///
/// ```text
/// NAME       STATUS   NODE
/// web-1a2b   Running  worker-1
/// ```
///
/// Each column is as wide as its widest cell. Lines have no trailing spaces
/// and every line ends with a newline.
#[cfg(test)]
pub fn render(headers: &[&str], rows: &[Vec<String>]) -> String {
    render_styled(headers, rows, Style::PLAIN, |_, _| None)
}

/// Like [`render`], with a bold header row and each cell coloured by
/// `cell_color(column, text)`. Column widths come from the plain text and only
/// the text is coloured (not the padding), so columns still line up.
pub fn render_styled(
    headers: &[&str],
    rows: &[Vec<String>],
    style: Style,
    cell_color: impl Fn(usize, &str) -> Option<Color>,
) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|header| width(header)).collect();
    for row in rows {
        for (column, cell) in row.iter().enumerate() {
            if let Some(widest) = widths.get_mut(column) {
                *widest = (*widest).max(width(cell));
            }
        }
    }

    let mut out = String::new();
    let header_row: Vec<String> = headers.iter().map(|header| header.to_string()).collect();
    for (index, row) in std::iter::once(&header_row).chain(rows).enumerate() {
        let mut line = String::new();
        for (column, cell) in row.iter().enumerate() {
            if column > 0 {
                line.push_str(GAP);
            }
            let color = if index == 0 {
                Some(Color::Bold)
            } else {
                cell_color(column, cell)
            };
            line.push_str(&match color {
                Some(color) => style.paint(cell, color),
                None => cell.clone(),
            });
            // Pad with spaces up to the column width (in characters, not bytes).
            let column_width = widths.get(column).copied().unwrap_or(0);
            line.push_str(&" ".repeat(column_width.saturating_sub(width(cell))));
        }
        out.push_str(line.trim_end());
        out.push('\n');
    }
    out
}

/// Width of a cell as shown in a terminal. Counts characters, not bytes, so
/// a name with non-ASCII letters still lines up.
fn width(text: &str) -> usize {
    text.chars().count()
}

/// How long ago `then` was, in the largest whole unit: `45s`, `3m`, `5h`,
/// `2d`. A time in the future (clocks of two machines disagree) shows `0s`.
pub fn format_age(then: Timestamp, now: Timestamp) -> String {
    const MINUTE: u64 = 60;
    const HOUR: u64 = 60 * MINUTE;
    const DAY: u64 = 24 * HOUR;

    let seconds = now.saturating_sub(then) / 1000;
    if seconds < MINUTE {
        format!("{seconds}s")
    } else if seconds < HOUR {
        format!("{}m", seconds / MINUTE)
    } else if seconds < DAY {
        format!("{}h", seconds / HOUR)
    } else {
        format!("{}d", seconds / DAY)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(cells: &[&str]) -> Vec<String> {
        cells.iter().map(|cell| cell.to_string()).collect()
    }

    #[test]
    fn columns_are_as_wide_as_their_widest_cell() {
        let table = render(
            &["NAME", "STATUS", "NODE"],
            &[
                row(&["web-1a2b3c", "Running", "worker-1"]),
                row(&["db-9f", "Pending", "<none>"]),
            ],
        );
        assert_eq!(
            table,
            "NAME         STATUS    NODE\n\
             web-1a2b3c   Running   worker-1\n\
             db-9f        Pending   <none>\n"
        );
    }

    #[test]
    fn header_wider_than_cells_sets_the_width() {
        let table = render(&["NAME", "LAST HEARTBEAT", "X"], &[row(&["a", "3s", "y"])]);
        assert_eq!(
            table,
            "NAME   LAST HEARTBEAT   X\n\
             a      3s               y\n"
        );
    }

    #[test]
    fn no_trailing_spaces_when_last_column_is_empty() {
        let table = render(
            &["NAME", "MESSAGE"],
            &[row(&["web-1", ""]), row(&["web-2", "exit code 1"])],
        );
        assert_eq!(
            table,
            "NAME    MESSAGE\n\
             web-1\n\
             web-2   exit code 1\n"
        );
    }

    #[test]
    fn non_ascii_text_lines_up() {
        let table = render(
            &["NAME", "NODE"],
            &[row(&["café", "w-1"]), row(&["ab", "w-2"])],
        );
        assert_eq!(
            table,
            "NAME   NODE\n\
             café   w-1\n\
             ab     w-2\n"
        );
    }

    #[test]
    fn colored_cells_still_line_up() {
        let rows = [
            row(&["web-1", "Running", "x"]),
            row(&["web-22", "Failed", ""]),
        ];
        let table = render_styled(
            &["NAME", "STATUS", "M"],
            &rows,
            Style::COLOR,
            |column, _| (column == 1).then_some(Color::Green),
        );
        assert_eq!(
            table,
            "\x1b[1mNAME\x1b[0m     \x1b[1mSTATUS\x1b[0m    \x1b[1mM\x1b[0m\n\
             web-1    \x1b[32mRunning\x1b[0m   x\n\
             web-22   \x1b[32mFailed\x1b[0m\n"
        );
        // Without colours it is exactly `render`.
        let plain = render_styled(&["NAME", "STATUS", "M"], &rows, Style::PLAIN, |_, _| {
            Some(Color::Red)
        });
        assert_eq!(plain, render(&["NAME", "STATUS", "M"], &rows));
    }

    #[test]
    fn only_headers_when_there_are_no_rows() {
        assert_eq!(render(&["NAME", "STATUS"], &[]), "NAME   STATUS\n");
    }

    #[test]
    fn age_uses_the_largest_whole_unit() {
        let now = 1_000_000_000;
        let ago = |seconds: u64| now - seconds * 1000;
        assert_eq!(format_age(now, now), "0s");
        assert_eq!(format_age(now - 999, now), "0s");
        assert_eq!(format_age(ago(59), now), "59s");
        assert_eq!(format_age(ago(60), now), "1m");
        assert_eq!(format_age(ago(150), now), "2m");
        assert_eq!(format_age(ago(3599), now), "59m");
        assert_eq!(format_age(ago(3600), now), "1h");
        assert_eq!(format_age(ago(3 * 3600 + 1800), now), "3h");
        assert_eq!(format_age(ago(86_399), now), "23h");
        assert_eq!(format_age(ago(86_400), now), "1d");
        assert_eq!(format_age(ago(10 * 86_400), now), "10d");
    }

    #[test]
    fn age_in_the_future_is_zero() {
        assert_eq!(format_age(2_000_000, 1_000_000), "0s");
    }
}
