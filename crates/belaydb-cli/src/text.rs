//! Text output: safe characters, times and tables.

use std::fmt::Write as _;
use std::io::{self, Write};

/// `s` with control characters escaped. Printed raw, a stored string could
/// move the cursor, recolour the terminal or hide other output. The
/// bidirectional controls are included because they reorder what is seen.
pub fn printable(s: &str) -> String {
    escape(s, |c| c.escape_default().to_string())
}

/// The same for finished JSON, using JSON's own escapes. Line breaks stay:
/// inside a JSON string they are escaped already.
pub fn json_printable(json: &str) -> String {
    json.split('\n')
        .map(|line| escape(line, |c| format!("\\u{:04x}", u32::from(c))))
        .collect::<Vec<_>>()
        .join("\n")
}

fn escape(s: &str, how: impl Fn(char) -> String) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        let bidi = matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
        if c.is_control() || bidi {
            out.push_str(&how(c));
        } else {
            out.push(c);
        }
    }
    out
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}"); // writing to a String can't fail
        s
    })
}

/// `2026-01-31 23:59:59Z` for a time in ms since the epoch.
pub fn utc(ms: u64) -> String {
    let secs = ms / 1000;
    let (days, time) = (secs / 86_400, secs % 86_400);
    // Days to a Gregorian date, counting years from 1 March so that the leap
    // day comes last (Howard Hinnant, "chrono-compatible low-level date
    // algorithms", civil_from_days).
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}Z",
        time / 3600,
        time / 60 % 60,
        time % 60
    )
}

/// Left-aligned columns, two spaces apart, without trailing spaces.
pub fn table(out: &mut dyn Write, header: &[&str], rows: Vec<Vec<String>>) -> io::Result<()> {
    let header = header.iter().map(|h| (*h).to_owned()).collect();
    let rows: Vec<Vec<String>> = std::iter::once(header)
        .chain(rows)
        .map(|row: Vec<String>| row.iter().map(|cell| printable(cell)).collect())
        .collect();
    let columns = rows.iter().map(Vec::len).max().unwrap_or(0);
    let widths: Vec<usize> = (0..columns)
        .map(|i| {
            let cells = rows.iter().filter_map(|row| row.get(i));
            cells.map(|cell| cell.chars().count()).max().unwrap_or(0)
        })
        .collect();
    for row in &rows {
        let mut line = String::new();
        for (cell, width) in row.iter().zip(&widths) {
            let _ = write!(line, "{cell:<width$}  ");
        }
        writeln!(out, "{}", line.trim_end())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_calendar_dates_in_utc() {
        for (ms, expected) in [
            (0, "1970-01-01 00:00:00Z"),
            (951_782_400_000, "2000-02-29 00:00:00Z"),
            (1_767_225_599_999, "2025-12-31 23:59:59Z"),
            (1_767_225_600_000, "2026-01-01 00:00:00Z"),
            (4_107_542_400_000, "2100-03-01 00:00:00Z"),
        ] {
            assert_eq!(utc(ms), expected);
        }
        // Any stored number is printed, not a crash.
        assert!(utc(u64::MAX).ends_with('Z'));
    }

    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(
            printable("a\u{1b}[31m\u{9b}\u{202e}é\n"),
            "a\\u{1b}[31m\\u{9b}\\u{202e}é\\n"
        );
        assert_eq!(json_printable("[\n\"\u{9b}\"]"), "[\n\"\\u009b\"]");
    }
}
