//! Record rendering as Go's `slog.NewTextHandler` and `slog.NewJSONHandler` do it.
//!
//! Timestamps are in the local time zone with millisecond precision, as slog prints
//! them (`2006-01-02T15:04:05.000+07:00`, `Z` in UTC). In JSON, lists and maps are rendered from their resolved values;
//! slog marshals the unresolved Go value, which shows wrappers such as `CompactValues`
//! as `{}` (see `compat/deviations.md`, D-008).

use super::{Attr, Level, LogValue};
use crate::toml_config::{is_go_printable, push_go_quote};
use crate::utils::LocalTime;
use std::fmt::Write as _;

/// Renders a record the way upstream's text handler does (`slog.NewTextHandler`).
pub fn format_text(level: Level, msg: &str, attrs: &[Attr]) -> String {
    let mut out = String::with_capacity(64);
    out.push_str("time=");
    write_time(&mut out);
    out.push_str(" level=");
    out.push_str(level.as_str());
    out.push_str(" msg=");
    text_string(&mut out, msg);
    for a in attrs {
        text_attr(&mut out, "", a);
    }
    out.push('\n');
    out
}

/// Renders a record the way upstream's JSON handler does (`slog.NewJSONHandler`).
pub fn format_json(level: Level, msg: &str, attrs: &[Attr]) -> String {
    let mut out = String::with_capacity(64);
    out.push_str("{\"time\":\"");
    write_time(&mut out);
    out.push_str("\",\"level\":\"");
    out.push_str(level.as_str());
    out.push_str("\",\"msg\":");
    json_string(&mut out, msg, false);
    for a in attrs {
        json_attr(&mut out, a);
    }
    out.push_str("}\n");
    out
}

fn is_empty_group(v: &LogValue) -> bool {
    matches!(v, LogValue::Group(attrs) if attrs.is_empty())
}

fn text_attr(out: &mut String, prefix: &str, a: &Attr) {
    if let LogValue::Group(attrs) = &a.value {
        if attrs.is_empty() {
            return;
        }
        // Groups flatten into dotted keys; an empty key inlines the group.
        let prefix = if a.key.is_empty() { prefix.to_owned() } else { format!("{prefix}{}.", a.key) };
        for inner in attrs {
            text_attr(out, &prefix, inner);
        }
        return;
    }
    out.push(' ');
    if prefix.is_empty() {
        text_string(out, &a.key);
    } else {
        text_string(out, &format!("{prefix}{}", a.key));
    }
    out.push('=');
    match &a.value {
        LogValue::String(s) => text_string(out, s),
        // Never quoted.
        LogValue::Bool(_) | LogValue::Int(_) | LogValue::Uint(_) => {
            let _ = write!(out, "{}", a.value);
        }
        other => text_string(out, &other.to_string()),
    }
}

/// slog `needsQuoting`.
fn needs_quoting(s: &str) -> bool {
    s.is_empty()
        || s.chars().any(|c| {
            if c.is_ascii() {
                c != '\\' && (c == ' ' || c == '=' || c == '"' || c.is_ascii_control())
            } else {
                c.is_whitespace() || !is_go_printable(c)
            }
        })
}

fn text_string(out: &mut String, s: &str) {
    if needs_quoting(s) { push_go_quote(out, s) } else { out.push_str(s) }
}

fn json_attr(out: &mut String, a: &Attr) {
    if is_empty_group(&a.value) {
        return;
    }
    if let (true, LogValue::Group(attrs)) = (a.key.is_empty(), &a.value) {
        for inner in attrs {
            json_attr(out, inner);
        }
        return;
    }
    out.push(',');
    json_string(out, &a.key, false);
    out.push(':');
    json_value(out, &a.value, false);
}

/// `html` selects `encoding/json` escaping (used for values slog hands to
/// `json.Marshal`); slog's own strings skip HTML escaping.
fn json_value(out: &mut String, v: &LogValue, html: bool) {
    match v {
        LogValue::String(s) => json_string(out, s, html),
        LogValue::Bool(b) => {
            let _ = write!(out, "{b}");
        }
        LogValue::Int(i) => {
            let _ = write!(out, "{i}");
        }
        LogValue::Uint(u) => {
            let _ = write!(out, "{u}");
        }
        LogValue::List(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_value(out, item, true);
            }
            out.push(']');
        }
        LogValue::Map(m) => {
            out.push('{');
            for (i, (k, item)) in m.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                json_string(out, k, true);
                out.push(':');
                json_value(out, item, true);
            }
            out.push('}');
        }
        LogValue::Group(attrs) => {
            let start = out.len();
            for a in attrs {
                json_attr(out, a);
            }
            // json_attr writes a comma before each attribute: the first one
            // becomes the opening brace.
            if out.len() > start {
                out.replace_range(start..=start, "{");
            } else {
                out.push('{');
            }
            out.push('}');
        }
    }
}

fn json_string(out: &mut String, s: &str, html: bool) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' | '>' | '&' if !html => out.push(c),
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' | '\0'..='\u{1f}' => {
                let n = c as u32;
                out.push_str("\\u");
                for shift in [12, 8, 4, 0] {
                    out.push(HEX[((n >> shift) & 0xf) as usize] as char);
                }
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// The current local time as slog prints it: `2006-01-02T15:04:05.000Z07:00`.
fn write_time(out: &mut String) {
    write_rfc3339_millis(out, &LocalTime::now());
}

fn write_rfc3339_millis(out: &mut String, t: &LocalTime) {
    let _ = write!(
        out,
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}{}",
        t.year,
        t.month,
        t.day,
        t.hour,
        t.minute,
        t.second,
        t.millis,
        t.rfc3339_offset()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strip_time(s: &str) -> String {
        let s = s.trim_end();
        if let Some(rest) = s.strip_prefix("time=") {
            rest.split_once(' ').map(|(_, r)| r.to_owned()).unwrap_or_default()
        } else {
            let i = s.find("\"level\"").unwrap();
            format!("{{{}", &s[i..])
        }
    }

    fn attrs() -> Vec<Attr> {
        vec![
            Attr::new("s", LogValue::String("a b".into())),
            Attr::new(
                "res",
                LogValue::Group(vec![
                    Attr::new("istate", LogValue::List(vec![LogValue::String("user_email".into())])),
                    Attr::new("n", LogValue::Int(3)),
                    Attr::new("empty", LogValue::Group(vec![])),
                ]),
            ),
            Attr::new("e", LogValue::String(String::new())),
        ]
    }

    #[test]
    fn renders_text_like_slog() {
        assert_eq!(
            r#"level=INFO msg=result s="a b" res.istate=[user_email] res.n=3 e="""#,
            strip_time(&format_text(Level::Info, "result", &attrs()))
        );
    }

    /// Text values that Go does not print are quoted with `strconv.Quote`'s
    /// escapes, as `unicode.IsPrint` decides: private use characters (U+E000),
    /// format characters (U+0600, U+2066, U+FFF9) and noncharacters (U+FDD0)
    /// included.
    /// Before, the text handler had its own approximation, which printed those
    /// as they are, unquoted.
    #[test]
    fn text_values_go_does_not_print_are_quoted_with_go_escapes() {
        for (value, written) in [
            ("a\u{e000}", r#""a\ue000""#),
            ("\u{600}1", r#""\u06001""#),
            ("a\u{2066}b", r#""a\u2066b""#),
            ("x\u{fff9}", r#""x\ufff9""#),
            ("\u{fdd0}", r#""\ufdd0""#),
            ("\u{f0000}", r#""\U000f0000""#),
            ("caf\u{e9}", "caf\u{e9}"),
            ("a\u{a0}b", r#""a\u00a0b""#),
        ] {
            let mut out = String::new();
            text_string(&mut out, value);
            assert_eq!(written, out, "{value:?}");
        }
    }

    #[test]
    fn renders_json_like_slog() {
        assert_eq!(
            r#"{"level":"DEBUG","msg":"<m>","s":"a b","res":{"istate":["user_email"],"n":3},"e":""}"#,
            strip_time(&format_json(Level::Debug, "<m>", &attrs()))
        );
    }

    #[test]
    fn formats_times_like_slog() {
        let mut out = String::new();
        write_rfc3339_millis(&mut out, &LocalTime::at(1_795_000_000, 5, 0));
        assert_eq!(out, "2026-11-18T11:06:40.005Z");
        out.clear();
        write_rfc3339_millis(&mut out, &LocalTime::at(1_795_000_000, 5, 7 * 3600));
        assert_eq!(out, "2026-11-18T18:06:40.005+07:00");
    }
}
