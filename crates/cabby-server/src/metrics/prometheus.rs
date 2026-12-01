//! Prometheus text exposition (upstream `metrics/prometheus.go`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use cabby_core::common::StringMap;

use super::{Counter, Gauge, sorted};

/// Escapes a Prometheus label value per the text exposition format (`\`, `"`, `\n`).
fn escape_label_value(v: &str) -> String {
    if !v.contains(['\\', '"', '\n']) {
        return v.to_owned();
    }
    let mut out = String::with_capacity(v.len() + 4);
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// A tag key as a Prometheus label name (`[a-zA-Z_][a-zA-Z0-9_]*`): any
/// other character is written as `_`, and a name that would start with a
/// digit (or be empty) gets a leading `_` (D-067).
fn label_name(key: &str) -> String {
    let mut out = String::with_capacity(key.len() + 1);
    if !key.starts_with(|c: char| c == '_' || c.is_ascii_alphabetic()) {
        out.push('_');
    }
    out.extend(key.chars().map(|c| if c == '_' || c.is_ascii_alphanumeric() { c } else { '_' }));
    out
}

fn prom_tags(tags: Option<&StringMap>) -> String {
    let Some(tags) = tags else {
        return String::new();
    };
    // Upstream iterates a Go map (random order); sorted here.
    let mut sorted: Vec<_> = tags.iter().collect();
    sorted.sort();
    // Of keys that give the same label name, the first is kept: a sample
    // with a label twice is invalid.
    let mut names = std::collections::HashSet::new();
    let parts: Vec<String> = sorted
        .into_iter()
        .map(|(k, v)| (label_name(k), v))
        .filter(|(name, _)| names.insert(name.clone()))
        .map(|(name, v)| format!("{name}=\"{}\"", escape_label_value(v)))
        .collect();
    format!("{{{}}}", parts.join(", "))
}

/// Upstream `Metrics.Prometheus`: counters, then gauges (each in name order),
/// named `<namespace>_<name>`.
pub(super) fn render(
    namespace: &str,
    counters: &HashMap<String, Arc<Counter>>,
    gauges: &HashMap<String, Arc<Gauge>>,
    tags: Option<&StringMap>,
) -> String {
    let tags = prom_tags(tags);
    let mut buf = String::with_capacity(128 * (counters.len() + gauges.len()));
    let mut metric = |name: &str, desc: &str, kind: &str, value: u64| {
        let _ = write!(
            buf,
            "\n# HELP {namespace}_{name} {desc}\n# TYPE {namespace}_{name} {kind}\n\
             {namespace}_{name}{tags} {value}\n"
        );
    };
    for c in sorted(counters) {
        metric(c.name(), c.desc(), "counter", c.value());
    }
    for g in sorted(gauges) {
        metric(g.name(), g.desc(), "gauge", g.value());
    }
    buf
}

/// The handler's response: 200 with the exposition text (Go `fmt.Fprint`, whose
/// content type is sniffed as plain text).
pub(super) fn response(body: String) -> http::Response<String> {
    http::Response::builder()
        .status(200)
        .header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(body)
        .expect("a valid response")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escapes_prometheus_label_values() {
        let tags = StringMap::from([("env".into(), "prod".into()), ("note".into(), "a\"b\\c\nd".into())]);
        assert_eq!(r#"{env="prod", note="a\"b\\c\nd"}"#, prom_tags(Some(&tags)));
    }

    /// Tag keys that are not label names (`-`, `.`, a space, a leading digit,
    /// another script) are written as label names, so the exposition stays
    /// valid; of keys that give the same name the first in order is kept.
    /// Valid keys and an empty tag map are written as before.
    #[test]
    fn tag_keys_are_written_as_label_names() {
        let tags = StringMap::from([
            ("app.name".into(), "a".into()),
            ("app-name".into(), "b".into()),
            ("1st".into(), "c".into()),
            ("my key".into(), "d".into()),
            ("régión".into(), "e".into()),
            ("_ok".into(), "f".into()),
            ("Ok_2".into(), "g".into()),
        ]);
        assert_eq!(r#"{_1st="c", Ok_2="g", _ok="f", app_name="b", my_key="d", r_gi_n="e"}"#, prom_tags(Some(&tags)));
        assert_eq!("{}", prom_tags(Some(&StringMap::new())));
        assert_eq!("", prom_tags(None));
    }
}
