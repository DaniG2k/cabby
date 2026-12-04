//! Leaving credentials out of error texts.

/// A URL that could not be parsed, for an error text: without its user and
/// password, and without anything else that may be part of them.
///
/// Such a URL may not be well formed (a `/`, `?` or `#` in the password ends the
/// authority early), so everything from the start of the authority up to the
/// last `@` is left out. Without an `@`, what follows the host's colon is left
/// out unless it is a port: it may be a password too (a comma in one splits the
/// URL where URL lists are accepted).
pub fn redact_refused_url(raw: &str) -> String {
    let (prefix, rest) = raw.split_at(authority_start(raw));
    if let Some(at) = rest.rfind('@') {
        return format!("{prefix}{}", &rest[at + 1..]);
    }
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let host_end = match authority.strip_prefix('[') {
        Some(v6) => v6.find(']').map_or(authority.len(), |end| end + 2),
        None => authority.find(':').unwrap_or(authority.len()),
    };
    match authority[host_end..].strip_prefix(':') {
        Some(port) if !port.bytes().all(|b| b.is_ascii_digit()) => format!("{prefix}{}", &authority[..host_end]),
        _ => raw.to_owned(),
    }
}

/// Whether the user info of `raw` may have been cut short (D-080): its
/// authority has no `@`, but an `@` follows it. A `/`, `?` or `#` in a password
/// ends the authority early; when what precedes it reads as a port, the URL
/// parses, with part of the password as the port and the rest in the path,
/// query or fragment.
pub fn userinfo_may_be_cut(raw: &str) -> bool {
    let rest = &raw[authority_start(raw)..];
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    !rest[..end].contains('@') && rest[end..].contains('@')
}

/// How texts show a URL of a list that may hold part of a password (D-093).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Shown {
    /// Its scheme only: all that follows it, its host too, may be part of a password.
    Scheme(String),
    /// Without the user info: from its last `@`, or as [`redact_refused_url`] shows it.
    Rest(String),
}

impl Shown {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Scheme(s) | Self::Rest(s) => s,
        }
    }
}

/// The URLs of a comma-separated list, each with, when it may hold part of a
/// password, how texts show it (D-093). A comma in a password splits it into
/// several URLs: the pieces before the one with its `@` read as hosts or URLs,
/// and that one starts with the rest of the password. So a URL may hold part
/// of a password when its user info may be cut ([`userinfo_may_be_cut`]; shown
/// as [`redact_refused_url`] shows it); when a later URL of the list has an
/// `@` and either this one has none or that one has no scheme (an `@` in the
/// password too: `redis://u:p@s,s@host`), shown as its scheme only; and when
/// it has an `@` and follows such a URL, shown as what follows its last `@`.
pub fn url_list(list: &str) -> Vec<(&str, Option<Shown>)> {
    let listed: Vec<&str> = list.split(',').collect();
    // Shown without the spaces around them (NATS lists allow them).
    let pieces: Vec<&str> = listed.iter().map(|p| p.trim()).collect();
    let mut out = Vec::with_capacity(pieces.len());
    let mut after_split = false;
    for (i, (&listed, &piece)) in listed.iter().zip(&pieces).enumerate() {
        let has_at = piece.contains('@');
        let split = pieces[i + 1..].iter().any(|p| p.contains('@') && (!has_at || scheme_len(p).is_none()));
        let shown = if split {
            Some(Shown::Scheme(piece[..authority_start(piece)].to_owned()))
        } else if has_at && after_split {
            piece.rfind('@').map(|at| Shown::Rest(piece[at + 1..].to_owned()))
        } else if userinfo_may_be_cut(piece) {
            Some(Shown::Rest(redact_refused_url(piece)))
        } else {
            None
        };
        after_split = split;
        out.push((listed, shown));
    }
    out
}

/// Where the authority starts: after `scheme://`, else after any slashes.
fn authority_start(raw: &str) -> usize {
    scheme_len(raw).unwrap_or_else(|| raw.len() - raw.trim_start_matches('/').len())
}

/// The length of the `scheme://` that `raw` starts with, if any.
fn scheme_len(raw: &str) -> Option<usize> {
    let is_scheme = |s: &str| {
        s.starts_with(|c: char| c.is_ascii_alphabetic())
            && s.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    };
    raw.split_once("://").filter(|(scheme, _)| is_scheme(scheme)).map(|(scheme, _)| scheme.len() + 3)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scheme(s: &str) -> Option<Shown> {
        Some(Shown::Scheme(s.to_owned()))
    }

    fn rest(s: &str) -> Option<Shown> {
        Some(Shown::Rest(s.to_owned()))
    }

    #[test]
    fn credentials_are_left_out_of_refused_urls() {
        for (raw, want) in [
            ("redis://u:s3cret@host:bad", "redis://host:bad"),
            ("redis://:s3cret/ZQX@host:6379/1", "redis://host:6379/1"),
            ("redis://:s3cret#ZQX@host:6379", "redis://host:6379"),
            ("redis://:s3cret?ZQX@host:6379", "redis://host:6379"),
            ("redis://:s3cret@ZQX@host:6379", "redis://host:6379"),
            ("bogus://u:s3cret@h:4222", "bogus://h:4222"),
            (":s3cret@host", "host"),
            ("u:s3cret://ZQX@host", "host"),
            ("//u:s3cret@host/x", "//host/x"),
            // No `@`: what is not a port may be a password.
            ("redis://:s3cret", "redis://"),
            ("redis://u:s3cret:ZQX", "redis://u"),
            ("redis://u:s3cret/1?x=y", "redis://u"),
            ("redis://[::1]:s3cret", "redis://[::1]"),
            // No credentials.
            ("redis://host:6379/1?db=x", "redis://host:6379/1?db=x"),
            ("redis://[::1]:6379/x", "redis://[::1]:6379/x"),
            ("redis://[::1", "redis://[::1"),
            ("redis://host/a:b", "redis://host/a:b"),
            ("://x", "://x"),
            ("", ""),
        ] {
            assert_eq!(want, redact_refused_url(raw), "{raw}");
        }
    }

    #[test]
    fn deviation_d093_cut_user_info_is_recognized() {
        for (raw, cut) in [
            ("redis://u:4821#s3cret@host", true),
            ("redis://u:4821?s3cret@host", true),
            ("http://u:4821/s3cret@host/rpc", true),
            ("u:4821#s3cret@host", true),
            ("redis://u:s3cret@host/0?client_name=a@b", false),
            ("redis://host:6379", false),
            ("redis://host:6379/0?client_name=a@b", true),
        ] {
            assert_eq!(cut, userinfo_may_be_cut(raw), "{raw}");
        }
    }

    #[test]
    fn deviation_d093_list_pieces_around_a_comma_in_a_password_are_hidden() {
        assert_eq!(
            vec![
                ("redis://u:4821", scheme("redis://")),
                ("s3cret", scheme("")),
                ("ZQX://u@host:1", rest("host:1")),
                ("redis://h2", None),
            ],
            url_list("redis://u:4821,s3cret,ZQX://u@host:1,redis://h2")
        );
        assert_eq!(vec![("redis://:pw@h1", None), ("redis://:pw@h2", None)], url_list("redis://:pw@h1,redis://:pw@h2"));
        assert_eq!(vec![("h1:26379", None), ("h2:26379", None)], url_list("h1:26379,h2:26379"));
        assert_eq!(vec![("redis://u:4821#s3cret@host", rest("redis://host"))], url_list("redis://u:4821#s3cret@host"));
    }

    /// Pins D-093: an `@` and a comma in a password make a URL with an `@`
    /// before a later one with an `@` and no scheme; all of the first but its
    /// scheme may be part of the password, and so may all of the later one
    /// up to its last `@`.
    #[test]
    fn deviation_d093_a_password_with_an_at_and_a_comma_is_hidden() {
        assert_eq!(
            vec![("redis://u:p@s", scheme("redis://")), ("s@host", rest("host"))],
            url_list("redis://u:p@s,s@host")
        );
        assert_eq!(
            vec![
                ("nats://h0:4222", scheme("nats://")),
                ("nats://u:Qx7m@Zp9L", scheme("nats://")),
                (" wK:4j/Rt5v@h1:4222", rest("h1:4222")),
                (" nats://h2:4222", None),
            ],
            url_list("nats://h0:4222,nats://u:Qx7m@Zp9L, wK:4j/Rt5v@h1:4222, nats://h2:4222")
        );
        // Everything before such a URL may be part of its password.
        assert_eq!(
            vec![
                ("redis://u:a@h1", scheme("redis://")),
                ("redis://v:b@h2", scheme("redis://")),
                ("w:c@h3", rest("h3")),
            ],
            url_list("redis://u:a@h1,redis://v:b@h2,w:c@h3")
        );
        // Two passwords, each with an `@` and a comma: the first may run up to
        // the second's last `@`.
        assert_eq!(
            vec![
                ("redis://u:Qx@7m", scheme("redis://")),
                ("Zp@h1", scheme("")),
                ("redis://v:Lw@4j", scheme("redis://")),
                ("Rt@h2", rest("h2")),
            ],
            url_list("redis://u:Qx@7m,Zp@h1,redis://v:Lw@4j,Rt@h2")
        );
        // A URL without a scheme and with an `@` first in the list is as it is.
        assert_eq!(vec![("u:pw@h1", None), ("redis://h2", None)], url_list("u:pw@h1,redis://h2"));
    }
}
