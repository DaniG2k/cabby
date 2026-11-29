//! Session options from the connection request and the configuration
//! (upstream `cli/session_options.go`), and the default WebSocket handler
//! (upstream `Runner.defaultWebSocketHandler`).

use std::sync::Arc;
use std::time::Duration;

use cabby_core::logger::{Attr, Level, LogValue};

use crate::config::Config;
use crate::node::{Connection, Node, Session, SessionOption, ping_interval_from_seconds};
use crate::server::{DefaultHeadersExtractor, RequestInfo};
use crate::ws::{self, SessionCallback, SessionHandler, WsConnection};

const PING_INTERVAL_PARAMETER: &str = "pi";
const PING_PRECISION_PARAMETER: &str = "ptp";
const PREV_SESSION_HEADER: &str = "X-ANYCABLE-RESTORE-SID";
const PREV_SESSION_PARAM: &str = "sid";

/// Upstream `common.ActionCableV1JSON`.
pub const ACTION_CABLE_V1_JSON: &str = "actioncable-v1-json";
/// Upstream `common.ActionCableV1ExtJSON`.
pub const ACTION_CABLE_V1_EXT_JSON: &str = "actioncable-v1-ext-json";

/// Upstream `common.ActionCableProtocols()`.
pub fn action_cable_protocols() -> Vec<String> {
    vec![ACTION_CABLE_V1_JSON.to_owned(), ACTION_CABLE_V1_EXT_JSON.to_owned()]
}

/// Upstream `common.IsExtendedActionCableProtocol`.
pub fn is_extended_action_cable_protocol(protocol: &str) -> bool {
    protocol == ACTION_CABLE_V1_EXT_JSON
}

fn secs(v: i64) -> Duration {
    Duration::from_secs(u64::try_from(v).unwrap_or(0))
}

/// The settings session options are derived from (a copy, so the handler does
/// not hold the whole configuration).
#[derive(Debug, Clone)]
pub(super) struct SessionSettings {
    write_timeout: i64,
    max_pending_size: u64,
    sessions_ttl: i64,
    presence_ttl: i64,
    pong_timeout: i64,
    enable_native_ping: bool,
}

impl SessionSettings {
    pub(super) fn new(c: &Config) -> Self {
        Self {
            write_timeout: c.ws.write_timeout,
            max_pending_size: c.ws.max_pending_size,
            sessions_ttl: c.broker.sessions_ttl,
            presence_ttl: c.broker.presence_ttl,
            pong_timeout: c.app.pong_timeout,
            enable_native_ping: c.app.enable_native_ping,
        }
    }

    /// Upstream `sessionOptionsFromWSConfig`.
    fn ws_config_options(&self) -> Vec<SessionOption> {
        vec![
            SessionOption::WriteTimeout(secs(self.write_timeout)),
            SessionOption::MaxPendingSize(self.max_pending_size),
        ]
    }

    /// Upstream `sessionOptionsFromProtocol`.
    fn protocol_options(&self, protocol: &str) -> Vec<SessionOption> {
        let mut opts = Vec::new();
        if is_extended_action_cable_protocol(protocol) {
            // Session cache and presence keepalive intervals, slightly less than
            // the corresponding TTLs.
            opts.push(SessionOption::KeepaliveIntervals {
                sessions_ttl: Duration::from_millis(u64::try_from(self.sessions_ttl.saturating_mul(500)).unwrap_or(0)),
                presence_ttl: Duration::from_millis(u64::try_from(self.presence_ttl.saturating_mul(500)).unwrap_or(0)),
            });
            if self.pong_timeout > 0 {
                opts.push(SessionOption::PongTimeout(secs(self.pong_timeout)));
            }
        }
        if self.enable_native_ping && self.pong_timeout > 0 {
            opts.push(SessionOption::PongTimeout(secs(self.pong_timeout)));
        }
        opts
    }

    /// Upstream `sessionOptionsFromParams`.
    fn params_options(info: &RequestInfo) -> Vec<SessionOption> {
        let mut opts = Vec::new();
        let raw = info.param(PING_INTERVAL_PARAMETER);
        if !raw.is_empty() {
            match go_atoi(&raw).filter(|val| *val > 0) {
                // Values over a day are a day.
                Some(val) => opts.push(SessionOption::PingInterval(ping_interval_from_seconds(val))),
                None => crate::metrics::log(
                    Level::Warn,
                    "invalid ping interval value, must be a positive integer",
                    &[Attr::new("val", LogValue::String(raw))],
                ),
            }
        }
        let precision = info.param(PING_PRECISION_PARAMETER);
        if !precision.is_empty() {
            opts.push(SessionOption::PingPrecision(precision));
        }
        let header = info.anycable_header(PREV_SESSION_HEADER);
        if !header.is_empty() {
            opts.push(SessionOption::PrevSid(header));
        } else {
            let param = info.param(PREV_SESSION_PARAM);
            if !param.is_empty() {
                opts.push(SessionOption::PrevSid(param));
            }
        }
        opts
    }
}

/// Upstream `Runner.sessionOptionsFromParams`: the session options a
/// connection request asks for (`?pi=`, `?ptp=`, the previous session id).
pub fn session_options_from_params(info: &RequestInfo) -> Vec<SessionOption> {
    SessionSettings::params_options(info)
}

/// Go `strconv.Atoi` (decimal, optional sign, fits an `int`).
fn go_atoi(s: &str) -> Option<i64> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

/// The headers extractor of the client endpoints (upstream
/// `DefaultHeadersExtractor{Headers: RPC.ProxyHeaders, Cookies: RPC.ProxyCookies}`
/// plus the JWT header).
pub(super) fn headers_extractor(c: &Config) -> DefaultHeadersExtractor {
    DefaultHeadersExtractor {
        auth_header: if c.jwt.enabled() { c.jwt.header_key() } else { String::new() },
        headers: c.rpc.proxy_headers.clone(),
        cookies: c.rpc.proxy_cookies.clone(),
    }
}

/// Upstream `Runner.defaultWebSocketHandler`: an Action Cable session per
/// connection, authenticated on connect, then served without a thread of its
/// own (the connection pushes messages to the session's reader).
pub(super) fn default_websocket_handler(node: Arc<Node>, c: &Config) -> ws::WebsocketHandler {
    let settings = SessionSettings::new(c);
    let handler: SessionHandler = Arc::new(move |conn: WsConnection, info: RequestInfo, callback: SessionCallback| {
        if !node.admit_new_client() {
            ws::close_without_waiting(&conn, ws::CLOSE_TRY_AGAIN_LATER, "Try again later");
            return Ok(());
        }

        let mut opts = settings.ws_config_options();
        opts.extend(settings.protocol_options(conn.subprotocol()));
        opts.extend(SessionSettings::params_options(&info));
        opts.extend(info.request_id_option());

        let headers = info.headers.clone().unwrap_or_default();
        let session = Session::new(
            &node,
            Arc::new(conn.clone()) as Arc<dyn Connection>,
            &info.url,
            Some(headers),
            &info.uid,
            opts,
        );

        if session.authenticate_on_connect() {
            node.authenticate(&session, &[]).map_err(|e| e.0)?;
        }

        let pong = Arc::downgrade(&session);
        conn.set_pong_handler(move || {
            if let Some(session) = pong.upgrade() {
                session.handle_native_pong();
            }
        });

        conn.set_inbound_handler(Arc::new(session.reader(callback)));
        Ok(())
    });
    ws::websocket_handler(action_cable_protocols(), Some(Arc::new(headers_extractor(c))), &c.ws, handler)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ping_intervals_like_go_atoi() {
        assert_eq!(Some(3), go_atoi("3"));
        assert_eq!(Some(-1), go_atoi("-1"));
        assert_eq!(None, go_atoi("1.5"));
        assert_eq!(None, go_atoi(""));
    }

    fn ping_interval_from(query: &str) -> Vec<Duration> {
        let req = crate::server::HttpRequest { target: format!("/cable?{query}"), ..Default::default() };
        let info = RequestInfo::new(&req, None).expect("request info");
        SessionSettings::params_options(&info)
            .into_iter()
            .filter_map(|o| match o {
                SessionOption::PingInterval(d) => Some(d),
                _ => None,
            })
            .collect()
    }

    /// `?pi=` values over a day are a day; zero, negative and non-integer
    /// values are ignored (the server's interval applies), as in AnyCable 1.6.22.
    #[test]
    fn client_ping_intervals_are_clamped() {
        assert_eq!(vec![Duration::from_secs(3)], ping_interval_from("pi=3"));
        assert_eq!(vec![Duration::from_secs(86_400)], ping_interval_from("pi=86400"));
        assert_eq!(vec![Duration::from_secs(86_400)], ping_interval_from("pi=86401"));
        assert_eq!(vec![Duration::from_secs(86_400)], ping_interval_from("pi=9223372036854775807"));
        assert!(ping_interval_from("pi=0").is_empty());
        assert!(ping_interval_from("pi=-1").is_empty());
        assert!(ping_interval_from("pi=99999999999999999999").is_empty());
    }

    /// Pins D-122 for the client parameters of a connection (`pi`, `ptp`,
    /// `sid`): a value that is not valid UTF-8 once decoded is converted lossily
    /// and the connection goes on, as in Go, where the bytes are no integer, no
    /// precision and no session id either.
    #[test]
    fn deviation_d122_connection_parameters_that_are_not_utf8_are_decoded_lossily() {
        assert!(ping_interval_from("pi=%ff").is_empty(), "not an integer");
        let req = crate::server::HttpRequest { target: "/cable?ptp=%ff&sid=%fe".into(), ..Default::default() };
        let info = RequestInfo::new(&req, None).expect("request info");
        let opts = SessionSettings::params_options(&info);
        let values: Vec<&str> = opts
            .iter()
            .map(|o| match o {
                SessionOption::PingPrecision(p) => p.as_str(),
                SessionOption::PrevSid(sid) => sid.as_str(),
                _ => "another option",
            })
            .collect();
        assert_eq!(vec!["\u{FFFD}", "\u{FFFD}"], values);
    }

    fn prev_sid(target: &str, headers: &[(&str, &str)]) -> Vec<String> {
        let headers = headers.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        let req = crate::server::HttpRequest { target: target.into(), headers, ..Default::default() };
        let info = RequestInfo::new(&req, None).expect("request info");
        SessionSettings::params_options(&info)
            .into_iter()
            .filter_map(|o| match o {
                SessionOption::PrevSid(sid) => Some(sid),
                _ => None,
            })
            .collect()
    }

    /// Pins D-129: the previous session id is read from `X-Cabby-Restore-Sid`,
    /// then `X-AnyCable-Restore-Sid`, then `?sid=`.
    #[test]
    fn deviation_d129_x_cabby_restore_sid_names_the_previous_session() {
        assert_eq!(vec!["c1"], prev_sid("/cable", &[("X-Cabby-Restore-Sid", "c1")]));
        assert_eq!(
            vec!["c1"],
            prev_sid("/cable?sid=p1", &[("X-AnyCable-Restore-Sid", "a1"), ("X-Cabby-Restore-Sid", "c1")])
        );
        assert_eq!(vec!["a1"], prev_sid("/cable?sid=p1", &[("X-AnyCable-Restore-Sid", "a1")]));
        assert_eq!(vec!["p1"], prev_sid("/cable?sid=p1", &[("X-Cabby-Restore-Sid", "")]));
        assert!(prev_sid("/cable", &[]).is_empty());
    }

    #[test]
    fn extended_protocol_sets_keepalive_and_pong_timeout() {
        let mut c = Config::new();
        c.app.pong_timeout = 6;
        let opts = SessionSettings::new(&c).protocol_options(ACTION_CABLE_V1_EXT_JSON);
        assert_eq!(2, opts.len());
        assert!(SessionSettings::new(&c).protocol_options(ACTION_CABLE_V1_JSON).is_empty());
    }
}
