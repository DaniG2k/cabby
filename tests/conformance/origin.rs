//! WebSocket handshake origin policy (`--allowed_origins`), observed externally.
//! Allowed handshakes must switch protocols (101); rejected ones get 403, which is
//! what the Go reference answers (gorilla/websocket's origin rejection).

use cabby_testkit::raw_http;
use cabby_testkit::sut::Sut;

fn status(sut: &Sut, origin: Option<&str>) -> u16 {
    let headers: Vec<(&str, &str)> = origin.map(|o| ("Origin", o)).into_iter().collect();
    sut.handshake_status("/cable", &headers)
}

/// external-for: ws/handler_test.go#TestCheckOriginWithoutHeader
#[test]
fn absent_origin_header() {
    let open = Sut::start(&["--noauth"]);
    assert_eq!(101, status(&open, None));

    let restricted = Sut::start(&["--noauth", "--allowed_origins=secure.origin"]);
    assert_eq!(403, status(&restricted, None));
}

/// external-for: ws/handler_test.go#TestCheckOrigin
#[test]
fn case_insensitive_hosts_and_lists() {
    let sut = Sut::start(&["--noauth", "--allowed_origins=secure.origin,*.localhost:8080"]);
    assert_eq!(101, status(&sut, Some("http://my.localhost:8080")));
    assert_eq!(101, status(&sut, Some("http://MY.localhost:8080")));
    assert_eq!(403, status(&sut, Some("http://localhost:8080")));
}

/// external-for: ws/handler_test.go#TestCheckOriginWildcards
#[test]
fn wildcard_domain_boundaries() {
    let sut = Sut::start(&["--noauth", "--allowed_origins=*.example.com"]);
    assert_eq!(403, status(&sut, Some("https://evilexample.com")));
    assert_eq!(403, status(&sut, Some("https://example.com")));
    assert_eq!(101, status(&sut, Some("https://app.example.com")));
}

/// external-for: ws/handler_test.go#TestCheckOriginEmptyEntries
#[test]
fn empty_entries_are_ignored() {
    let sut = Sut::start(&["--noauth", "--allowed_origins=other.com, ,"]);
    assert_eq!(403, status(&sut, Some("https://example.com")));
}

// --- D-128: full origins -------------------------------------------------------

/// Whether the backend is Cabby (full origins match) or Go (they never do).
fn cabby() -> bool {
    matches!(cabby_testkit::backend(), cabby_testkit::Backend::Rust)
}

/// The `Access-Control-Allow-Origin` of a preflight request carrying `origin`.
fn allow_origin(sut: &Sut, port: u16, path: &str, origin: &str) -> Option<String> {
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let res = raw_http::request(addr, "OPTIONS", path, &[("Origin", origin), ("Connection", "close")], None)
        .unwrap_or_else(|e| {
            sut.process.propagate_pending();
            panic!("OPTIONS {path} failed: {e:#}\nSUT output:\n{}", sut.process.output())
        });
    assert_eq!(200, res.status, "OPTIONS {path}\nSUT output:\n{}", sut.process.output());
    res.header("Access-Control-Allow-Origin").map(str::to_owned)
}

/// The CORS answers of one endpoint for `secure.origin,https://app.example.com`
/// (both forms): the host pattern on both servers, the full origin on Cabby.
fn assert_cors_for_both_forms(sut: &Sut, port: u16, path: &str) {
    let allowed = |origin: &str| allow_origin(sut, port, path, origin);
    assert_eq!(Some("https://secure.origin".to_owned()), allowed("https://secure.origin"), "{path}");
    assert_eq!(Some("http://secure.origin".to_owned()), allowed("http://secure.origin"), "{path}");
    let full = allowed("https://app.example.com");
    assert_eq!(cabby().then(|| "https://app.example.com".to_owned()), full, "{path}");
    let full = allowed("HTTPS://App.Example.com:443");
    assert_eq!(cabby().then(|| "https://app.example.com:443".to_owned()), full, "{path}");
    assert_eq!(None, allowed("http://app.example.com"), "{path}");
    assert_eq!(None, allowed("https://other.example.net"), "{path}");
}

const BOTH_FORMS: &str = "--allowed_origins=secure.origin,https://app.example.com";

/// A configuration file under `target/tmp`, removed on drop.
struct ConfigFile(std::path::PathBuf);

impl ConfigFile {
    fn new(tag: &str, toml: &str) -> Self {
        let dir = cabby_testkit::workspace_root().join("target/tmp");
        std::fs::create_dir_all(&dir).expect("creating target/tmp");
        let path = dir.join(format!("conformance-{tag}-{}.toml", std::process::id()));
        std::fs::write(&path, toml).expect("writing the configuration file");
        Self(path)
    }

    fn flag(&self) -> String {
        format!("--config-path={}", self.0.display())
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// regression-for: ws/handler_test.go#TestCheckOrigin
/// note: Deviation D-128: with `--allowed_origins=https://app.example.com,http://localhost:3000`, Cabby upgrades connections from those origins (`https://app.example.com:443` too) and refuses other schemes and ports with 403; Go compares each entry with the origin's host only, so it refuses every one of them.
#[test]
fn deviation_d128_websocket_upgrades_from_full_origins() {
    let sut = Sut::start(&["--noauth", "--allowed_origins=https://app.example.com,http://localhost:3000"]);
    let upgraded = if cabby() { 101 } else { 403 };
    for origin in ["https://app.example.com", "https://app.example.com:443", "http://localhost:3000"] {
        assert_eq!(upgraded, status(&sut, Some(origin)), "{origin}");
    }
    for origin in ["http://app.example.com", "http://localhost:3001", "https://localhost:3000", "null"] {
        assert_eq!(403, status(&sut, Some(origin)), "{origin}");
    }
    assert_eq!(403, status(&sut, None));
}

/// regression-for: ws/handler_test.go#TestCheckOrigin
/// note: Deviation D-128: entries that can never match (a path, a scheme other than http or https) are each named in a `WRN ... never matches and is ignored` line with `context=config` at startup on Cabby, the server starts, and the other entries apply; Go logs nothing about them.
#[test]
fn deviation_d128_entries_that_never_match_are_warned_at_startup() {
    let sut = Sut::start(&[
        "--noauth",
        "--allowed_origins=https://app.example.com/path,example.com,ftp://files.example.com, ,https://app.example.com",
    ]);
    assert_eq!(101, status(&sut, Some("https://example.com")));
    assert_eq!(if cabby() { 101 } else { 403 }, status(&sut, Some("https://app.example.com")));
    let output = sut.process.output();
    let warnings: Vec<&str> = output.lines().filter(|l| l.contains("never matches")).collect();
    if cabby() {
        let expected = [
            "WRN allowed_origins entry \"https://app.example.com/path\" never matches and is ignored: it has a path, \
query or fragment. Fix or remove the entry to silence this warning",
            "WRN allowed_origins entry \"ftp://files.example.com\" never matches and is ignored: its scheme is not \
http or https. Fix or remove the entry to silence this warning",
        ];
        assert_eq!(expected.len(), warnings.len(), "SUT output:\n{output}");
        for (line, want) in warnings.iter().zip(expected) {
            assert!(line.contains(want) && line.contains("context=config"), "{line:?}, want {want:?}");
        }
    } else {
        assert_eq!(Vec::<&str>::new(), warnings, "SUT output:\n{output}");
    }
}

/// regression-for: sse/handler_test.go#TestSSEHandler/headers_+_CORS
/// note: Deviation D-128: SSE answers a full-origin entry's origin with `Access-Control-Allow-Origin` on Cabby, and without it on Go.
#[test]
fn deviation_d128_sse_cors_for_full_origins() {
    let sut = Sut::start(&["--noauth", "--sse", BOTH_FORMS]);
    assert_cors_for_both_forms(&sut, sut.port, "/events");
}

/// regression-for: ds/handler_test.go#TestDSHandler_GET
/// note: Deviation D-128: Durable Streams answers a full-origin entry's origin with `Access-Control-Allow-Origin` on Cabby, and without it on Go.
#[test]
fn deviation_d128_ds_cors_for_full_origins() {
    let sut = Sut::start(&["--public", "--ds", "--broker=memory", "--presets=broker", BOTH_FORMS]);
    assert_cors_for_both_forms(&sut, sut.port, "/ds/public1");
}

/// regression-for: broadcast/http_test.go#TestHttpHandler
/// note: Deviation D-128: the HTTP broadcast endpoint (`--http_broadcast_cors`) answers a full-origin entry's origin with `Access-Control-Allow-Origin` on Cabby, and without it on Go.
#[test]
fn deviation_d128_http_broadcast_cors_for_full_origins() {
    let mut sut = Sut::start(&["--noauth", "--broadcast_adapter=http", "--http_broadcast_cors", BOTH_FORMS]);
    let broadcast_addr = std::net::SocketAddr::from(([127, 0, 0, 1], sut.broadcast_port));
    sut.process.wait_listening(broadcast_addr, std::time::Duration::from_secs(10)).unwrap_or_else(|e| panic!("{e:#}"));
    assert_cors_for_both_forms(&sut, sut.broadcast_port, "/_broadcast");
}

/// regression-for: api/publish_test.go#TestPublishHandler/CORS_with_specific_hosts
/// note: Deviation D-128: the API with `cors_headers = true` and `cors_hosts = "secure.origin,https://app.example.com"` under `[api]` in the configuration file answers a full-origin entry's origin with `Access-Control-Allow-Origin` on Cabby, and without it on Go.
#[test]
fn deviation_d128_api_cors_for_full_origins() {
    let file = ConfigFile::new(
        "d128-api",
        "[api]\ncors_headers = true\ncors_hosts = \"secure.origin,https://app.example.com\"\n",
    );
    let sut = Sut::start(&["--noauth", "--api_secret=api-s3cret", &file.flag()]);
    assert_cors_for_both_forms(&sut, sut.port, "/api/publish");
}

/// regression-for: pusher/http_test.go#TestHttpHandler
/// note: Deviation D-128: the Pusher REST API (`--http_broadcast_cors`, hosts from `--allowed_origins`) answers a full-origin entry's origin with `Access-Control-Allow-Origin` on Cabby, and without it on Go.
#[test]
fn deviation_d128_pusher_cors_for_full_origins() {
    let sut = Sut::start(&[
        "--pusher_app_id=my-test-id",
        "--pusher_app_key=278d425bdf160c739803",
        "--pusher_secret=7ad3773142a6692b25b8",
        "--broadcast_adapter=http",
        "--http_broadcast_cors",
        BOTH_FORMS,
    ]);
    assert_cors_for_both_forms(&sut, sut.port, "/apps/my-test-id/events");
}
