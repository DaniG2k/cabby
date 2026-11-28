//! upstream file: ws/handler_test.go
//!
//! Upstream builds an `httptest` request and sets its `Origin` header; here the
//! header value is passed directly (`None` when the request has no header).

use cabby_testkit::reference::ws::check_origin;

/// upstream: ws/handler_test.go#TestCheckOriginWithoutHeader
#[test]
fn test_check_origin_without_header() {
    let req = None;

    let mut allowed_origins = "";
    assert!(check_origin(allowed_origins, req));

    allowed_origins = "secure.origin";
    assert!(!check_origin(allowed_origins, req));
}

/// upstream: ws/handler_test.go#TestCheckOrigin
#[test]
fn test_check_origin() {
    let mut req = Some("http://my.localhost:8080");

    let mut allowed_origins = "";
    assert!(check_origin(allowed_origins, req));

    allowed_origins = "my.localhost:8080";
    assert!(check_origin(allowed_origins, req));

    allowed_origins = "MY.localhost:8080";
    assert!(check_origin(allowed_origins, req));

    allowed_origins = "localhost:8080";
    assert!(!check_origin(allowed_origins, req));

    allowed_origins = "*.localhost:8080";
    assert!(check_origin(allowed_origins, req));

    allowed_origins = "secure.origin,my.localhost:8080";
    assert!(check_origin(allowed_origins, req));

    allowed_origins = "secure.origin,*.localhost:8080";
    assert!(check_origin(allowed_origins, req));

    req = Some("http://MY.localhost:8080");
    assert!(check_origin(allowed_origins, req));
}

/// upstream: ws/handler_test.go#TestCheckOriginWildcards
#[test]
fn test_check_origin_wildcards() {
    let mut req = Some("https://evilexample.com");
    assert!(!check_origin("*example.com", req));
    assert!(!check_origin("*.example.com", req));
    assert!(check_origin("*", req));

    req = Some("https://example.com");
    assert!(check_origin("*example.com", req));
    assert!(!check_origin("*.example.com", req));

    req = Some("https://app.example.com");
    assert!(check_origin("*example.com", req));
    assert!(check_origin("*.example.com", req));
}

/// upstream: ws/handler_test.go#TestCheckOriginEmptyEntries
#[test]
fn test_check_origin_empty_entries() {
    let req = Some("https://example.com");

    assert!(check_origin("example.com,", req));
    assert!(!check_origin("other.com, ,", req));
}

/// regression-for: ws/handler_test.go#TestCheckOrigin
/// note: Deviation D-128: an entry written as a full origin (`https://app.example.com`, `http://localhost:8000`) is compared with the origin's scheme, host and port on Cabby, and a host pattern with the origin's host and port whatever the scheme, as on Go. Go compares every entry with the origin's host, so an entry with a scheme never matches there.
#[test]
fn deviation_d128_full_origin_entries() {
    let full = |origins: &str, origin: &str| check_origin(origins, Some(origin));
    let cabby = matches!(cabby_testkit::backend(), cabby_testkit::Backend::Rust);

    assert_eq!(cabby, full("https://app.example.com", "https://app.example.com"));
    assert_eq!(cabby, full("https://app.example.com/", "https://app.example.com:443"));
    assert_eq!(cabby, full("http://localhost:8000", "http://localhost:8000"));
    assert_eq!(cabby, full("secure.origin,HTTPS://*.Example.com", "https://APP.example.com"));
    assert_eq!(cabby, full("http://[::1]:3000", "http://[::1]:3000"));

    // Refused on both.
    assert!(!full("https://app.example.com", "http://app.example.com"));
    assert!(!full("http://localhost:8000", "http://localhost:8001"));
    assert!(!full("https://app.example.com/path", "https://app.example.com"));
    assert!(!full("ftp://files.example.com", "ftp://files.example.com"));
    assert!(!check_origin("https://app.example.com", None));

    // Host patterns, as on Go: any scheme, the port as written.
    assert!(full("app.example.com", "http://app.example.com"));
    assert!(full("app.example.com", "https://app.example.com"));
    assert!(!full("app.example.com", "https://app.example.com:443"));
    assert!(full("localhost:8000,https://app.example.com", "http://localhost:8000"));
}
