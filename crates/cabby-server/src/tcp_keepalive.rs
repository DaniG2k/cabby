//! TCP keep-alive as Go's `net` package sets it (`net.KeepAliveConfig`),
//! shared by the HTTP server's accepted sockets and the connections to Redis.

use std::time::Duration;

pub(crate) use redis::io::tcp::socket2;

/// Go's keep-alive idle time and probe interval when none is configured
/// (`net.defaultTCPKeepAliveIdle`, `net.defaultTCPKeepAliveInterval`): a
/// listener's accepted connections get both.
pub(crate) const GO_KEEPALIVE: Duration = Duration::from_secs(15);

/// How many unanswered probes Go lets pass before the connection is dropped
/// (`net.defaultTCPKeepAliveCount`).
const GO_KEEPALIVE_COUNT: u32 = 9;

/// Keep-alive probes after `idle` without traffic, then one every `interval`,
/// and the connection dropped after Go's count of unanswered probes. Linux and
/// macOS get all three; elsewhere the interval and the count stay the
/// system's.
pub(crate) const fn go_keepalive(idle: Duration, interval: Duration) -> socket2::TcpKeepalive {
    let keepalive = socket2::TcpKeepalive::new().with_time(idle);
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let keepalive = keepalive.with_interval(interval).with_retries(GO_KEEPALIVE_COUNT);
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let _ = interval;
    keepalive
}
