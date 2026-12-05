//! Node and disconnect queue settings (upstream `node/config.go` and the config
//! half of `node/disconnect_queue.go`).

use cabby_core::logger::TomlError;
use cabby_core::toml_config::{self, toml_quote};

/// Invoke the Disconnect callback for every session.
pub const DISCONNECT_MODE_ALWAYS: &str = "always";
/// Invoke it when the application declared interest (upstream default).
pub const DISCONNECT_MODE_AUTO: &str = "auto";
/// Never invoke it.
pub const DISCONNECT_MODE_NEVER: &str = "never";

/// Upstream `DISCONNECT_MODES`.
pub const DISCONNECT_MODES: [&str; 3] = [DISCONNECT_MODE_ALWAYS, DISCONNECT_MODE_AUTO, DISCONNECT_MODE_NEVER];

/// General node settings (upstream `node.Config`, TOML table `[app]`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Config {
    /// `disconnect_mode`: when to invoke the Disconnect callback.
    pub disconnect_mode: String,
    /// `shutdown_disconnect_gopool_size`: workers for disconnect calls on shutdown.
    pub shutdown_disconnect_pool_size: i64,
    /// `ping_interval` (seconds).
    pub ping_interval: i64,
    /// `stats_refresh_interval` (seconds).
    pub stats_refresh_interval: i64,
    /// `broadcast_gopool_size`: the hub's worker pool size.
    pub hub_gopool_size: i64,
    /// `ping_timestamp_precision`: `s`, `ms` or `ns`.
    pub ping_timestamp_precision: String,
    /// `pong_timeout` (seconds, 0 disables).
    pub pong_timeout: i64,
    /// `enable_native_ping`.
    pub enable_native_ping: bool,
    /// `shutdown_timeout` (seconds).
    pub shutdown_timeout: i64,
    /// `shutdown_delay` (seconds).
    pub shutdown_delay: i64,
    /// `shutdown_drain_window` (seconds, Cabby only; 0 or less: none): after
    /// `shutdown_delay`, the sessions close over this window, each at a
    /// uniformly random time within it.
    pub shutdown_drain_window: i64,
    /// `whisper_compat_0_5` (Cabby only, for upgrading from Cabby 0.5): this
    /// node publishes a whisper in the form Cabby 0.5 servers deliver (a
    /// broadcast to its stream, which they hand to every subscriber but the
    /// sender), marked as a whisper, so newer servers still deliver it only to
    /// the subscriptions that take whispers on the stream. Off: a whisper
    /// travels as the `whisper` command, which Cabby 0.5 servers ignore.
    pub whisper_compat_0_5: bool,
    /// `max_subscriptions_per_session` (Cabby only, D-200): the most
    /// subscriptions a session holds; 0 is no limit.
    pub max_subscriptions_per_session: i64,
    /// `client_command_rate` (Cabby only, D-200): the commands a client may
    /// send per second (subscribe, unsubscribe, perform, history, presence,
    /// join, leave); 0 is no limit.
    pub client_command_rate: i64,
    /// `client_command_burst` (Cabby only, D-200): the commands a client may
    /// send at once; 0 is `client_command_rate`.
    pub client_command_burst: i64,
    /// `whisper_rate` (Cabby only, D-200): the whispers (Pusher client
    /// events) a client may send per second; 0 is no limit.
    pub whisper_rate: i64,
    /// `whisper_burst` (Cabby only, D-200): the whispers a client may send at
    /// once; 0 is `whisper_rate`.
    pub whisper_burst: i64,
}

cabby_core::toml_section!(Config, "node.Config" {
    "disconnect_mode" => disconnect_mode,
    "shutdown_disconnect_gopool_size" => shutdown_disconnect_pool_size,
    "ping_interval" => ping_interval,
    "stats_refresh_interval" => stats_refresh_interval,
    "broadcast_gopool_size" => hub_gopool_size,
    "ping_timestamp_precision" => ping_timestamp_precision,
    "pong_timeout" => pong_timeout,
    "enable_native_ping" => enable_native_ping,
    "shutdown_timeout" => shutdown_timeout,
    "shutdown_delay" => shutdown_delay,
    "shutdown_drain_window" => shutdown_drain_window,
    "whisper_compat_0_5" => whisper_compat_0_5,
    "max_subscriptions_per_session" => max_subscriptions_per_session,
    "client_command_rate" => client_command_rate,
    "client_command_burst" => client_command_burst,
    "whisper_rate" => whisper_rate,
    "whisper_burst" => whisper_burst,
});

impl Config {
    /// Defaults (upstream `node.NewConfig`).
    pub fn new() -> Self {
        Self {
            ping_interval: 3,
            stats_refresh_interval: 5,
            hub_gopool_size: 16,
            shutdown_disconnect_pool_size: 16,
            ping_timestamp_precision: "s".to_owned(),
            disconnect_mode: DISCONNECT_MODE_AUTO.to_owned(),
            shutdown_timeout: 30,
            ..Default::default()
        }
    }

    /// Renders the annotated TOML section (upstream `Config.ToToml`).
    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Server-to-client heartbeat interval (seconds)\n");
        out.push_str(&format!("ping_interval = {}\n", self.ping_interval));
        out.push_str("# Timestamp format for ping messages (s, ms, or ns)\n");
        out.push_str(&format!("ping_timestamp_precision = {}\n", toml_quote(&self.ping_timestamp_precision)));
        out.push_str("# Client-to-server pong timeout (seconds)\n");
        if self.pong_timeout == 0 {
            out.push_str("# pong_timeout = 6\n");
        } else {
            out.push_str(&format!("pong_timeout = {}\n", self.pong_timeout));
        }
        // Upstream writes the setting on the comment line (no newline) and comments
        // it out when enabled; kept byte for byte.
        out.push_str("# Enable native ping/pong mechanism (e.g., WebSocket PING/PONG frames)");
        if self.enable_native_ping {
            out.push_str("# enable_native_ping = true\n");
        } else {
            out.push_str("enable_native_ping = true\n");
        }
        out.push_str("# Define when to invoke Disconnect RPC callback\n");
        out.push_str(&format!("disconnect_mode = {}\n", toml_quote(&self.disconnect_mode)));
        out.push_str("# Graceful shutdown period (seconds)\n");
        out.push_str(&format!("shutdown_timeout = {}\n", self.shutdown_timeout));
        out.push_str(
            "# After shutdown_delay, close the connections over this many seconds, each at a random time (Cabby only)\n",
        );
        if self.shutdown_drain_window == 0 {
            out.push_str("# shutdown_drain_window = 0\n");
        } else {
            out.push_str(&format!("shutdown_drain_window = {}\n", self.shutdown_drain_window));
        }
        out.push_str("# How often to refresh system-wide metrics (seconds)\n");
        out.push_str(&format!("stats_refresh_interval = {}\n", self.stats_refresh_interval));
        out.push_str("# The number of Go routines to use for broadcasting (server-to-client fan-out)\n");
        out.push_str(&format!("broadcast_gopool_size = {}\n", self.hub_gopool_size));
        out.push_str("# The number of Go routines to use for Disconnect RPC calls on shutdown\n");
        out.push_str(&format!("shutdown_disconnect_gopool_size = {}\n", self.shutdown_disconnect_pool_size));
        out.push_str(
            "# While upgrading from Cabby 0.5: also send whispers in the form Cabby 0.5 servers deliver (Cabby only)\n",
        );
        out.push_str(if self.whisper_compat_0_5 {
            "whisper_compat_0_5 = true\n"
        } else {
            "# whisper_compat_0_5 = true\n"
        });
        for (comment, key, value, example) in [
            (
                "The most subscriptions a session holds; 0: no limit",
                "max_subscriptions_per_session",
                self.max_subscriptions_per_session,
                100,
            ),
            ("Commands a client may send per second; 0: no limit", "client_command_rate", self.client_command_rate, 50),
            ("Commands a client may send at once; 0: the rate", "client_command_burst", self.client_command_burst, 100),
            ("Whispers a client may send per second; 0: no limit", "whisper_rate", self.whisper_rate, 10),
            ("Whispers a client may send at once; 0: the rate", "whisper_burst", self.whisper_burst, 20),
        ] {
            out.push_str(&format!("# {comment} (Cabby only)\n"));
            if value == 0 {
                out.push_str(&format!("# {key} = {example}\n"));
            } else {
                out.push_str(&format!("{key} = {value}\n"));
            }
        }
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn merge_toml(&mut self, toml: &str) -> Result<(), TomlError> {
        toml_config::decode(self, toml).map_err(|e| TomlError(e.0))?;
        Ok(())
    }
}

/// Disconnect queue settings (upstream `node.DisconnectQueueConfig`, TOML table
/// `[disconnector]`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DisconnectQueueConfig {
    /// `rate`: max Disconnect calls per second (shared by all workers).
    pub rate: i64,
    /// `workers_num`: concurrent Disconnect calls.
    pub workers_num: i64,
    /// Deprecated channel buffer size (upstream `Backlog`, no TOML tag).
    pub backlog: i64,
    /// `max_backlog`: queued calls beyond this are discarded (0: unlimited).
    pub max_backlog: i64,
    /// Deprecated (upstream `ShutdownTimeout`, no TOML tag).
    pub shutdown_timeout: i64,
}

// Untagged upstream fields decode by their Go names (case-insensitively).
cabby_core::toml_section!(DisconnectQueueConfig, "node.DisconnectQueueConfig" {
    "Rate" => rate,
    "workers_num" => workers_num,
    "Backlog" => backlog,
    "max_backlog" => max_backlog,
    "ShutdownTimeout" => shutdown_timeout,
});

/// The largest disconnect rate (calls per second), upstream `MaxDisconnectRate`
/// (`int(time.Second)`: a period of one nanosecond).
pub const MAX_DISCONNECT_RATE: i64 = 1_000_000_000;

impl DisconnectQueueConfig {
    /// Upstream `DisconnectQueueConfig.Validate`: the rate must be between 1
    /// and [`MAX_DISCONNECT_RATE`].
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=MAX_DISCONNECT_RATE).contains(&self.rate) {
            return Err(format!("disconnect rate must be between 1 and {MAX_DISCONNECT_RATE}, got {}", self.rate));
        }
        Ok(())
    }

    /// Defaults (upstream `NewDisconnectQueueConfig`).
    pub fn new() -> Self {
        Self { rate: 100, workers_num: 4, max_backlog: 8192, ..Default::default() }
    }

    /// Renders the annotated TOML section (upstream `DisconnectQueueConfig.ToToml`).
    pub fn to_toml(&self) -> String {
        let mut out = String::new();
        out.push_str("# Limit the number of Disconnect RPC calls per second\n");
        out.push_str(&format!("rate = {}\n", self.rate));
        out.push_str("# The number of concurrent Disconnect RPC calls\n");
        out.push_str(&format!("workers_num = {}\n", self.workers_num));
        out.push_str("# Max queue size for disconnect requests (new items are discarded when the limit is reached)\n");
        out.push_str(&format!("max_backlog = {}\n", self.max_backlog));
        out.push('\n');
        out
    }

    /// Decodes TOML over the current values (upstream `toml.Decode(s, &conf)`).
    pub fn merge_toml(&mut self, toml: &str) -> Result<(), TomlError> {
        toml_config::decode(self, toml).map_err(|e| TomlError(e.0))?;
        Ok(())
    }
}
