//! Redis Streams consumer-group reader with acknowledgements, pending-entry
//! auto-claim and reconnects (upstream `redis.Streamer`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use cabby_core::logger::Logger;
use cabby_core::utils::{go_duration, nanoid};
use cabby_core::{log_debug, log_error, log_info};
use redis::aio::ConnectionLike;
use redis::{Cmd, RedisResult, Value};
use tokio_util::sync::CancellationToken;

use super::connect::{self, Commands, ConnectSpec, Signal};
use super::{RedisConfig, RedisError};

/// Handles one stream entry (field/value pairs).
pub type StreamHandler = Arc<dyn Fn(HashMap<String, String>) -> Result<(), RedisError> + Send + Sync>;

/// Upstream `StreamerOption`s.
#[derive(Clone, Default)]
pub struct StreamerOptions {
    pub block_ms: Option<i64>,
    pub consumer_name: Option<String>,
    pub handler: Option<StreamHandler>,
}

/// The read block time when none is given (ms).
const DEFAULT_BLOCK_MS: i64 = 2000;

/// The text of rueidis `ErrClosing`, returned by commands on a closed client.
const CLIENT_CLOSED: &str = "rueidis client is closing or unable to connect redis";

/// How long `shutdown` waits for the reader beyond one blocking read.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// Most entries one `XREADGROUP` takes (`COUNT`). Upstream passes no `COUNT`,
/// so after an outage one reply carries the whole backlog, which waits in this
/// consumer's pending list, where other consumers claim entries idle longer
/// than `block_ms` and handle them too (D-109). 1000 entries take about 0.2 s
/// on a local Redis; a read per 1000 adds 0.1% to the per-entry round trips.
const READ_COUNT: usize = 1000;

/// The streamer's current Redis client (upstream `Streamer.client`).
struct Client {
    conn: Commands,
    closed: AtomicBool,
}

impl Client {
    async fn query(&self, cmd: &Cmd) -> RedisResult<Value> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(closed_error());
        }
        let mut conn = self.conn.clone();
        // An error reply comes back as a value: make it the command's error,
        // as rueidis' `res.Error()` does.
        match conn.req_packed_command(cmd).await? {
            Value::ServerError(e) => Err(e.into()),
            v => Ok(v),
        }
    }

    async fn query_pipeline(&self, pipe: &redis::Pipeline) -> RedisResult<Vec<Value>> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(closed_error());
        }
        let mut conn = self.conn.clone();
        conn.req_packed_commands(pipe, 0, pipe.len()).await
    }
}

fn closed_error() -> redis::RedisError {
    redis::RedisError::from((redis::ErrorKind::Io, CLIENT_CLOSED))
}

struct Inner {
    log: Logger,
    stream: String,
    group: String,
    consumer: String,
    block_ms: i64,
    max_reconnect_attempts: i64,
    handler: StreamHandler,
    config: RedisConfig,
    spec: Mutex<Option<ConnectSpec>>,
    /// Entries whose failed handling was logged (D-148).
    failing: Mutex<FailedEntries>,
    client: Mutex<Option<Arc<Client>>>,
    ready: Signal,
    finished: Signal,
    shutdown: CancellationToken,
}

/// Redis Streams consumer-group reader with pending-entry auto-claim (upstream
/// `redis.Streamer`).
pub struct Streamer {
    inner: Arc<Inner>,
}

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64)
}

impl Streamer {
    pub fn new(stream: &str, group: &str, config: &RedisConfig, options: StreamerOptions) -> Self {
        Self::with_log(stream, group, config, options, Logger::default().with("context", "redis"))
    }

    /// [`Streamer::new`] logging with `log`'s attributes.
    pub(crate) fn with_log(
        stream: &str,
        group: &str,
        config: &RedisConfig,
        options: StreamerOptions,
        log: Logger,
    ) -> Self {
        let handler: StreamHandler = options.handler.unwrap_or_else(|| Arc::new(|_| Ok(())));
        Self {
            inner: Arc::new(Inner {
                log,
                stream: stream.to_owned(),
                group: group.to_owned(),
                consumer: options.consumer_name.unwrap_or_else(|| nanoid(6)),
                block_ms: options.block_ms.unwrap_or(DEFAULT_BLOCK_MS),
                max_reconnect_attempts: config.max_reconnect_attempts,
                handler,
                config: config.clone(),
                spec: Mutex::new(None),
                failing: Mutex::default(),
                client: Mutex::new(None),
                ready: Signal::default(),
                finished: Signal::default(),
                shutdown: CancellationToken::new(),
            }),
        }
    }

    pub fn start(&self) -> Result<(), RedisError> {
        let spec = self.inner.config.connect_spec()?;
        *self.inner.spec.lock().unwrap_or_else(|e| e.into_inner()) = Some(spec);
        let inner = Arc::clone(&self.inner);
        connect::runtime().spawn(async move { inner.run().await });
        Ok(())
    }

    pub fn shutdown(&self) -> Result<(), RedisError> {
        let inner = &self.inner;
        inner.shutdown.cancel();
        let Some(client) = inner.current_client() else { return Ok(()) };

        log_debug!(inner.log, "shutting down Redis streamer");

        let block = Duration::from_millis(inner.block_ms.max(0) as u64);
        inner.finished.wait(block + SHUTDOWN_GRACE);

        let cmd = redis::cmd("XGROUP")
            .arg("DELCONSUMER")
            .arg(&inner.stream)
            .arg(&inner.group)
            .arg(&inner.consumer)
            .to_owned();
        let c = Arc::clone(&client);
        let spec = inner.blocks_without_limit().then(|| inner.spec.lock().unwrap_or_else(|e| e.into_inner()).clone());
        let remove = async move {
            match spec.flatten() {
                // Redis runs the connection's commands in order, and the read
                // it was given waits until an entry arrives: another
                // connection removes the consumer.
                Some(spec) => {
                    let mut conn = spec.commands(Some(SHUTDOWN_GRACE)).await?;
                    cmd.query_async::<Value>(&mut conn).await
                }
                None => c.query(&cmd).await,
            }
        };
        match connect::wait_on(SHUTDOWN_GRACE, remove) {
            Some(Ok(_)) => {}
            Some(Err(e)) => log_error!(inner.log, "failed to remove Redis stream consumer", "error" => e.to_string()),
            None => log_error!(inner.log, "failed to remove Redis stream consumer", "error" => "timeout"),
        }

        client.closed.store(true, Ordering::SeqCst);
        if inner.blocks_without_limit() {
            // Closes the connection, which ends the read on Redis' side.
            inner.client.lock().unwrap_or_else(|e| e.into_inner()).take();
        }
        Ok(())
    }

    /// Waits until the consumer group is set up and reading (upstream
    /// `<-streamer.Ready()`). Returns false if `timeout` elapses first.
    pub fn wait_ready(&self, timeout: Duration) -> bool {
        self.inner.ready.wait(timeout)
    }

    /// Closes the streamer's Redis client (upstream `streamer.Client().Close()`):
    /// entries being handled can no longer be acknowledged, and the reader then
    /// reconnects up to `max_reconnect_attempts` times.
    pub fn close_client(&self) {
        if let Some(client) = self.inner.current_client() {
            client.closed.store(true, Ordering::SeqCst);
        }
    }
}

impl Drop for Streamer {
    fn drop(&mut self) {
        self.inner.shutdown.cancel();
    }
}

impl Inner {
    fn current_client(&self) -> Option<Arc<Client>> {
        self.client.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// A block time of 0: each read waits until an entry arrives.
    fn blocks_without_limit(&self) -> bool {
        self.block_ms == 0
    }

    /// How long an entry waits in a consumer's pending list before a claim
    /// pass takes it, and how often claim passes run: the read block time,
    /// or [`DEFAULT_BLOCK_MS`] for reads that block without a limit, where
    /// an idle time of 0 would take the entries other consumers are handling
    /// (D-147).
    fn claim_idle_ms(&self) -> i64 {
        if self.block_ms > 0 { self.block_ms } else { DEFAULT_BLOCK_MS }
    }

    /// How long a reply on the streamer's connection may take: a blocking
    /// read takes up to `block_ms`, so a reply that takes much longer means
    /// the connection is dead. A read without a time limit has none (TCP
    /// keepalive notices a dead connection).
    fn response_timeout(&self) -> Option<Duration> {
        (!self.blocks_without_limit())
            .then(|| Duration::from_millis(self.block_ms.max(0) as u64) + Duration::from_secs(10))
    }

    /// Upstream `initClient`: the current client, connecting if there is none.
    async fn init_client(&self) -> Result<Arc<Client>, redis::RedisError> {
        if let Some(c) = self.current_client() {
            return Ok(c);
        }
        let spec = self.spec.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(spec) = spec else { return Err(closed_error()) };
        let conn = spec.commands(self.response_timeout()).await?;
        let client = Arc::new(Client { conn, closed: AtomicBool::new(false) });
        *self.client.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&client));
        Ok(client)
    }

    async fn run(self: Arc<Self>) {
        let mut retries = Retries::default();
        'connect: loop {
            if self.shutdown.is_cancelled() {
                self.finished.set();
                return;
            }
            let connected = tokio::select! {
                biased;
                () = self.shutdown.cancelled() => {
                    self.finished.set();
                    return;
                }
                c = self.init_client() => c,
            };
            let client = match connected {
                Ok(c) => c,
                Err(e) => {
                    log_error!(self.log, "failed to connect to Redis", "error" => e.to_string());
                    if self.maybe_reconnect(&mut retries).await {
                        continue 'connect;
                    }
                    return;
                }
            };

            if retries.attempt > 0 {
                log_info!(self.log, "reconnected to Redis");
            }
            retries.attempt = 0;

            // First, create a consumer group for the stream
            let create = redis::cmd("XGROUP")
                .arg("CREATE")
                .arg(&self.stream)
                .arg(&self.group)
                .arg("$")
                .arg("MKSTREAM")
                .to_owned();
            if let Err(e) = client.query(&create).await {
                // Upstream only reacts to Redis (server) errors here.
                if e.kind() != redis::ErrorKind::Io && e.code().is_some() {
                    if e.code() == Some("BUSYGROUP") {
                        log_debug!(self.log, "Redis consumer group already exists");
                    } else {
                        log_error!(self.log, "failed to create consumer group", "error" => e.to_string());
                        if self.maybe_reconnect(&mut retries).await {
                            continue 'connect;
                        }
                        return;
                    }
                }
            }

            let claim_every = self.claim_idle_ms();
            let mut last_claimed_at: i64 = 0;
            // Where the next claim pass starts in the group's pending list.
            let mut claim_from = String::from(SCAN_START);

            self.ready.set();

            loop {
                if self.shutdown.is_cancelled() {
                    log_debug!(self.log, "stop consuming stream");
                    self.finished.set();
                    return;
                }

                if last_claimed_at + claim_every < now_ms() {
                    match self.autoclaim(&client, &claim_from).await {
                        Err(e) => {
                            log_error!(self.log, "failed to claim from Redis stream", "error" => e.to_string());
                            if self.maybe_reconnect(&mut retries).await {
                                continue 'connect;
                            }
                            return;
                        }
                        Ok((next, reclaimed)) => {
                            last_claimed_at = now_ms();
                            claim_from = next;
                            if !reclaimed.is_empty() {
                                log_debug!(self.log, "reclaimed messages", "size" => reclaimed.len());
                                self.handle_range(&client, reclaimed).await;
                            }
                        }
                    }
                }

                let read = if self.blocks_without_limit() {
                    // Only an entry ends such a read: shutdown doesn't wait for it.
                    tokio::select! {
                        biased;
                        () = self.shutdown.cancelled() => continue,
                        r = self.read(&client) => r,
                    }
                } else {
                    self.read(&client).await
                };
                match read {
                    Err(e) => {
                        log_error!(self.log, "failed to read from Redis stream", "error" => e.to_string());
                        if self.maybe_reconnect(&mut retries).await {
                            continue 'connect;
                        }
                        return;
                    }
                    Ok(messages) => {
                        retries.failures = 0;
                        self.handle_range(&client, messages).await;
                    }
                }
            }
        }
    }

    async fn read(&self, client: &Client) -> RedisResult<Vec<Entry>> {
        let reply = client.query(&self.read_command()).await?;
        Ok(stream_entries(&reply, &self.stream))
    }

    fn read_command(&self) -> Cmd {
        redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(&self.group)
            .arg(&self.consumer)
            .arg("COUNT")
            .arg(READ_COUNT)
            .arg("BLOCK")
            .arg(self.block_ms)
            .arg("STREAMS")
            .arg(&self.stream)
            .arg(">")
            .to_owned()
    }

    /// One claim pass from `start`; returns where the next pass starts and
    /// the entries claimed.
    async fn autoclaim(&self, client: &Client, start: &str) -> RedisResult<(String, Vec<Entry>)> {
        claimed(client.query(&self.claim_command(start)).await?)
    }

    fn claim_command(&self, start: &str) -> Cmd {
        redis::cmd("XAUTOCLAIM")
            .arg(&self.stream)
            .arg(&self.group)
            .arg(&self.consumer)
            .arg(self.claim_idle_ms().to_string())
            .arg(start)
            .to_owned()
    }

    async fn handle_range(&self, client: &Client, messages: Vec<Entry>) {
        for (id, fields) in messages {
            log_debug!(self.log, "received message");
            match (self.handler)(fields) {
                Ok(()) => {
                    let mut pipe = redis::pipe();
                    pipe.cmd("XACK").arg(&self.stream).arg(&self.group).arg(&id);
                    pipe.cmd("XDEL").arg(&self.stream).arg(&id);
                    self.failing.lock().unwrap_or_else(|e| e.into_inner()).handled(&id);
                    match client.query_pipeline(&pipe).await {
                        Ok(replies) => {
                            if let Some(Value::ServerError(e)) = replies.first() {
                                log_error!(self.log, "failed to ack message", "error" => e.to_string());
                            }
                        }
                        Err(e) => log_error!(self.log, "failed to ack message", "error" => e.to_string()),
                    }
                }
                Err(e) => {
                    if self.failing.lock().unwrap_or_else(|e| e.into_inner()).failed(&id) {
                        log_error!(self.log, "Redis stream handler failed", "error" => e.0);
                    } else {
                        log_debug!(self.log, "Redis stream handler failed again", "id" => id, "error" => e.0);
                    }
                }
            }
        }
    }

    /// Upstream `maybeReconnect`: false when the reader must stop (attempts
    /// exceeded or shutdown).
    async fn maybe_reconnect(&self, retries: &mut Retries) -> bool {
        if retries.attempt >= self.max_reconnect_attempts {
            self.finished.set();
            log_error!(self.log, "failed to reconnect to Redis: attempts exceeded");
            return false;
        }

        retries.attempt += 1;
        retries.failures = retries.failures.saturating_add(1);

        let delay = connect::next_retry(retries.step());

        log_info!(self.log, &format!("next Redis reconnect attempt in {}", go_duration(delay)));
        tokio::select! {
            () = tokio::time::sleep(delay) => {}
            () = self.shutdown.cancelled() => {
                self.finished.set();
                return false;
            }
        }

        log_info!(self.log, "reconnecting to Redis...");

        if let Some(old) = self.client.lock().unwrap_or_else(|e| e.into_inner()).take() {
            old.closed.store(true, Ordering::SeqCst);
        }
        true
    }
}

/// The most entries [`FailedEntries`] remembers.
const MAX_FAILED_ENTRIES: usize = 10_000;

/// The entries whose failed handling was logged. An entry that isn't
/// acknowledged stays pending and is claimed again at every pass; its
/// failure is logged at error level once, and at debug level after that, so
/// an entry that fails every time (no `payload` field) gives one error
/// record instead of one per pass. An entry handled at last is forgotten.
/// Past [`MAX_FAILED_ENTRIES`], the set starts over.
#[derive(Debug, Default)]
struct FailedEntries(std::collections::HashSet<String>);

impl FailedEntries {
    /// Records a failure of entry `id`; true when it is its first.
    fn failed(&mut self, id: &str) -> bool {
        if self.0.contains(id) {
            return false;
        }
        if self.0.len() >= MAX_FAILED_ENTRIES {
            self.0.clear();
        }
        self.0.insert(id.to_owned())
    }

    /// Entry `id` was handled.
    fn handled(&mut self, id: &str) {
        self.0.remove(id);
    }
}

/// The most [`connect::next_retry`] step for failures on a connection that
/// opens (8 to 16 s).
const MAX_FAILURE_STEP: u32 = 3;

/// The reader's reconnect counters.
#[derive(Debug, Default)]
struct Retries {
    /// Reconnect attempts since a connection last opened (upstream
    /// `reconnectAttempt`), limited by `max_reconnect_attempts`.
    attempt: i64,
    /// Failures in a row since a read last succeeded: failed connections,
    /// group creations, claims and reads. A read returns within the block
    /// time when the consumer works, so it is the one that resets them.
    failures: u32,
}

impl Retries {
    /// The [`connect::next_retry`] step before the next attempt: upstream's
    /// (`attempt - 1`), or more after failures on connections that open, up
    /// to [`MAX_FAILURE_STEP`].
    ///
    /// Upstream counts attempts from the last connection that opened, so when
    /// the connection opens and a command fails every time (a value of
    /// another type at the stream key, a command the Redis user may not
    /// run), it reconnects every 250 ms and logs four records each time,
    /// without end. Here the delay grows as it does while Redis can't be
    /// reached; the first retry after a read that worked is still 250 ms
    /// (D-111).
    fn step(&self) -> u32 {
        let since_connect = u32::try_from(self.attempt - 1).unwrap_or(0);
        since_connect.max(self.failures.saturating_sub(1).min(MAX_FAILURE_STEP))
    }
}

type Entry = (String, HashMap<String, String>);

fn text(v: &Value) -> Option<String> {
    match v {
        Value::BulkString(b) => Some(String::from_utf8_lossy(b).into_owned()),
        Value::SimpleString(s) => Some(s.clone()),
        Value::Int(i) => Some(i.to_string()),
        Value::Okay => Some("OK".to_owned()),
        _ => None,
    }
}

/// The ID a claim pass starts from to scan the pending list from its start;
/// `XAUTOCLAIM` returns it as the cursor once it has scanned to the end.
const SCAN_START: &str = "0-0";

/// An `XAUTOCLAIM` reply: `[cursor, entries, deleted IDs]` (the third
/// element since Redis 7: entries no longer in the stream, which Redis has
/// already removed from the pending list). Returns the cursor, where the
/// next pass starts, and the claimed entries.
///
/// Upstream starts every pass at `0-0`: when the first 100 entries it claims
/// stay pending (their handling fails), every pass claims those again and
/// never reaches the entries after them (D-110).
fn claimed(reply: Value) -> RedisResult<(String, Vec<Entry>)> {
    match reply {
        Value::Nil => Ok((SCAN_START.to_owned(), Vec::new())),
        Value::Array(items) => {
            if items.len() < 2 {
                return Err(redis::RedisError::from((
                    redis::ErrorKind::Parse,
                    "autoclaim failed",
                    format!("got {} elements, wanted 2", items.len()),
                )));
            }
            let next = text(&items[0]).unwrap_or_else(|| SCAN_START.to_owned());
            Ok((next, entries(&items[1])))
        }
        other => Err(redis::RedisError::from((
            redis::ErrorKind::Parse,
            "autoclaim failed",
            format!("unexpected reply {other:?}"),
        ))),
    }
}

/// `[[id, [field, value, ...]], ...]` (nil entries, deleted meanwhile, are skipped).
fn entries(v: &Value) -> Vec<Entry> {
    let Value::Array(items) = v else { return Vec::new() };
    items
        .iter()
        .filter_map(|item| {
            let Value::Array(pair) = item else { return None };
            let id = text(pair.first()?)?;
            let mut fields = HashMap::new();
            match pair.get(1) {
                Some(Value::Array(kv)) => {
                    for chunk in kv.chunks(2) {
                        if let [k, v] = chunk
                            && let (Some(k), Some(v)) = (text(k), text(v))
                        {
                            fields.insert(k, v);
                        }
                    }
                }
                Some(Value::Map(kv)) => {
                    for (k, v) in kv {
                        if let (Some(k), Some(v)) = (text(k), text(v)) {
                            fields.insert(k, v);
                        }
                    }
                }
                _ => return None,
            }
            Some((id, fields))
        })
        .collect()
}

/// The entries of `stream` in an `XREADGROUP` reply (RESP2 array or RESP3 map).
fn stream_entries(reply: &Value, stream: &str) -> Vec<Entry> {
    match reply {
        Value::Array(streams) => streams
            .iter()
            .find_map(|s| match s {
                Value::Array(pair) if pair.first().and_then(text).as_deref() == Some(stream) => {
                    pair.get(1).map(entries)
                }
                _ => None,
            })
            .unwrap_or_default(),
        Value::Map(streams) => streams
            .iter()
            .find_map(|(k, v)| (text(k).as_deref() == Some(stream)).then(|| entries(v)))
            .unwrap_or_default(),
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec())
    }

    #[test]
    fn parses_xreadgroup_replies() {
        let reply = Value::Array(vec![Value::Array(vec![
            bulk("s"),
            Value::Array(vec![Value::Array(vec![bulk("1-0"), Value::Array(vec![bulk("payload"), bulk("x")])])]),
        ])]);
        let got = stream_entries(&reply, "s");
        assert_eq!(1, got.len());
        assert_eq!("1-0", got[0].0);
        assert_eq!(Some("x"), got[0].1.get("payload").map(String::as_str));
        assert!(stream_entries(&Value::Nil, "s").is_empty());
        assert!(stream_entries(&reply, "other").is_empty());
    }

    #[test]
    fn skips_deleted_entries() {
        let list = Value::Array(vec![Value::Nil, Value::Array(vec![bulk("2-0"), Value::Nil])]);
        assert!(entries(&list).is_empty());
    }

    fn args(cmd: &Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|a| match a {
                redis::Arg::Simple(b) => String::from_utf8_lossy(b).into_owned(),
                _ => "<cursor>".to_owned(),
            })
            .collect()
    }

    fn streamer() -> Streamer {
        let options = StreamerOptions { block_ms: Some(500), consumer_name: Some("c1".to_owned()), handler: None };
        Streamer::new("s", "g", &RedisConfig::new(), options)
    }

    /// A reader shut down while it connects stops at once: here its server
    /// never answers the cluster probe (`CLUSTER SLOTS`), on a connection
    /// that waits for replies without a time limit (a block time of 0). It
    /// used to go on waiting for the answer after the shutdown.
    #[test]
    fn a_reader_shut_down_while_it_connects_stops_at_once() {
        let server = super::super::sentinel_tests::Fake::start_with(None, &["CLUSTER"]);
        let config = RedisConfig { url: format!("redis://{}?dial_timeout=30s", server.addr), ..RedisConfig::new() };
        let options = StreamerOptions { block_ms: Some(0), consumer_name: Some("c1".to_owned()), handler: None };
        let streamer = Streamer::new("s", "g", &config, options);
        streamer.start().unwrap();
        std::thread::sleep(Duration::from_millis(300));
        streamer.shutdown().unwrap();
        assert!(streamer.inner.finished.wait(Duration::from_secs(2)), "the reader is still connecting");
    }

    /// Pins D-109: a read takes at most 1000 entries.
    #[test]
    fn deviation_d109_reads_are_bounded() {
        assert_eq!(
            ["XREADGROUP", "GROUP", "g", "c1", "COUNT", "1000", "BLOCK", "500", "STREAMS", "s", ">"],
            args(&streamer().inner.read_command()).as_slice()
        );
    }

    /// A claim pass takes entries idle for the read block time; with reads
    /// that block without a limit (a block time of 0), entries idle for 2 s,
    /// and passes run at most every 2 s. An idle time of 0 took the entries
    /// other consumers were handling, before every read.
    #[test]
    fn claims_with_reads_without_a_time_limit_take_idle_entries_only() {
        let with = |block_ms| {
            let options =
                StreamerOptions { block_ms: Some(block_ms), consumer_name: Some("c1".to_owned()), handler: None };
            Streamer::new("s", "g", &RedisConfig::new(), options)
        };
        let claim = |block_ms| args(&with(block_ms).inner.claim_command("0-0"));
        assert_eq!(["XAUTOCLAIM", "s", "g", "c1", "2000", "0-0"], claim(0).as_slice());
        assert_eq!(2000, with(0).inner.claim_idle_ms());
        assert_eq!(["XAUTOCLAIM", "s", "g", "c1", "500", "0-0"], claim(500).as_slice());
        assert_eq!(500, with(500).inner.claim_idle_ms());
    }

    /// Pins D-110: the cursor of a claim pass is where the next one starts;
    /// deleted IDs (Redis 7) are not entries.
    #[test]
    fn deviation_d110_claim_passes_continue_at_the_cursor() {
        let entry = |id: &str| Value::Array(vec![bulk(id), Value::Array(vec![bulk("payload"), bulk("x")])]);
        let reply = Value::Array(vec![
            bulk("7-0"),
            Value::Array(vec![entry("5-0"), entry("6-0")]),
            Value::Array(vec![bulk("4-0")]),
        ]);
        let (next, got) = claimed(reply).unwrap();
        assert_eq!("7-0", next);
        assert_eq!(vec!["5-0", "6-0"], got.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>());

        // At the end of the pending list the cursor is `0-0`: the next pass starts over.
        let (next, got) = claimed(Value::Array(vec![bulk("0-0"), Value::Array(vec![]), Value::Array(vec![])])).unwrap();
        assert_eq!(("0-0", 0), (next.as_str(), got.len()));
        let (next, got) = claimed(Value::Nil).unwrap();
        assert_eq!(("0-0", 0), (next.as_str(), got.len()));
        assert!(claimed(Value::Array(vec![bulk("0-0")])).is_err());
    }

    /// Redis 6.2's `XAUTOCLAIM` reply (taken from `redis:6.2-alpine`, 6.2.24,
    /// after `XDEL` of a pending entry): two elements, and the deleted entry
    /// is a bare nil among the claimed ones. It is skipped; Redis 6.2 keeps
    /// it in the pending list and returns it as nil at every pass.
    #[test]
    fn redis_6_2_claim_replies_skip_deleted_entries() {
        let entry = Value::Array(vec![bulk("2-0"), Value::Array(vec![bulk("payload"), bulk("b")])]);
        let reply = Value::Array(vec![bulk("0-0"), Value::Array(vec![Value::Nil, entry])]);
        let (next, got) = claimed(reply).unwrap();
        assert_eq!("0-0", next);
        assert_eq!(vec!["2-0"], got.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>());
        assert_eq!(Some("b"), got[0].1.get("payload").map(String::as_str));
    }

    /// Pins D-148: a failure is logged once per entry until it is handled.
    #[test]
    fn deviation_d148_failures_are_logged_once_per_entry() {
        let mut failing = FailedEntries::default();
        assert!(failing.failed("1-0"));
        assert!(!failing.failed("1-0"));
        assert!(failing.failed("2-0"));
        failing.handled("1-0");
        assert!(failing.failed("1-0"), "an entry handled and failing again is logged again");
        for i in 0..MAX_FAILED_ENTRIES {
            failing.failed(&format!("{i}-1"));
        }
        assert!(failing.0.len() <= MAX_FAILED_ENTRIES);
    }

    /// Pins D-111: the retry step after `failures` in a row, when each
    /// reconnect opens a connection (`attempt` 1) and when none opens.
    #[test]
    fn deviation_d111_retry_steps() {
        let step = |attempt, failures| Retries { attempt, failures }.step();
        // A failure after a read that worked: 250 ms, as upstream.
        assert_eq!(0, step(1, 1));
        // Commands keep failing on connections that open: the delay grows up to 8-16 s.
        assert_eq!([0, 1, 2, 3, 3, 3], [1, 2, 3, 4, 5, 6].map(|f| step(1, f)));
        // Redis can't be reached: upstream's steps (both counters grow).
        assert_eq!([0, 1, 2, 3, 4, 5], [1, 2, 3, 4, 5, 6].map(|n| step(n, n as u32)));
        // Connections fail after commands failed on one that opened.
        assert_eq!(3, step(2, 6));
        assert_eq!(4, step(5, 9));
    }
}
