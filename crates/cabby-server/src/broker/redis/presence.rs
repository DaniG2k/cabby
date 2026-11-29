//! Presence in Redis (deviation D-143): one member list per stream for every
//! node on the same Redis, with the memory broker's rules.
//!
//! Per stream, in the stream's hash tag (one Redis Cluster slot, with its
//! history):
//!
//! * `<prefix>:{s:<stream>}:pinfo`: a hash, presence ID -> info (JSON, the
//!   latest join's, as the memory broker lists it).
//! * `<prefix>:{s:<stream>}:prefs`: a hash, presence ID -> its number of
//!   sessions in the stream.
//! * `<prefix>:{s:<stream>}:psids`: a hash, session ID -> presence ID.
//! * `<prefix>:{s:<stream>}:pdl`: a sorted set, session ID -> deadline (unix
//!   milliseconds on the Redis clock of the stream's node).
//!
//! A join or touch gives the four keys a TTL of `2 x presence_ttl + 60 s`,
//! and Redis deletes them when they are empty.
//!
//! A join is reported by the one script call that takes a presence ID's
//! count from 0 to 1, a leave by the one call (a removal or an expiry) that
//! takes it from 1 to 0 and deletes its info. The scripts of a stream run
//! atomically on its node, so the joins and leaves of an ID alternate, each
//! reported once in the cluster, by the node that ran the call.
//!
//! Expiry: the index `<prefix>:{presence}:due` (a sorted set in its own slot)
//! holds, for every stream with presence, a time no later than the stream's
//! earliest deadline; `<prefix>:{presence}:ver` a version per stream, changed
//! by each join (from the counter `<prefix>:{presence}:seq`). Every node runs
//! an expiry pass each second: one script on the index claims the streams
//! that are due (their time moves a lease ahead, so one node at a time works
//! on a stream), one script per stream removes the sessions whose deadline
//! has passed and returns the leaves and the next deadline, and one script
//! on the index records it (or forgets the stream when it is empty and no
//! join changed its version meanwhile). No script touches two slots; touches
//! never write the index (they only move deadlines later).
//!
//! Each node remembers its own sessions' presence: a touch only queues the
//! session (no round trip on the caller's thread), and a background thread
//! sends the queued touches in batches. A session whose presence is missing
//! at its touch (Redis lost it, or it expired while Redis was unreachable) is
//! added again, and its join reported again.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex, TryLockError};
use std::time::{Duration, Instant};

use cabby_core::broker::{BrokerError, PresenceInfoOptions, Presenter};
use cabby_core::common::{PRESENCE_INFO_TYPE, PRESENCE_JOIN_TYPE, PRESENCE_LEAVE_TYPE, PresenceEvent, PresenceInfo};
use cabby_core::log_debug;
use redis::Value;

use super::{Call, Inner, Keys, Lua, Mode, REPORT_GRACE, bytes, err, int, items, lock, log, text, unexpected};

/// The current time on the Redis clock, in unix milliseconds.
macro_rules! now_ms_lua {
    () => {
        r#"
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
"#
    };
}

/// A session joins. KEYS: pinfo, prefs, psids, pdl. ARGV: session, presence
/// ID, info, TTL (ms), key lifetime (ms). Returns -1 when the session is in
/// the stream with another ID (nothing changes), 1 when the ID is new to the
/// stream, 0 otherwise.
pub(crate) const JOIN_LUA: &str = concat!(
    now_ms_lua!(),
    r#"
local old = redis.call('HGET', KEYS[3], ARGV[1])
if old and old ~= ARGV[2] then
  return -1
end
local new = 0
if not old then
  redis.call('HSET', KEYS[3], ARGV[1], ARGV[2])
  if redis.call('HINCRBY', KEYS[2], ARGV[2], 1) == 1 then
    new = 1
  end
end
redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
redis.call('ZADD', KEYS[4], string.format('%d', now + tonumber(ARGV[4])), ARGV[1])
for i = 1, 4 do
  redis.call('PEXPIRE', KEYS[i], ARGV[5])
end
return new
"#
);

/// A session leaves. KEYS: pinfo, prefs, psids, pdl. ARGV: session. Returns
/// `{-1, ''}` when nobody is in the stream, `{-2, ''}` when the session is
/// not, `{1, id}` when its ID left with it, `{0, id}` otherwise.
pub(crate) const LEAVE_LUA: &str = r#"
if redis.call('EXISTS', KEYS[1]) == 0 then
  return {-1, ''}
end
local pid = redis.call('HGET', KEYS[3], ARGV[1])
if not pid then
  return {-2, ''}
end
redis.call('HDEL', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
if redis.call('HINCRBY', KEYS[2], pid, -1) > 0 then
  return {0, pid}
end
redis.call('HDEL', KEYS[2], pid)
redis.call('HDEL', KEYS[1], pid)
return {1, pid}
"#;

/// A session is touched. KEYS: pinfo, prefs, psids, pdl. ARGV: session, TTL
/// (ms), key lifetime (ms). Returns 1, or 0 when the session is not in the
/// stream (nothing is added).
pub(crate) const TOUCH_LUA: &str = concat!(
    now_ms_lua!(),
    r#"
if not redis.call('ZSCORE', KEYS[4], ARGV[1]) then
  return 0
end
redis.call('ZADD', KEYS[4], string.format('%d', now + tonumber(ARGV[2])), ARGV[1])
for i = 1, 4 do
  redis.call('PEXPIRE', KEYS[i], ARGV[3])
end
return 1
"#
);

/// Removes the sessions whose deadline has passed, at most ARGV[1]. KEYS:
/// pinfo, prefs, psids, pdl. Returns `{left, next}`: the IDs that left, and
/// the earliest deadline left (-1 when nobody is left: the keys are gone).
pub(crate) const EXPIRE_LUA: &str = concat!(
    now_ms_lua!(),
    r#"
local expired = redis.call('ZRANGEBYSCORE', KEYS[4], '-inf', '(' .. string.format('%d', now), 'LIMIT', 0, ARGV[1])
local left = {}
for _, sid in ipairs(expired) do
  redis.call('ZREM', KEYS[4], sid)
  local pid = redis.call('HGET', KEYS[3], sid)
  if pid then
    redis.call('HDEL', KEYS[3], sid)
    if redis.call('HINCRBY', KEYS[2], pid, -1) <= 0 then
      redis.call('HDEL', KEYS[2], pid)
      redis.call('HDEL', KEYS[1], pid)
      left[#left + 1] = pid
    end
  end
end
local first = redis.call('ZRANGE', KEYS[4], 0, 0, 'WITHSCORES')
if #first == 0 then
  redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
  return {left, -1}
end
return {left, tonumber(first[2])}
"#
);

/// Records that streams have presence. KEYS: due, ver, seq. ARGV: TTL (ms),
/// key lifetime (ms), the streams. Each stream is due no later than now plus
/// the TTL (its earliest deadline can't be later), and gets a new version.
pub(crate) const INDEX_LUA: &str = concat!(
    now_ms_lua!(),
    r#"
local at = now + tonumber(ARGV[1])
for i = 3, #ARGV do
  local stream = ARGV[i]
  local due = redis.call('ZSCORE', KEYS[1], stream)
  if not due or tonumber(due) > at then
    redis.call('ZADD', KEYS[1], string.format('%d', at), stream)
  end
  local version = redis.call('INCR', KEYS[3])
  redis.call('HSET', KEYS[2], stream, version)
end
for i = 1, 3 do
  redis.call('PEXPIRE', KEYS[i], ARGV[2])
end
return 0
"#
);

/// Claims the streams that are due, at most ARGV[1]: each is due again
/// after the lease (ARGV[2], ms). KEYS: due, ver, seq. ARGV[3]: key lifetime
/// (ms). Returns `{stream, version}` pairs.
pub(crate) const CLAIM_LUA: &str = concat!(
    now_ms_lua!(),
    r#"
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', string.format('%d', now), 'LIMIT', 0, ARGV[1])
local out = {}
for _, stream in ipairs(due) do
  redis.call('ZADD', KEYS[1], string.format('%d', now + tonumber(ARGV[2])), stream)
  out[#out + 1] = {stream, redis.call('HGET', KEYS[2], stream) or ''}
end
for i = 1, 3 do
  redis.call('PEXPIRE', KEYS[i], ARGV[3])
end
return out
"#
);

/// Records what expiry passes found. KEYS: due, ver, seq. ARGV: triples
/// (stream, version claimed, next deadline or -1). When no join changed the
/// version since the claim, the stream is due at its next deadline, or
/// forgotten when nobody is left; otherwise it is due no later than that.
pub(crate) const RECORD_LUA: &str = r#"
for i = 1, #ARGV, 3 do
  local stream, deadline = ARGV[i], tonumber(ARGV[i + 2])
  local version = redis.call('HGET', KEYS[2], stream) or ''
  if version == ARGV[i + 1] then
    if deadline < 0 then
      redis.call('ZREM', KEYS[1], stream)
      redis.call('HDEL', KEYS[2], stream)
    else
      redis.call('ZADD', KEYS[1], string.format('%d', deadline), stream)
    end
  elseif deadline >= 0 then
    local due = redis.call('ZSCORE', KEYS[1], stream)
    if not due or tonumber(due) > deadline then
      redis.call('ZADD', KEYS[1], string.format('%d', deadline), stream)
    end
  end
end
return 0
"#;

/// How often a node runs an expiry pass (the memory broker's interval).
const EXPIRE_INTERVAL: Duration = Duration::from_secs(1);
/// Streams claimed per index call, and the most sessions one stream's
/// expiry removes per call (the rest at the next).
const CLAIM_LIMIT: usize = 128;
const EXPIRE_LIMIT: usize = 1000;
/// Sessions taken per batch of touches, and the most calls in one operation.
const TOUCH_SESSIONS: usize = 512;
const BATCH_CALLS: usize = 1024;
/// Streams per index call.
const INDEX_STREAMS: usize = 256;

/// The body of one of the presence threads.
type Loop = fn(&Presence, &Arc<Inner>);

/// Times derived from `presence_ttl` and the operation timeout.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Timing {
    ttl_ms: i64,
    /// The TTL of every presence key: twice the presence TTL plus a minute.
    lifetime_ms: i64,
    /// How long a claimed stream is left to its node (three operations).
    lease_ms: i64,
    /// A session not touched for this long is forgotten by its node.
    stale: Duration,
    /// How often a node records again that a stream it touches has presence
    /// (so an index entry Redis lost comes back).
    reindex: Duration,
}

impl Timing {
    pub(crate) fn new(presence_ttl: i64, timeout: Duration) -> Self {
        let ttl_ms = presence_ttl.max(0).saturating_mul(1000);
        let ttl = Duration::from_millis(u64::try_from(ttl_ms).unwrap_or(0));
        let lease = (timeout + REPORT_GRACE) * 3;
        Self {
            ttl_ms,
            lifetime_ms: ttl_ms.saturating_mul(2).saturating_add(60_000),
            lease_ms: i64::try_from(lease.as_millis()).unwrap_or(i64::MAX),
            stale: ttl * 2 + Duration::from_secs(10),
            reindex: ttl.max(Duration::from_secs(1)),
        }
    }
}

/// A presence a session of this node joined.
#[derive(Debug, Clone)]
struct Joined {
    pid: String,
    /// The info as stored (JSON).
    info: String,
    /// The socket a join of it is reported without (D-136).
    exclude: Option<String>,
}

#[derive(Default)]
struct LocalState {
    /// stream -> presence
    streams: HashMap<String, Joined>,
    touched: Option<Instant>,
}

/// A session of this node with presence.
#[derive(Default)]
struct Local {
    /// Held across the session's own presence calls to Redis (join, leave,
    /// adding back), so they apply in order; never needed by other sessions.
    op: Mutex<()>,
    state: Mutex<LocalState>,
}

#[derive(Default)]
struct Queue {
    sids: Vec<String>,
    queued: HashSet<String>,
    stopped: bool,
}

/// The node's presence: its sessions, the touch queue and the expiry loop.
pub(crate) struct Presence {
    presenter: Option<Arc<dyn Presenter>>,
    timing: Timing,
    sessions: Mutex<HashMap<String, Arc<Local>>>,
    queue: Mutex<Queue>,
    /// Signals queued touches (to the touch thread).
    queued: Condvar,
    /// Signals the stop (to the expiry thread).
    stopping: Condvar,
    /// When this node last recorded each stream in the index.
    indexed: Mutex<HashMap<String, Instant>>,
    started: std::sync::atomic::AtomicBool,
}

/// Go's `interface{}` info: JSON `null` is a nil interface, which presence
/// events omit.
fn event_info(info: &serde_json::Value) -> Option<serde_json::Value> {
    (!info.is_null()).then(|| info.clone())
}

/// Stored info back as JSON (text that is not JSON as a string).
fn parse_info(stored: &str) -> serde_json::Value {
    serde_json::from_str(stored).unwrap_or_else(|_| serde_json::Value::String(stored.to_owned()))
}

fn join_event(pid: &str, info: Option<serde_json::Value>) -> PresenceEvent {
    PresenceEvent { kind: PRESENCE_JOIN_TYPE.into(), id: pid.to_owned(), info }
}

fn leave_event(pid: &str) -> PresenceEvent {
    PresenceEvent { kind: PRESENCE_LEAVE_TYPE.into(), id: pid.to_owned(), info: None }
}

fn arg(n: i64) -> Vec<u8> {
    n.to_string().into_bytes()
}

impl Presence {
    pub(crate) fn new(presenter: Option<Arc<dyn Presenter>>, timing: Timing) -> Self {
        Self {
            presenter,
            timing,
            sessions: Mutex::new(HashMap::new()),
            queue: Mutex::new(Queue::default()),
            queued: Condvar::new(),
            stopping: Condvar::new(),
            indexed: Mutex::new(HashMap::new()),
            started: std::sync::atomic::AtomicBool::new(false),
        }
    }

    fn script(lua: Lua, keys: Vec<String>, args: Vec<Vec<u8>>) -> Call {
        Call::Eval { lua, keys, args }
    }

    fn join_call(&self, keys: &Keys, stream: &str, sid: &str, joined: &Joined) -> Call {
        Self::script(
            Lua::Join,
            keys.presence(stream),
            vec![
                sid.as_bytes().to_vec(),
                joined.pid.as_bytes().to_vec(),
                joined.info.as_bytes().to_vec(),
                arg(self.timing.ttl_ms),
                arg(self.timing.lifetime_ms),
            ],
        )
    }

    fn index_call<'a>(&self, keys: &Keys, streams: impl IntoIterator<Item = &'a String>) -> Call {
        let mut args = vec![arg(self.timing.ttl_ms), arg(self.timing.lifetime_ms)];
        args.extend(streams.into_iter().map(|s| s.as_bytes().to_vec()));
        Self::script(Lua::Index, keys.presence_index(), args)
    }

    /// Notes that this node recorded `streams` in the index now.
    fn indexed<'a>(&self, streams: impl IntoIterator<Item = &'a String>) {
        let now = Instant::now();
        let mut indexed = lock(&self.indexed);
        for s in streams {
            indexed.insert(s.clone(), now);
        }
    }

    /// The session's entry (created when missing), marked as touched now.
    fn local(&self, sid: &str) -> Arc<Local> {
        let mut sessions = lock(&self.sessions);
        let local = sessions.entry(sid.to_owned()).or_default().clone();
        lock(&local.state).touched = Some(Instant::now());
        local
    }

    /// Reports a join on this thread, without the socket `exclude` (D-136).
    fn report_join(&self, stream: &str, ev: &PresenceEvent, exclude: Option<String>) {
        if let Some(p) = &self.presenter {
            let _skip = exclude.map(crate::node::JoiningPusherSocket::enter);
            p.handle_join(stream, ev);
        }
    }

    fn report_leave(&self, stream: &str, ev: &PresenceEvent) {
        if let Some(p) = &self.presenter {
            p.handle_leave(stream, ev);
        }
    }

    /// [`cabby_core::broker::Broker::presence_add`]: the join is reported
    /// before this returns, on this thread (D-136).
    pub(crate) fn add(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        sid: &str,
        pid: &str,
        info: serde_json::Value,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        let joined = Joined {
            pid: pid.to_owned(),
            info: serde_json::to_string(&info).unwrap_or_else(|_| "null".to_owned()),
            exclude: crate::node::joining_pusher_socket(),
        };
        let local = self.local(sid);
        let new = {
            let _op = lock(&local.op);
            let fresh = {
                let mut state = lock(&local.state);
                match state.streams.get(stream) {
                    Some(j) if j.pid != pid => return Err(err("presence ID mismatch")),
                    other => {
                        let fresh = other.is_none();
                        // Kept when the call fails: the next touch adds it if Redis has not.
                        state.streams.insert(stream.to_owned(), joined.clone());
                        fresh
                    }
                }
            };
            let keys = &inner.keys;
            let calls = vec![self.index_call(keys, [&stream.to_owned()]), self.join_call(keys, stream, sid, &joined)];
            let what = || format!("failed to add presence in Redis: stream={stream}");
            // Not run again after a connection error: it may have been added.
            let mut replies = inner.op_each(what, calls, Mode { idempotent: false, parallel: true })?.into_iter();
            if replies.next().is_some_and(|r| r.is_ok()) {
                self.indexed([&stream.to_owned()]);
            }
            let reply = replies.next().unwrap_or_else(|| Err(err("no reply")))?;
            match int(&reply) {
                Some(-1) => {
                    if fresh {
                        lock(&local.state).streams.remove(stream);
                    }
                    return Err(err("presence ID mismatch"));
                }
                Some(n @ (0 | 1)) => n == 1,
                _ => return Err(unexpected("presence join", &reply)),
            }
        };
        if !new {
            return Ok(None);
        }
        let ev = join_event(pid, event_info(&info));
        if let Some(p) = &self.presenter {
            // The node's own guard (D-136) is set on this thread.
            p.handle_join(stream, &ev);
        }
        Ok(Some(ev))
    }

    /// [`cabby_core::broker::Broker::presence_remove`], with the memory
    /// broker's errors when there is nothing to remove.
    pub(crate) fn remove(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        sid: &str,
    ) -> Result<Option<PresenceEvent>, BrokerError> {
        let local = lock(&self.sessions).get(sid).cloned();
        let reply = {
            let _op = local.as_ref().map(|l| lock(&l.op));
            let elsewhere = local.as_ref().is_some_and(|l| {
                let mut state = lock(&l.state);
                state.streams.remove(stream);
                !state.streams.is_empty()
            });
            let call = Self::script(Lua::Leave, inner.keys.presence(stream), vec![sid.as_bytes().to_vec()]);
            let what = || format!("failed to remove presence from Redis: stream={stream}");
            let reply = inner.op(what, vec![call], Mode::ONCE, |v| {
                let parsed = items(&v[0]).and_then(|i| match i {
                    [left, pid] => Some((int(left)?, text(pid)?)),
                    _ => None,
                });
                parsed.ok_or_else(|| unexpected("presence leave", &v[0]))
            })?;
            match reply {
                (-1, _) => return Err(err("stream not found")),
                (-2, _) if elsewhere => return Err(err("presence info not found")),
                (-2, _) => return Err(err("presence record not found")),
                other => other,
            }
        };
        match reply {
            (1, pid) => {
                let ev = leave_event(&pid);
                self.report_leave(stream, &ev);
                Ok(Some(ev))
            }
            _ => Ok(None),
        }
    }

    /// [`cabby_core::broker::Broker::presence_info`].
    pub(crate) fn info(
        &self,
        inner: &Arc<Inner>,
        stream: &str,
        opts: Option<&PresenceInfoOptions>,
    ) -> Result<PresenceInfo, BrokerError> {
        let return_records = opts.map_or_else(|| PresenceInfoOptions::new().return_records, |o| o.return_records);
        let key = inner.keys.presence(stream).swap_remove(0);
        let mut cmd = redis::cmd(if return_records { "HGETALL" } else { "HLEN" });
        cmd.arg(key);
        let what = || format!("failed to read presence from Redis: stream={stream}");
        inner.op(what, vec![Call::Cmd(cmd)], Mode::RETRY, |v| {
            let mut info = PresenceInfo { kind: PRESENCE_INFO_TYPE.into(), ..Default::default() };
            if !return_records {
                info.total =
                    int(&v[0]).and_then(|n| usize::try_from(n).ok()).ok_or_else(|| unexpected("HLEN", &v[0]))?;
                return Ok(info);
            }
            let pairs: Vec<(&Value, &Value)> = match &v[0] {
                Value::Map(m) => m.iter().map(|(k, v)| (k, v)).collect(),
                Value::Array(a) if a.len() % 2 == 0 => a.chunks(2).map(|c| (&c[0], &c[1])).collect(),
                other => return Err(unexpected("HGETALL", other)),
            };
            for (id, stored) in pairs {
                let (Some(id), Some(stored)) = (text(id), bytes(stored)) else {
                    return Err(unexpected("HGETALL", &v[0]));
                };
                let stored = String::from_utf8_lossy(stored);
                info.records.push(PresenceEvent { kind: String::new(), id, info: event_info(&parse_info(&stored)) });
            }
            info.total = info.records.len();
            Ok(info)
        })
    }

    /// [`cabby_core::broker::Broker::touch_presence`]: queues the session's
    /// touch (sent by the touch thread); nothing for a session without presence.
    pub(crate) fn touch(&self, sid: &str) {
        {
            let sessions = lock(&self.sessions);
            let Some(local) = sessions.get(sid) else { return };
            let mut state = lock(&local.state);
            if state.streams.is_empty() {
                return;
            }
            state.touched = Some(Instant::now());
        }
        let mut queue = lock(&self.queue);
        if !queue.stopped && queue.queued.insert(sid.to_owned()) {
            queue.sids.push(sid.to_owned());
            self.queued.notify_one();
        }
    }

    /// Starts the touch and expiry threads (once).
    pub(crate) fn spawn(self: &Arc<Self>, inner: &Arc<Inner>) -> Result<(), BrokerError> {
        if self.started.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let threads: [(&str, Loop); 2] = [
            ("cabby-redis-presence-touch", Presence::touch_loop),
            ("cabby-redis-presence-expire", Presence::expire_loop),
        ];
        for (name, body) in threads {
            let (presence, inner) = (self.clone(), inner.clone());
            std::thread::Builder::new()
                .name(name.into())
                .spawn(move || body(&presence, &inner))
                .map_err(|e| err(format!("failed to start the Redis presence thread: {e}")))?;
        }
        Ok(())
    }

    /// Stops the threads (they finish the operation they are in).
    pub(crate) fn stop(&self) {
        lock(&self.queue).stopped = true;
        self.queued.notify_all();
        self.stopping.notify_all();
    }

    fn stopped(&self) -> bool {
        lock(&self.queue).stopped
    }

    /// Waits up to `d`; true when stopped.
    fn wait(&self, d: Duration) -> bool {
        let queue = lock(&self.queue);
        let (queue, _) = self
            .stopping
            .wait_timeout_while(queue, d, |q| !q.stopped)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.stopped
    }

    /// The next sessions to touch; `None` when stopped.
    fn next_touches(&self) -> Option<Vec<String>> {
        let mut queue = lock(&self.queue);
        loop {
            if queue.stopped {
                return None;
            }
            if !queue.sids.is_empty() {
                let n = queue.sids.len().min(TOUCH_SESSIONS);
                let sids: Vec<String> = queue.sids.drain(..n).collect();
                for sid in &sids {
                    queue.queued.remove(sid);
                }
                return Some(sids);
            }
            queue = self.queued.wait(queue).unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    fn touch_loop(&self, inner: &Arc<Inner>) {
        while let Some(sids) = self.next_touches() {
            self.touch_batch(inner, &sids);
        }
    }

    /// Touches the sessions' presence in every stream they joined, records
    /// again the streams this node has not recorded for a while, and adds
    /// back what Redis no longer has.
    fn touch_batch(&self, inner: &Arc<Inner>, sids: &[String]) {
        let mut touches: Vec<(String, String)> = Vec::new();
        {
            let sessions = lock(&self.sessions);
            for sid in sids {
                if let Some(local) = sessions.get(sid) {
                    touches.extend(lock(&local.state).streams.keys().map(|s| (sid.clone(), s.clone())));
                }
            }
        }
        let reindex: Vec<String> = {
            let indexed = lock(&self.indexed);
            let streams: HashSet<&String> = touches.iter().map(|(_, s)| s).collect();
            streams
                .into_iter()
                .filter(|s| indexed.get(*s).is_none_or(|at| at.elapsed() >= self.timing.reindex))
                .cloned()
                .collect()
        };
        let keys = &inner.keys;
        let mut calls: Vec<Call> = reindex.chunks(INDEX_STREAMS).map(|c| self.index_call(keys, c)).collect();
        let indexes = calls.len();
        calls.extend(touches.iter().map(|(sid, stream)| {
            Self::script(
                Lua::Touch,
                keys.presence(stream),
                vec![sid.as_bytes().to_vec(), arg(self.timing.ttl_ms), arg(self.timing.lifetime_ms)],
            )
        }));
        let mut replies = Vec::with_capacity(calls.len());
        let mut calls = calls.into_iter().peekable();
        while calls.peek().is_some() {
            let chunk: Vec<Call> = calls.by_ref().take(BATCH_CALLS).collect();
            let n = chunk.len();
            let what = || "failed to touch presence in Redis".to_owned();
            match inner.op_each(what, chunk, Mode { idempotent: true, parallel: true }) {
                Ok(r) => replies.extend(r),
                Err(_) => replies.extend((0..n).map(|_| Err(err("not touched")))),
            }
        }
        if replies[..indexes].iter().all(Result::is_ok) {
            self.indexed(&reindex);
        }
        let missing: Vec<(String, String)> = touches
            .into_iter()
            .zip(replies.into_iter().skip(indexes))
            .filter(|(_, r)| matches!(r.as_ref().map(int), Ok(Some(0))))
            .map(|(t, _)| t)
            .collect();
        if !missing.is_empty() {
            self.add_back(inner, missing);
        }
    }

    /// Adds back the sessions' presence Redis does not have, as joins (each
    /// new member reported, without the joining Pusher socket). A session
    /// busy with its own presence call is left to its next touch.
    fn add_back(&self, inner: &Arc<Inner>, missing: Vec<(String, String)>) {
        let mut by_session: HashMap<String, Vec<String>> = HashMap::new();
        for (sid, stream) in missing {
            by_session.entry(sid).or_default().push(stream);
        }
        let locals: Vec<(String, Vec<String>, Arc<Local>)> = {
            let sessions = lock(&self.sessions);
            by_session
                .into_iter()
                .filter_map(|(sid, streams)| Some((sid.clone(), streams, sessions.get(&sid)?.clone())))
                .collect()
        };
        let mut guards = Vec::new();
        let mut joins: Vec<(String, String, Joined)> = Vec::new();
        for (sid, streams, local) in &locals {
            let guard = match local.op.try_lock() {
                Ok(g) => g,
                Err(TryLockError::Poisoned(p)) => p.into_inner(),
                Err(TryLockError::WouldBlock) => continue,
            };
            let state = lock(&local.state);
            joins.extend(streams.iter().filter_map(|s| Some((sid.clone(), s.clone(), state.streams.get(s)?.clone()))));
            guards.push(guard);
        }
        if joins.is_empty() {
            return;
        }
        let keys = &inner.keys;
        let streams: Vec<String> =
            joins.iter().map(|(_, s, _)| s.clone()).collect::<HashSet<_>>().into_iter().collect();
        let mut calls: Vec<Call> = streams.chunks(INDEX_STREAMS).map(|c| self.index_call(keys, c)).collect();
        let indexes = calls.len();
        calls.extend(joins.iter().map(|(sid, stream, joined)| self.join_call(keys, stream, sid, joined)));
        let what = || "failed to add presence back in Redis".to_owned();
        let Ok(replies) = inner.op_each(what, calls, Mode { idempotent: false, parallel: true }) else { return };
        drop(guards);
        for ((sid, stream, joined), reply) in joins.into_iter().zip(replies.into_iter().skip(indexes)) {
            if matches!(reply.as_ref().map(int), Ok(Some(1))) {
                log_debug!(log(), "presence lost in Redis is added again", "sid" => &sid, "stream" => &stream);
                let ev = join_event(&joined.pid, event_info(&parse_info(&joined.info)));
                self.report_join(&stream, &ev, joined.exclude);
            }
        }
    }

    fn expire_loop(&self, inner: &Arc<Inner>) {
        while !self.wait(EXPIRE_INTERVAL) {
            self.forget_stale();
            self.expire(inner);
        }
    }

    /// Forgets the sessions that stopped touching (they disconnected; Redis
    /// expires their presence) and old index records.
    fn forget_stale(&self) {
        let stale = self.timing.stale;
        lock(&self.sessions).retain(|_, l| lock(&l.state).touched.is_some_and(|t| t.elapsed() < stale));
        let reindex = self.timing.reindex;
        lock(&self.indexed).retain(|_, at| at.elapsed() < reindex);
    }

    /// One expiry pass: claims the due streams (in batches, for at most
    /// about a second), expires their sessions, records what is next and
    /// reports the leaves.
    pub(crate) fn expire(&self, inner: &Arc<Inner>) {
        let started = Instant::now();
        let keys = &inner.keys;
        while !self.stopped() {
            let claim = Self::script(
                Lua::Claim,
                keys.presence_index(),
                vec![arg(CLAIM_LIMIT as i64), arg(self.timing.lease_ms), arg(self.timing.lifetime_ms)],
            );
            let what = || "failed to claim presence to expire in Redis".to_owned();
            let Ok(claimed) = inner.op(what, vec![claim], Mode::ONCE, |v| {
                items(&v[0])
                    .and_then(|i| {
                        i.iter()
                            .map(|pair| match items(pair)? {
                                [stream, version] => Some((text(stream)?, text(version)?)),
                                _ => None,
                            })
                            .collect::<Option<Vec<_>>>()
                    })
                    .ok_or_else(|| unexpected("presence claim", &v[0]))
            }) else {
                return;
            };
            if claimed.is_empty() {
                return;
            }
            let calls = claimed
                .iter()
                .map(|(stream, _)| Self::script(Lua::Expire, keys.presence(stream), vec![arg(EXPIRE_LIMIT as i64)]))
                .collect();
            let what = || "failed to expire presence in Redis".to_owned();
            let Ok(replies) = inner.op_each(what, calls, Mode { idempotent: false, parallel: true }) else { return };
            let mut record = Vec::new();
            let mut leaves = Vec::new();
            for ((stream, version), reply) in claimed.iter().zip(replies) {
                // A failed stream is claimed again after its lease.
                let Ok(reply) = reply else { continue };
                let parsed = items(&reply).and_then(|i| match i {
                    [left, next] => Some((items(left)?.iter().map(text).collect::<Option<Vec<_>>>()?, int(next)?)),
                    _ => None,
                });
                let Some((left, next)) = parsed else {
                    log_debug!(log(), "unexpected presence expiry reply", "reply" => format!("{reply:?}"));
                    continue;
                };
                record.extend([stream.as_bytes().to_vec(), version.as_bytes().to_vec(), arg(next)]);
                leaves.extend(left.into_iter().map(|pid| (stream.clone(), pid)));
            }
            if !record.is_empty() {
                let call = Self::script(Lua::Record, keys.presence_index(), record);
                let what = || "failed to record presence expiry in Redis".to_owned();
                let _ = inner.op(what, vec![call], Mode::RETRY, |_| Ok(()));
            }
            for (stream, pid) in leaves {
                self.report_leave(&stream, &leave_event(&pid));
            }
            if claimed.len() < CLAIM_LIMIT || started.elapsed() >= EXPIRE_INTERVAL {
                return;
            }
        }
    }
}
