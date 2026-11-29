# Redis broker (`--broker=redis`)

The Redis broker keeps stream history, session state and presence in Redis, so several Cabby
nodes share them. A client that reconnects to any node catches up on the messages it missed and
gets its session back, and every node lists the same members of a presence channel (D-143).
Deployments that already run Redis get this without NATS JetStream. The Redis
broker is a Cabby addition (deviation D-069 in [`compat/deviations.md`](../compat/deviations.md)):
the open-source AnyCable server has no such broker and stops at startup with
`Unsupported broker adapter: redis`.

## Quick start

```sh
cabby --broker=redis --redis_url=redis://redis.internal:6379/0 --broadcast_adapter=http,redisx
```

Run every node with the same Redis URL and the same key prefix. Without `--pubsub`, the Redis
broker also selects Redis pub/sub, so a broadcast received by one node reaches the clients of
every node. To use NATS for pub/sub instead, set `--pubsub=nats`.

The history, session and presence settings are the usual broker ones: `--history_limit`
(messages per stream, default 100), `--history_ttl` (seconds, default 300), `--sessions_ttl`
(seconds, default 300) and `--presence_ttl` (seconds, default 15). Give every node the same
values.

## Which broadcasts are stored

Only broadcasts that go through the broker are stored in history: those received over HTTP
(`http`) and from Redis Streams (`redisx`). The legacy `redis` (PUBLISH) and `nats` broadcast
adapters deliver messages to the node directly, as in the AnyCable server: clients get them
live, but they are not stored and can't be caught up on. Cabby logs a warning at startup when you
set the broadcast adapters to include them with a history broker (with the default list or a
preset's, the line is logged at debug level):

```text
WRN broadcasts through the redis adapter are delivered live and not stored in history; use http or redisx to keep history
```

The broker doesn't read broadcasts from Redis itself. With HTTP-only broadcasts, Cabby logs
`WRN broadcasts are HTTP only; the Redis broker does not read broadcasts from Redis (set
CABBY_BROADCAST_ADAPTER to add redisx)`, in case your app broadcasts through Redis.

## Settings

| Flag | Variable | `[redis_broker]` key | Default | Meaning |
|---|---|---|---|---|
| `--redis_broker_key_prefix` | `CABBY_REDIS_BROKER_KEY_PREFIX` | `key_prefix` | `__cabby__` | Prefix of every key the broker writes |
| `--redis_broker_timeout` | `CABBY_REDIS_BROKER_TIMEOUT` | `timeout` | `5` | How long one Redis operation may take (seconds) |

Both are Cabby-only settings: they have no `ANYCABLE_*` variable. The connection itself comes
from the `[redis]` settings that pub/sub and broadcasting use too: `--redis_url` (a single
instance, or a comma-separated list for Redis Cluster), `--redis_sentinels`, and the
`--redis_tls_*` flags.

```toml
[redis]
url = "rediss://redis.internal:6380/0"

[redis_broker]
key_prefix = "myapp"
timeout = 5
```

Give each application its own prefix to share one Redis between applications. A prefix must
not be empty or contain `{` or `}`.

### Redis ACL

All keys start with `<prefix>:`, so a user can be limited to them. The broker needs these
commands (add `+select` for a database other than 0):

```text
ACL SETUSER cabby on >secret ~myapp:* resetchannels &* +eval +evalsha +script|load +info +time +hmget +hset +exists +xinfo|stream +xadd +xrevrange +expire +get +set +publish +hget +hdel +hincrby +hgetall +hlen +zadd +zscore +zrem +zrange +zrangebyscore +pexpire +del +incr
```

With Redis pub/sub on the same Redis settings (the default), the broadcast script publishes each
message on its stream's channel ([Delivery order](#delivery-order)), so the user needs `PUBLISH`
on the streams' channels: `&*`, or patterns that match your stream names. Redis pub/sub uses the
same user and needs them anyway, with `SUBSCRIBE` and its internal channel; the Redis broadcast
adapters need their own commands on top (the stream commands of `redisx`). On Redis 7 and later,
a broadcast the user may not publish fails with `NOPERM this user has no permissions to publish
on the channel <stream>` and is not stored; Redis 6.2 stores it first, then fails it.
With another pub/sub, the broker publishes nothing and `+publish` and the channels can go.

### Memory policy

Use `maxmemory-policy noeviction` on the Redis that holds the broker's keys. Every broker key
has a TTL, so the `volatile-*` policies evict them as readily as the `allkeys-*` ones. When
Redis is full under `noeviction`, broadcasts fail with an error instead of losing history
silently.

## What it stores

| Key | Type | Expires after |
|---|---|---|
| `<prefix>:{s:<stream>}:meta` | hash: the stream's last offset, its epoch, the Redis instance that wrote it | 10 x `history_ttl` after the last message |
| `<prefix>:{s:<stream>}:hist` | stream, one entry per message (ID `<offset>-0`, with its epoch) | `history_ttl` after the last message |
| `<prefix>:sess:<sid>` | string, a session's state | `sessions_ttl` after the last commit or touch |
| `<prefix>:{s:<stream>}:pinfo` | hash: presence ID -> info (JSON) | 2 x `presence_ttl` + 60 s after the last join or touch; deleted when the last member leaves |
| `<prefix>:{s:<stream>}:prefs` | hash: presence ID -> its number of sessions in the stream | as `pinfo` |
| `<prefix>:{s:<stream>}:psids` | hash: session ID -> presence ID | as `pinfo` |
| `<prefix>:{s:<stream>}:pdl` | sorted set: session ID -> deadline (milliseconds, Redis clock) | as `pinfo` |
| `<prefix>:{presence}:due` | sorted set: stream -> when its next session may expire | 2 x `presence_ttl` + 60 s after the last join or expiry pass |
| `<prefix>:{presence}:ver`, `<prefix>:{presence}:seq` | hash: stream -> version; counter | as `due` |

The `{s:<stream>}` hash tag puts a stream's keys in one Redis Cluster slot: a broadcast, a join,
a leave, a touch or an expiry is one Lua script on one node, in every topology, and different
streams spread over the cluster. The presence index (`{presence}`) has a slot of its own; no
script touches keys in two slots.

The offset and epoch outlive the history: a stream that is quiet for longer than `history_ttl`
loses its messages but keeps counting from where it was, so offsets never repeat for a client
that is still around. Timestamps come from the Redis server's clock, so all nodes agree on what
has expired.

Redis may keep more than `history_limit` entries per stream (`MAXLEN ~` trims whole internal
nodes). Reads return exactly the newest `history_limit` messages that are younger than
`history_ttl`, as the memory broker does. With `--history_limit=0` nothing is stored; broadcasts
still get offsets.

## Epochs

An epoch tells a client whether its position in a stream still means something. With the Redis
broker every stream has its own epoch, which all nodes share. A stream gets a new epoch
whenever its offsets could repeat:

- when it is created;
- when its state (offset and epoch) was lost while its history stayed (an eviction): its
  offsets continue after the newest one Redis generated for it;
- when it was lost entirely (a restart without persistence): it starts again at offset 1;
- when the Redis instance that holds it changed: a restart (a new `run_id`, for instance after
  loading a snapshot that brings the counter back to an older value) or a failover (a new
  `master_replid`, after which the newest writes may be missing). The first broadcast after the
  change gives the stream its new epoch; every node uses it from then on.

`master_replid` also changes in cases that lose nothing: when a master frees its replication
backlog (no replicas for `repl-backlog-ttl`), and when a Redis Cluster slot moves to another
node. The streams concerned get a new epoch at their next broadcast, and their clients resync
once.

Every history entry records its epoch. A client asking for history from a position
(`history_from`) gets only entries of the stream's current epoch; with an older epoch it gets
`unknown epoch` and resyncs, so a reused offset is never taken for one it has already seen.
Between an instance change and the stream's next broadcast, every position in the stream gets
`unknown epoch`, even one at or below the offset the snapshot brought back: the messages after
it may be lost, and the client resyncs instead of confirming an incomplete history. History
since a time (`history_since`) returns every kept message, each with the epoch it was written
in. `redis_broker_epoch_rotations_total`
counts the streams that got a new epoch because their state was lost while their history stayed
or because their Redis instance changed; Cabby logs a warning about it at most once a minute. A
stream lost entirely looks like a new one.

If only a stream's history is lost (evicted), the stream keeps its epoch and offset: a client
behind the remaining history gets `requested offset couldn't be found` and resyncs.

Streams are checked one by one: at their next broadcast, which gives them the new epoch, and at
every positional read. On a connection to a single node (standalone or Sentinel), Cabby reads
the instance (`INFO server`, `INFO replication`) when it connects and at most once a second
while it is in use, and passes it to the scripts; on a Redis Cluster connection, the scripts
read it on the node that holds the stream. If Redis reports no `run_id` or `master_replid`,
Cabby logs a warning at startup: restart and failover detection is then off.

## Delivery order

With Redis pub/sub on the same Redis settings (`--broker=redis` without `--pubsub`, or
`--pubsub=redis` with the same `[redis]` settings), the script that stores a broadcast also
publishes it on the stream's channel, as the JSON message with its offset and epoch. Redis runs
the scripts of a stream one after the other, so:

- every server gets a stream's messages in offset order, whichever server stored them, and
  hands them to its clients in that order;
- a stored broadcast is published: it can't be stored and then lost on the way to pub/sub, also
  when the broadcast timed out for Cabby but Redis ran it;
- the broker sends no separate `PUBLISH` per broadcast through Redis pub/sub's publishing
  connection.

On a Redis Cluster the script runs on the node that holds the stream, and Redis Cluster forwards
the message to the other nodes, so a server subscribed through any node gets the stream in the
same order. Transient broadcasts and remote commands still go through Redis pub/sub's own
publishing connection.

With another pub/sub (NATS, Postgres, or Redis pub/sub with other settings), each server hands
its broadcasts to pub/sub in offset order; messages that went through different servers are not
ordered with each other ([Delivery order](compatibility.md#delivery-order)).

## Presence

With the Redis broker, presence is one member list per stream for every node on the same Redis
and key prefix (deviation D-143). The rules are the memory broker's:

- the Action Cable `presence` command, the member list of a Pusher `subscription_succeeded`
  and the users endpoints of the API and of the Pusher REST API list every member once,
  whichever node its sessions are connected to, with the info of its latest join;
- a join is announced once in the cluster, when a user's first session anywhere joins; a second
  session of the user, on any node, announces nothing;
- a leave is announced once, when the user's last session anywhere leaves or expires; closing
  one of two sockets announces nothing;
- the announcements reach the subscribers of every node through pub/sub, as before, and a
  Pusher socket gets no `member_added` for its own join (D-136).

A session's presence is kept alive by touches every `presence_ttl / 2` (the session's
keepalive) and expires `presence_ttl` after the last one, as with the memory broker: a closed
socket leaves after the TTL. A node that stops without a clean shutdown (killed, crashed, cut
off) stops touching its sessions; after the TTL every surviving node may find them expired,
and each leave is announced once, by the node whose expiry pass removed the session. Sessions
that are still touched never expire. A graceful restart behaves the same way: a client that
reconnects to another node within the TTL keeps its user present, without a leave and a join.

How it works:

- a join, a leave and a touch are one Lua script each on the stream's node. The script that
  takes a user's session count in the stream from 0 to 1 announces the join, the one that takes
  it back to 0 announces the leave: the scripts of a stream run one at a time, so joins and leaves
  alternate and each comes from one call on one node;
- every node runs an expiry pass each second. The index `<prefix>:{presence}:due` holds, for each
  stream with presence, a time no later than its earliest deadline. A pass claims the streams
  that are due (at most 128 per call; a claimed stream is left to that node for a lease of 3 x
  (`--redis_broker_timeout` + 1 s)), runs one script per stream that removes the sessions past
  their deadline (at most 1000 per call) and returns the leaves and the next deadline, and
  records that deadline in the index, or removes the stream when nobody is left and no join came
  meanwhile;
- a touch does not wait for Redis: the node queues it, and a background thread sends the queued
  touches in pipelined batches (one round trip for up to 1024 scripts; on a Redis Cluster, the
  calls of a batch go out at once). It also records again, once per `presence_ttl`, the streams
  its sessions are in, so an index entry Redis lost comes back.

Presence is not restored with a session (`X-ANYCABLE-RESTORE-SID`): a session restored on another
node joins again when its channel does, and the presence the old connection held expires after
the TTL unless the same user is present again by then. Presence data, like the session cache,
lives as long as Redis keeps it: see the next section for failures.

## When Redis fails

Each operation has a timeout (`--redis_broker_timeout`). When Redis is unreachable or doesn't
answer in time:

- a broadcast fails with an error and is not delivered; the error is logged. A broadcast that
  timed out may still have been stored, if Redis ran it after the timeout (it is then published
  too when the script publishes, see [Delivery order](#delivery-order)). A `redisx`
  broadcast that fails is not acknowledged, so it is delivered again later: it may then be
  stored twice, with two offsets. Each broadcast carries a token, so a resend of the same
  broadcast by the Redis Cluster client (after a dropped connection) is stored once;
- history reads fail, so a reconnecting client resyncs;
- session commits, restores and touches fail; a client whose session can't be restored is
  authenticated again, as a new session;
- after a connection error, reads and session calls are tried once more on a new connection;
  broadcasts are not, since their offset may already have been assigned. A node that can't
  take writes (`READONLY`, `LOADING`, `MASTERDOWN`, also in Redis 6.2's `ERR Error running
  script ... -READONLY ...` form: a demoted master, a replica that is loading or cut off from
  its master) has run nothing, so every operation, broadcasts included, is tried once more on a
  new connection; if that one answers the same, the back-off below starts;
- operations wait for one connection attempt at a time. After a timeout or a failed attempt,
  they fail at once for about a second (`Redis is unavailable after a failure; retrying after a
  short back-off`) instead of each waiting the full timeout again. These failures are logged at
  most once a second, with the number not logged since; the metrics count each one;
- presence calls fail with an error, logged as other broker errors: the `presence` command
  answers with type `error`, a Pusher `presence-` subscription fails (`failed to load presence
  info`), and the users endpoints of the API and of the Pusher REST API answer `400`. A failed
  join is kept by the session's node: the session's next touch once Redis answers adds it if
  Redis does not have it, and announces the join then. After a failed leave the node no longer
  touches that presence, which expires after the TTL. Joins,
  leaves and expiry passes are not tried again after a connection error: a join or leave that
  Redis ran before the connection dropped is kept, but its announcement can be lost; it is never
  made twice;
- touches fail in the background (logged). A session whose touches fail for longer than
  `presence_ttl` expires: when Redis answers again, an expiry pass announces its leave, and its
  next touch, within `presence_ttl / 2`, adds it back and announces its join again. A node keeps
  the presence of its connected sessions, so presence that Redis lost (a restart without
  persistence, writes lost in a failover) comes back the same way, each session with a new join.

At startup, Cabby connects and loads the scripts. If that fails within the timeout, the server
stops with `failed to start broker, cause: failed to start the Redis broker, cause: ...`.

## Logs and metrics

At startup:

```text
INF Using Redis broker: redis.internal:6379 (key prefix: myapp, history limit: 100, history ttl: 300s, sessions ttl: 300s, presence ttl: 15s)
INF Redis broker is ready (Redis 7.4.12, epochs per stream, publishing to Redis pub/sub) context=broker provider=redis
```

The line ends with `, publishing to Redis pub/sub` when the broadcast script publishes
([Delivery order](#delivery-order)).

Failed operations are logged at error level with `context=broker provider=redis`.

| Metric | Type | Meaning |
|---|---|---|
| `redis_broker_errors_total` | counter | Failed operations, timeouts included |
| `redis_broker_timeouts_total` | counter | Operations that ran out of time |
| `redis_broker_reconnects_total` | counter | Connections opened again after a lost or failed one |
| `redis_broker_epoch_rotations_total` | counter | Streams that got a new epoch because their state was lost or their Redis instance changed |
| `redis_broker_operation_ms` | gauge | Duration of the most recent operation (milliseconds), like `sqlite_batch_write_ms` |

## Redis Cluster and Sentinel

The broker uses the same connection code as Redis pub/sub and broadcasting:

- for Sentinel, set `--redis_sentinels` and give the master name in `--redis_url`
  (`redis://mymaster`, or `mymaster`; deviation D-116);
- for Cluster, list the nodes in `--redis_url`, or give one node: Cabby detects a cluster
  node.

Each stream lives on one cluster node, and its epoch follows that node's instance, so a
restart or failover of one node gives new epochs to the streams it holds and leaves the others
alone. A stream's presence lives on the same node; the presence index lives on the node that
holds the `{presence}` slot, and every join writes it, so that node takes a share of the
presence traffic. Deadlines are read on the clock of the stream's node and the index on the
clock of its own node; clocks that differ between nodes delay an expiry by the difference, and
never make a session that is still touched expire.

### Sentinel and TLS

The scheme of the first `--redis_sentinels` URL decides TLS for the master the Sentinels name:
`rediss://` (or `valkeys://`) means TLS, `redis://` or no scheme means plain. The connections to
the Sentinel nodes are plain, as in AnyCable. The scheme of `--redis_url` is not read.

For Sentinel nodes that accept TLS only, set `--redis_sentinel_tls` (`CABBY_REDIS_SENTINEL_TLS`,
`sentinel_tls` in `[redis]`; Cabby only, deviation D-115). The Sentinel connections then use the
master's `--redis_tls_*` settings: verification, CA and client certificate.

| First Sentinel URL | `--redis_sentinel_tls` | Master | Sentinel nodes |
|---|---|---|---|
| `redis://` | off (default) | plain | plain |
| `redis://` | on | plain | TLS |
| `rediss://` | off (default) | TLS | plain |
| `rediss://` | on | TLS | TLS |

Setting a CA (`--redis_tls_ca_cert_path`) does not turn certificate verification on: until
`--redis_tls_verify` is set, server certificates are not checked, as in AnyCable.

**Upgrading from Cabby 0.4.2 or earlier:** with `rediss://` in `--redis_sentinels`, those versions
used TLS for the Sentinel nodes too. If yours accept TLS only, set `--redis_sentinel_tls`;
without it, connecting to them fails. Cabby says so at startup, at info level:

```text
INF Redis Sentinel connections do not use TLS; rediss:// in --redis_sentinels applies to the master only (set --redis_sentinel_tls=true to use TLS with the Sentinel nodes)
```
