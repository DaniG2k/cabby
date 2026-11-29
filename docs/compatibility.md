# Compatibility

Cabby is a port of AnyCable's open-source Go server at the commit pinned in
[`compat/upstream.lock`](../compat/upstream.lock) (`anycable/anycable@ef995afb`, server version
1.6.22). It was built tests-first: the whole upstream test corpus of 1.6.21, 923 cases (Go unit
tests, Benchi, go-mruby, feature tests and the AnyT conformance suite), was translated to Rust and
verified against the Go server before any Cabby code was written, and the 42 cases 1.6.22 added
were translated and verified the same way before Cabby followed them. Of the 965 cases, 934 are
verified against Go; 31 test behavior Go can't expose and run against Cabby only. 964 pass
against Cabby; 1 is retired by design (telemetry, D-058)
([`compat/test-map.json`](../compat/test-map.json), summarized by `cargo xtask report`).

Cabby's own documentation is at [docs.cabbyhq.com](https://docs.cabbyhq.com/install); the
[AnyCable server docs](https://docs.anycable.io) describe the features the two share. Intended
differences from the Go server, such as Redis 6 or later for pub/sub, are recorded in
[`compat/deviations.md`](../compat/deviations.md), most with a pinning test. AnyCable Pro features
are out of scope.

Every finding from an [independent review](review/2026-11-fable-review.md) is fixed with a
regression test.

## Migrating from AnyCable

Swap the `anycable-go` binary for `cabby`; your `anycable.toml`, `ANYCABLE_*` variables and
flags keep working, and `anycable-rails` and your channels need no changes. The image
(`ghcr.io/danig2k/cabby`) differs from a plain binary in two defaults: it listens on `0.0.0.0` and
takes broadcasts over HTTP only. If your app broadcasts through Redis, set
`CABBY_BROADCAST_ADAPTER` or `ANYCABLE_BROADCAST_ADAPTER` (for example `http,redisx,redis`);
Cabby warns at startup when a Redis URL is set but no broadcast adapter uses it (with
`--broker=redis`, whenever no broadcast adapter reads from Redis). Rename
to `cabby.toml` and `CABBY_*` when convenient ([`docs/configuration.md`](configuration.md)).
Two things look different: `cabby --version` prints `cabby 0.5.9 (AnyCable 1.6.22 compatible)`
instead of `1.6.22`, and Cabby sends no telemetry. The `x-anycable-version` header still says
`1.6.22`; `x-cabby-version` next to it gives Cabby's version. Cabby also reads `X-Cabby-*` request
headers and `cabby-token.<jwt>` subprotocols, sends `x-cabby-meta-<key>` RPC headers next to the
AnyCable ones, and names its metrics `cabby_*` with `--metrics_namespace=cabby`
([`docs/configuration.md`](configuration.md#cabbys-names-for-request-and-response-headers)). The application secret set to `none` (`--secret=none`, `ANYCABLE_SECRET=none`,
`secret = "none"`) is treated as not set, as in AnyCable 1.6.22, and Cabby logs a warning at
startup; remove the setting, or set a real secret. `none` still turns off a single secret, such
as `--http_rpc_secret=none` (D-086, [`docs/configuration.md`](configuration.md#secrets-and-none)).
`--allowed_origins` also accepts full origins such as `https://app.example.com`, which never
match in AnyCable, and Cabby warns at startup about entries that can never match (D-128,
[`docs/configuration.md`](configuration.md#allowed-origins)).

## Supported for compatibility

These features work, are covered by the translated tests, and stay supported so that existing
AnyCable deployments can switch without changes. For new setups, prefer the alternative in the
last column.

| Feature | What it does | For new setups |
|---|---|---|
| Embedded NATS (`--embed_nats`) | Runs a `nats-server` as a supervised child process ([`docs/enats.md`](enats.md)). You install `nats-server` yourself; release artifacts don't include it | an external NATS server (`--nats_servers`), for example the official `nats` image |
| CableReady streams (`--cable_ready`) | Verifies signed CableReady stream names | Turbo Streams (`--turbo_streams`) or signed streams |
| Legacy Redis pub/sub broadcasting (`--broadcast_adapter=redis`) | Takes broadcasts from a Redis pub/sub channel | `http` or `redisx` (Redis streams) broadcasting |
| StatsD metrics (`--statsd_host`) | Sends metrics to a StatsD server | Prometheus (`--metrics_http`) |
| mruby metrics formatters (`--metrics_log_formatter`) | Formats metrics log lines with a Ruby script ([`docs/mruby.md`](mruby.md)). A build feature, off by default and not in release builds | Prometheus, or the default log format |

## Runtime dependencies

Two features run third-party code that Cabby doesn't rewrite in Rust: embedded NATS starts the
official `nats-server`, a Go binary, as a child process ([`docs/enats.md`](enats.md), D-026), and
the `mruby` build feature links mruby 1.2.0, a C library ([`docs/mruby.md`](mruby.md)). Release
builds contain neither.

## Fixes over the reference server

- **Redis silently drops a subscription** ([AnyCable issue 275](https://github.com/anycable/anycable/issues/275)):
  the Go server stops delivering broadcasts until it is restarted. Cabby resubscribes within about
  1 s, or notices a half-open connection within about 10 s through a heartbeat.
- **Redis Streams broadcasting** (`--broadcast_adapter=redisx`): a read takes at most 1000
  entries, so after an outage the backlog is shared by the servers that read it, and entries are
  not broadcast a second time by servers that claim them while the first works through a large
  reply (D-109).
  Claiming the entries of a stopped server goes through its whole pending list, 100 entries a
  pass, so entries whose handling keeps failing don't hold back the ones after them (D-110).
  A failure that repeats on every attempt (a value of another type at the stream key) is
  retried after a growing delay, up to 8 to 16 s, instead of every 250 ms (D-111).
- **Pusher presence channels**: the socket that joins gets no `pusher_internal:member_added` for
  its own user; only the other subscribers do, as with Pusher. The Go server sends it to the
  joining socket too, so Laravel Echo's `joining` callback runs for the current user (D-136).
- **Live order of concurrent broadcasts**: in the Go server, storing a broadcast and handing it
  to the fan-out are separate steps, so two broadcasts to one stream handled at the same moment
  can reach subscribers in the reverse order of their offsets. Cabby hands a stream's broadcasts
  over in offset order ([Delivery order](#delivery-order), D-144).

## Delivery order

Every broadcast to a stream gets the next offset, and clients that miss messages catch up by
offset. On one server, every client (Action Cable, Turbo Streams, SSE, Pusher) gets a stream's
stored broadcasts in offset order. With several servers, each server delivers what reaches it
through pub/sub:

| Broker | Pub/sub | What a subscriber on any server gets in offset order |
|---|---|---|
| memory, SQLite | none (one server) | every message of the stream |
| memory, SQLite | Redis, NATS, Postgres | the messages of each server (every server has its own history and offsets) |
| Redis | Redis, same Redis settings (the default) | every message of the stream, whichever server stored it |
| Redis | NATS, Postgres, or Redis elsewhere | the messages that went through each server |
| NATS | any | the messages that went through each server |
| Postgres | any | the messages that went through each server |

How:

- **Memory and SQLite brokers** store a broadcast and hand it over as one step per stream; other
  streams don't wait.
- **Redis broker with Redis pub/sub** on the same Redis: the script that stores a broadcast also
  publishes it on the stream's channel. Redis runs a stream's scripts one after the other, so
  the channel carries the stream in offset order to every server, and a stored broadcast is
  always published ([Redis broker](redis-broker.md#delivery-order)).
- **The other brokers** store over the network. A server hands its broadcasts to pub/sub in
  offset order: a message waits until the broadcasts to the same stream that this server sent
  before its store was answered are answered too, and the stream's broadcasts keep going to the
  store without waiting for each other. Another server's broadcasts go through that server's
  own pub/sub connection, so messages that went through different servers can arrive in either
  order.

Not covered: transient broadcasts (they have no offset), and messages a server misses while its
pub/sub connection is down (clients catch up from history).

## Presence across servers

AnyCable keeps presence in each server's memory broker: with several servers, a client sees the
members connected to its own server only. In Cabby, the Redis broker (`--broker=redis`) keeps one
member list per stream for all servers on the same Redis, with one join and one leave per user
in the cluster (D-143, [`docs/redis-broker.md`](redis-broker.md#presence)). The memory and SQLite
brokers keep presence per server, as AnyCable's memory broker does; the NATS and Postgres brokers
keep none ([`docs/configuration.md`](configuration.md#presence-and-the-broker)).
