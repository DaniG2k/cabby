# NATS: when it goes away and comes back

Cabby talks to NATS for the NATS broker (`--broker=nats`, JetStream), NATS pub/sub
(`--pubsub=nats`) and the legacy NATS broadcast adapter (`--broadcast_adapter=nats`), and starts a
NATS server itself with embedded NATS (`--embed_nats`, [`docs/enats.md`](enats.md)). Each of these
holds its own connection, set by `--nats_servers` and the `[nats]` section of the configuration
file.

## Losing the connection

A connection that breaks is tried again in the background:

| Attempt | Wait before it |
|---|---|
| 1st after the loss | none |
| 2nd | 250 ms |
| 3rd, 4th, 5th | 2-4 s, 4-8 s, 8-16 s |
| later ones | 16-30 s, then 30 s |

The attempts go on until NATS answers: `max_reconnect_attempts` in `[nats]` is `-1` (no limit) by
default. A connection made starts the count again.

What the server says meanwhile:

- **Logs.** Each connection logs the loss once, `WRN connection failed` with `error=disconnected`,
  and the recovery once, `INF connection restored` with the server's URL (`context=broker
  provider=nats` for the broker, `context=pubsub` for pub/sub). The attempts are logged at debug
  level only (`next NATS reconnect attempt in 4s`). A first connection that fails at startup logs
  `WRN connection failed` once, with the reason.
- **Broadcasts.** With the NATS broker, a broadcast that cannot be stored answers `501`.
- **Other servers.** Broadcasts made on other servers don't reach this server's clients until its
  pub/sub connection is back.
- **`/health`** keeps answering `200`, as it does when Redis or PostgreSQL is gone: it tells that
  the process serves its clients, not that every service it uses answers. Watch the logs for the
  state of NATS.

When the connection is back, pub/sub subscribes to every stream again, and the messages its clients
missed meanwhile are delivered from the broker's history (with the NATS, Redis or PostgreSQL
broker; see [`docs/compatibility.md`](compatibility.md#after-a-pubsub-outage)).

## A limit on the attempts

`max_reconnect_attempts = N` with `N` above 0 allows `N` attempts in a row. A connection that uses
them up is closed for good, and the server exits with status 1 and
`failed to reconnect to NATS: attempts exceeded`, as it does when Redis pub/sub runs out of
attempts: a supervisor (systemd, Docker, Kubernetes) then starts it again. `0` allows one attempt
(deviation D-024).

`--print-config` writes the setting with its value. A configuration file printed by Cabby 0.5.10
or earlier holds `max_reconnect_attempts = 5`: with it, a server that loses NATS for 15 to 30
seconds exits. Remove the line, or set it to `-1`, to keep trying.

## Embedded NATS

With `--embed_nats`, the connections go to the `nats-server` that Cabby runs as a child process,
and they follow the same rules. If that process exits, Cabby exits too (deviation D-044): there is
nothing to wait for.
