# Pusher client tests

[pusher-js](https://github.com/pusher/pusher-js) 8 and [Laravel Echo](https://github.com/laravel/echo)
2, run from Node against a release build of `cabby`. CI runs them in the "Pusher clients" job.

Each test file starts its own `cabby` on a free port on 127.0.0.1 (`--norpc`, memory broker,
Pusher app `e2e-app` / key `e2e-key` / secret `e2e-secret`) and an authorization endpoint that
signs private and presence channels as a Laravel application's `/broadcasting/auth` does: the
user is the request's bearer token. Events are triggered through Cabby's Pusher REST API, signed
as the Pusher server libraries sign them. The tests use only localhost.

| File | What it checks |
|---|---|
| `public.test.js` | a public channel receives a REST event |
| `private.test.js` | private channel authorization; a 403 from the endpoint (`pusher:subscription_error`) and a bad signature (`pusher:error` 4009) |
| `presence.test.js` | members, `member_added`, `member_removed` (unsubscribe, and disconnect after `--presence_ttl`); a duplicate subscribe with other `channel_data` is refused and keeps the member data |
| `client-events.test.js` | `client-*` events reach the other subscribers of private and presence channels, and are not delivered on public channels or from a socket not subscribed |
| `reconnect.test.js` | after a restart of `cabby`, the client reconnects, resubscribes and receives events |
| `echo.test.js` | `Echo.channel`, `Echo.private` and `Echo.join` with `listen`, `whisper`, `listenForWhisper`, `error`, `here`, `joining` and `leaving` |

## Running locally

Node is pinned in `.nvmrc`; the dependencies in `package-lock.json`. From the repository root:

```sh
cargo build --release -p cabby-server --bin cabby
cd tests/e2e/pusher
mise x node@$(cat .nvmrc) -- npm ci
mise x node@$(cat .nvmrc) -- npm test
```

(or `nvm use` instead of `mise x node@...`). `CABBY_BIN=/path/to/cabby` tests another binary;
the default is `target/release/cabby`. `npm test -- --test-name-pattern=presence` runs only the
tests whose names match.
