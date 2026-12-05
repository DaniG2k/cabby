// Clients of a test's Cabby server, and waiting for what they receive.
import { after, before } from 'node:test';
import Echo from 'laravel-echo';
import Pusher from 'pusher-js';
import { startAuthEndpoint } from './app.js';
import { APP_KEY, Cabby, HOST } from './cabby.js';

export const EVENT_TIMEOUT_MS = 5_000;

/**
 * Starts a Cabby server and an authorization endpoint before the tests of the
 * file, and stops them after. Returns `{ cabby, endpoint }`, filled in once
 * the tests run.
 */
export function useServer(...cabbyArgs) {
  const server = {};
  let auth;
  before(async () => {
    server.cabby = await Cabby.start(...cabbyArgs);
    auth = await startAuthEndpoint();
    server.endpoint = auth.url;
  });
  after(async () => {
    auth?.close();
    await server.cabby?.stop();
  });
  return server;
}

/** pusher-js connection options for `cabby`: plain WebSocket only, no stats. */
function connectionOptions(cabby) {
  return {
    cluster: 'local',
    wsHost: HOST,
    wsPort: cabby.port,
    forceTLS: false,
    enabledTransports: ['ws'],
    disableStats: true,
  };
}

/**
 * A pusher-js client of `server` connected as `user` (the bearer token the
 * authorization endpoint sees), with other pusher-js `options` if given; it
 * disconnects when the test `t` ends.
 */
export async function connect(t, { cabby, endpoint }, user, options = {}) {
  const pusher = new Pusher(APP_KEY, {
    ...connectionOptions(cabby),
    channelAuthorization: { endpoint, transport: 'ajax', headers: { Authorization: `Bearer ${user}` } },
    ...options,
  });
  t.after(() => pusher.disconnect());
  await connected(pusher);
  return pusher;
}

/**
 * A Laravel Echo client of `server` on pusher-js, authorized with Echo's own
 * options (`authEndpoint`, `auth`); it disconnects when `t` ends.
 */
export async function connectEcho(t, { cabby, endpoint }, user) {
  const echo = new Echo({
    broadcaster: 'pusher',
    Pusher,
    key: APP_KEY,
    ...connectionOptions(cabby),
    authEndpoint: endpoint,
    // Echo's default `auth` object is shared by its instances: give each its own.
    auth: { headers: { Authorization: `Bearer ${user}` } },
  });
  t.after(() => echo.disconnect());
  await connected(echo.connector.pusher);
  return echo;
}

/** Resolves once `pusher` is connected. */
async function connected(pusher) {
  if (pusher.connection.state !== 'connected') await nextEvent(pusher.connection, 'connected');
}

/**
 * Resolves with the first value that `register` passes to the callback it is
 * given; rejects after `timeout` ms, naming `what` was awaited.
 */
export function eventually(register, what, timeout = EVENT_TIMEOUT_MS) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`no ${what} within ${timeout} ms`)), timeout);
    register((value) => {
      clearTimeout(timer);
      resolve(value);
    });
  });
}

/** The data of the next `event` of `emitter`, a pusher-js channel or connection. */
export function nextEvent(emitter, event, timeout) {
  return eventually(
    (resolve) => {
      const handler = (data) => {
        emitter.unbind(event, handler);
        resolve(data);
      };
      emitter.bind(event, handler);
    },
    event,
    timeout,
  );
}

/** Subscribes `pusher` to `name`; resolves with the channel once subscribed. */
export async function subscribe(pusher, name) {
  const channel = pusher.subscribe(name);
  await nextEvent(channel, 'pusher:subscription_succeeded');
  return channel;
}

let flushes = 0;

/**
 * Resolves once Cabby has handled every frame `pusher` sent before: a
 * session's commands run in order, so a new subscription is confirmed after
 * the earlier ones are done.
 */
export async function flushed(pusher) {
  const name = `flush-${++flushes}`;
  await subscribe(pusher, name);
  pusher.unsubscribe(name);
}

/** Collects the data of the events named `event` that `emitter` emits from now on. */
export function record(emitter, event) {
  const events = [];
  emitter.bind(event, (data) => events.push(data));
  return events;
}
