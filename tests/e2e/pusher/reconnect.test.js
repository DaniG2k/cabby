import assert from 'node:assert/strict';
import { test } from 'node:test';
import { member, trigger } from './support/app.js';
import { connect, nextEvent, subscribe, useServer } from './support/clients.js';

const server = useServer();
const RECONNECT_TIMEOUT_MS = 15_000;

test('after a server restart the client reconnects, resubscribes and receives events', async (t) => {
  const a = await connect(t, server, '1');
  const names = ['feed', 'private-feed', 'presence-feed'];
  const channels = await Promise.all(names.map((name) => subscribe(a, name)));
  const socketId = a.connection.socket_id;

  // Cabby tells its clients it is restarting (`pusher:error` 4200) as it shuts down.
  const restarting = nextEvent(a.connection, 'error', RECONNECT_TIMEOUT_MS);
  const resubscribed = Promise.all(
    channels.map((channel) => nextEvent(channel, 'pusher:subscription_succeeded', RECONNECT_TIMEOUT_MS)),
  );
  await server.cabby.restart();
  assert.deepEqual(await restarting, { type: 'PusherError', data: { message: 'server_restart', code: 4200 } });
  await resubscribed;

  assert.equal(a.connection.state, 'connected');
  assert.notEqual(a.connection.socket_id, socketId);
  assert.deepEqual(channels[2].members.me, { id: '1', info: member('1').user_info });

  const received = Promise.all(channels.map((channel) => nextEvent(channel, 'after-restart')));
  await Promise.all(names.map((name) => trigger(server.cabby, name, 'after-restart', { name })));
  assert.deepEqual(
    await received,
    names.map((name) => ({ name })),
  );
});
