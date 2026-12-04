import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FORBIDDEN_CHANNEL, MISSIGNED_CHANNEL, trigger } from './support/app.js';
import { connect, nextEvent, subscribe, useServer } from './support/clients.js';

const server = useServer();

test('a private channel authorized by the application receives events', async (t) => {
  const a = await connect(t, server, '1');
  const channel = await subscribe(a, 'private-invoices');

  const received = nextEvent(channel, 'invoice-paid');
  await trigger(server.cabby, 'private-invoices', 'invoice-paid', { id: 3 });
  assert.deepEqual(await received, { id: 3 });
});

test('a 403 from the authorization endpoint gives pusher:subscription_error', async (t) => {
  const a = await connect(t, server, '1');
  const channel = a.subscribe(FORBIDDEN_CHANNEL);

  const error = await nextEvent(channel, 'pusher:subscription_error');
  assert.equal(error.type, 'AuthError');
  assert.equal(error.status, 403);
  assert.equal(channel.subscribed, false);
});

// Cabby answers a subscription it refuses, here for its signature, with
// `pusher:error` code 4009: pusher-js reports it as an error of the
// connection, which stays open, and the channel stays unsubscribed.
test('a bad signature is refused with pusher:error 4009', async (t) => {
  const a = await connect(t, server, '1');
  const error = nextEvent(a.connection, 'error');
  const channel = a.subscribe(MISSIGNED_CHANNEL);

  assert.deepEqual(await error, { type: 'PusherError', data: { message: 'rejected', code: 4009 } });
  assert.equal(channel.subscribed, false);
  assert.equal(a.connection.state, 'connected');
  await subscribe(a, 'private-after-refusal');
});
