import assert from 'node:assert/strict';
import { test } from 'node:test';
import { FORBIDDEN_CHANNEL, member, trigger } from './support/app.js';
import { connectEcho, eventually, useServer } from './support/clients.js';

const server = useServer();

/** Resolves once the Echo `channel` is subscribed. */
const subscribed = (channel) => eventually((resolve) => channel.subscribed(resolve), 'subscription');

/** The first value the Echo `channel` passes to the callback of `method(name, callback)`. */
const first = (channel, method, name) => eventually((resolve) => channel[method](name, resolve), `${method}(${name})`);

test('Echo.channel listens to a Laravel event triggered through the REST API', async (t) => {
  const echo = await connectEcho(t, server, '1');
  const channel = echo.channel('orders');
  const shipped = first(channel, 'listen', 'OrderShipped');
  await subscribed(channel);

  await trigger(server.cabby, 'orders', 'App\\Events\\OrderShipped', { order: { id: 5 } });
  assert.deepEqual(await shipped, { order: { id: 5 } });
});

test('Echo.private listens to events and whispers to the other clients', async (t) => {
  const [a, b] = await Promise.all([connectEcho(t, server, '1'), connectEcho(t, server, '2')]);
  const [channelA, channelB] = [a.private('chat.1'), b.private('chat.1')];
  const paid = first(channelA, 'listen', '.invoice.paid');
  const typing = first(channelB, 'listenForWhisper', 'typing');
  await Promise.all([subscribed(channelA), subscribed(channelB)]);

  await trigger(server.cabby, 'private-chat.1', 'invoice.paid', { amount: 12 });
  assert.deepEqual(await paid, { amount: 12 });

  channelA.whisper('typing', { name: 'User 1' });
  assert.deepEqual(await typing, { name: 'User 1' });
});

test('Echo.private reports a refused authorization through error()', async (t) => {
  const echo = await connectEcho(t, server, '1');
  const channel = echo.private(FORBIDDEN_CHANNEL.replace(/^private-/, ''));

  const error = await eventually((resolve) => channel.error(resolve), 'error()');
  assert.equal(error.status, 403);
});

test('Echo.join: here, joining, leaving and whispers', async (t) => {
  const [a, b] = await Promise.all([connectEcho(t, server, '1'), connectEcho(t, server, '2')]);
  const roomA = a.join('room.1');
  const hereA = eventually((resolve) => roomA.here(resolve), 'here()');
  assert.deepEqual(await hereA, [member('1').user_info]);

  const joining = eventually((resolve) => roomA.joining(resolve), 'joining()');
  const roomB = b.join('room.1');
  const hereB = eventually((resolve) => roomB.here(resolve), 'here()');
  assert.deepEqual(await hereB, [member('1').user_info, member('2').user_info]);
  assert.deepEqual(await joining, member('2').user_info);

  const wave = first(roomA, 'listenForWhisper', 'wave');
  roomB.whisper('wave', { from: '2' });
  assert.deepEqual(await wave, { from: '2' });

  const leaving = eventually((resolve) => roomA.leaving(resolve), 'leaving()');
  b.leave('room.1');
  assert.deepEqual(await leaving, member('2').user_info);
});
