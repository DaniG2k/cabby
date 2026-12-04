import assert from 'node:assert/strict';
import { test } from 'node:test';
import { trigger } from './support/app.js';
import { connect, nextEvent, record, subscribe, useServer } from './support/clients.js';

const server = useServer();

test('a public channel receives the events triggered through the REST API', async (t) => {
  const [a, b] = await Promise.all([connect(t, server, '1'), connect(t, server, '2')]);
  const [channelA, channelB] = await Promise.all([subscribe(a, 'orders'), subscribe(b, 'orders')]);

  const received = Promise.all([nextEvent(channelA, 'order-shipped'), nextEvent(channelB, 'order-shipped')]);
  await trigger(server.cabby, 'orders', 'order-shipped', { id: 7, items: ['book'] });

  const data = { id: 7, items: ['book'] };
  assert.deepEqual(await received, [data, data]);
});

test('an event triggered with a socket_id skips that socket', async (t) => {
  const [a, b] = await Promise.all([connect(t, server, '1'), connect(t, server, '2')]);
  const [channelA, channelB] = await Promise.all([subscribe(a, 'comments'), subscribe(b, 'comments')]);
  const toA = record(channelA, 'comment-posted');

  const received = nextEvent(channelB, 'comment-posted');
  const markers = Promise.all([nextEvent(channelA, 'marker'), nextEvent(channelB, 'marker')]);
  await trigger(server.cabby, 'comments', 'comment-posted', { id: 1 }, a.connection.socket_id);
  await trigger(server.cabby, 'comments', 'marker');

  assert.deepEqual(await received, { id: 1 });
  await markers;
  assert.deepEqual(toA, []);
});
