import assert from 'node:assert/strict';
import { test } from 'node:test';
import { trigger } from './support/app.js';
import { connect, flushed, nextEvent, record, subscribe, useServer } from './support/clients.js';

// Cabby takes client events on every private and presence channel; it has no
// setting that turns them off.
const server = useServer();

for (const channelName of ['private-typing', 'presence-typing']) {
  test(`client events on ${channelName.split('-')[0]} channels reach the other subscribers`, async (t) => {
    const [a, b] = await Promise.all([connect(t, server, '1'), connect(t, server, '2')]);
    const [channelA, channelB] = await Promise.all([subscribe(a, channelName), subscribe(b, channelName)]);
    const echoed = record(channelA, 'client-typing');

    const received = nextEvent(channelB, 'client-typing');
    channelA.trigger('client-typing', { user: '1', text: 'hel' });
    assert.deepEqual(await received, { user: '1', text: 'hel' });

    // The sender does not get its own client event back.
    const marker = nextEvent(channelA, 'marker');
    await trigger(server.cabby, channelName, 'marker');
    await marker;
    assert.deepEqual(echoed, []);
  });
}

// Cabby drops these client events without telling the sender: no
// `pusher:error` comes back, and the connection stays open.
test('client events are not delivered on public channels or by non-subscribers', async (t) => {
  const [a, b] = await Promise.all([connect(t, server, '1'), connect(t, server, '2')]);
  const [publicA, publicB] = await Promise.all([subscribe(a, 'lobby'), subscribe(b, 'lobby')]);
  const privateB = await subscribe(b, 'private-closed');
  const delivered = [record(publicB, 'client-hello'), record(privateB, 'client-hello')];
  const errors = record(a.connection, 'error');

  publicA.trigger('client-hello', { via: 'public' });
  a.send_event('client-hello', { via: 'unsubscribed' }, 'private-closed');
  await flushed(a);

  const markers = Promise.all([nextEvent(publicB, 'marker'), nextEvent(privateB, 'marker')]);
  await Promise.all([trigger(server.cabby, 'lobby', 'marker'), trigger(server.cabby, 'private-closed', 'marker')]);
  await markers;
  assert.deepEqual(delivered, [[], []]);
  assert.deepEqual(errors, []);
  assert.equal(a.connection.state, 'connected');
});
