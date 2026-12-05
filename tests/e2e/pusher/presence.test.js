import assert from 'node:assert/strict';
import { test } from 'node:test';
import { authorize, member, presenceUserIds, trigger } from './support/app.js';
import { connect, EVENT_TIMEOUT_MS, flushed, nextEvent, record, subscribe, useServer } from './support/clients.js';

// A closed socket's presence lasts until `--presence_ttl` passes after its
// last keepalive; a short TTL keeps the disconnect case quick.
const PRESENCE_TTL_S = 2;
const server = useServer(`--presence_ttl=${PRESENCE_TTL_S}`);

/** The members of a pusher-js presence channel, by user id. */
const members = (channel) => {
  const byId = {};
  channel.members.each(({ id, info }) => (byId[id] = info));
  return byId;
};

test('presence members, member_added and member_removed', async (t) => {
  const [a, b, c] = await Promise.all(['1', '2', '3'].map((user) => connect(t, server, user)));
  const room = await subscribe(a, 'presence-lobby');
  assert.deepEqual(members(room), { 1: member('1').user_info });
  assert.equal(room.members.me.id, '1');

  const added = nextEvent(room, 'pusher:member_added');
  const roomB = await subscribe(b, 'presence-lobby');
  assert.deepEqual(await added, { id: '2', info: member('2').user_info });
  assert.deepEqual(members(roomB), { 1: member('1').user_info, 2: member('2').user_info });
  assert.equal(room.members.count, 2);
  assert.deepEqual(await presenceUserIds(server.cabby, 'presence-lobby'), ['1', '2']);

  // Leaving by unsubscribing.
  const removed = nextEvent(room, 'pusher:member_removed');
  b.unsubscribe('presence-lobby');
  assert.deepEqual(await removed, { id: '2', info: member('2').user_info });
  assert.deepEqual(members(room), { 1: member('1').user_info });

  // Leaving by disconnecting: the member is removed once its presence expires.
  const joined = nextEvent(room, 'pusher:member_added');
  await subscribe(c, 'presence-lobby');
  assert.equal((await joined).id, '3');
  const expired = nextEvent(room, 'pusher:member_removed', EVENT_TIMEOUT_MS + PRESENCE_TTL_S * 3_000);
  c.disconnect();
  assert.deepEqual(await expired, { id: '3', info: member('3').user_info });
  assert.deepEqual(await presenceUserIds(server.cabby, 'presence-lobby'), ['1']);
});

test('a duplicate subscribe with other channel_data is ignored and keeps the member data', async (t) => {
  const channel = 'presence-duplicate';
  const [a, b] = await Promise.all([connect(t, server, '10'), connect(t, server, '20')]);
  const roomA = await subscribe(a, channel);
  const addedForA = nextEvent(roomA, 'pusher:member_added');
  const roomB = await subscribe(b, channel);
  await addedForA;
  const addedForB = record(roomB, 'pusher:member_added');
  const refusals = record(a.connection, 'error');

  // A second, validly signed subscribe from a's socket as another user.
  const other = { user_id: '11', user_info: { id: '11', name: 'Someone else' } };
  a.send_event('pusher:subscribe', {
    channel,
    ...authorize(a.connection.socket_id, channel, '10', { channelData: other }),
  });
  await flushed(a);

  assert.deepEqual(refusals, []);
  assert.deepEqual(members(roomA), { 10: member('10').user_info, 20: member('20').user_info });
  assert.deepEqual(await presenceUserIds(server.cabby, channel), ['10', '20']);

  // A member joining now sees a's original data, and b is told of that member only.
  const c = await connect(t, server, '30');
  const joined = nextEvent(roomB, 'pusher:member_added');
  const roomC = await subscribe(c, channel);
  assert.deepEqual(members(roomC), {
    10: member('10').user_info,
    20: member('20').user_info,
    30: member('30').user_info,
  });
  await joined;
  assert.deepEqual(addedForB, [{ id: '30', info: member('30').user_info }]);

  // a leaves as the user it joined as.
  const removed = nextEvent(roomB, 'pusher:member_removed');
  a.unsubscribe(channel);
  assert.equal((await removed).id, '10');
});

// A Laravel application signs `$user->id`, a JSON number: Cabby takes the
// number's text as the user id, so 10 and "10" are one member.
test('a numeric presence user_id is the member with that id as text', async (t) => {
  const channel = 'presence-numeric';
  const numeric = { user_id: 10, user_info: { id: 10, name: 'User 10' } };
  const [a, b, c] = await Promise.all([
    connect(t, server, '1'),
    connect(t, server, '10', {
      channelAuthorization: {
        customHandler: ({ socketId, channelName }, callback) =>
          callback(null, authorize(socketId, channelName, '10', { channelData: numeric })),
      },
    }),
    connect(t, server, '10'),
  ]);
  const roomA = await subscribe(a, channel);

  const added = nextEvent(roomA, 'pusher:member_added');
  const roomB = await subscribe(b, channel);
  assert.deepEqual(await added, { id: '10', info: numeric.user_info });
  assert.deepEqual(Object.keys(members(roomB)), ['1', '10']);

  // The same user as text: no second member, and no second member_added.
  const addedLater = record(roomA, 'pusher:member_added');
  const roomC = await subscribe(c, channel);
  assert.deepEqual(members(roomC), { 1: member('1').user_info, 10: numeric.user_info });
  await flushed(c);
  const marker = nextEvent(roomA, 'marker');
  await trigger(server.cabby, channel, 'marker');
  await marker;
  assert.deepEqual(addedLater, []);
  assert.deepEqual(await presenceUserIds(server.cabby, channel), ['1', '10']);
});
