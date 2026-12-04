// The application side: an authorization endpoint for private and presence
// channels, as a Laravel application serves at /broadcasting/auth, and the
// signed Pusher REST API calls its backend makes.
import { createHash, createHmac } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { APP_ID, APP_KEY, APP_SECRET, HOST } from './cabby.js';

/** Channels whose authorization the endpoint refuses with 403. */
export const FORBIDDEN_CHANNEL = 'private-forbidden';
/** Channels the endpoint authorizes with a signature made with another secret. */
export const MISSIGNED_CHANNEL = 'private-missigned';

const hmac = (secret, text) => createHmac('sha256', secret).update(text).digest('hex');

/** The presence member of the user `id`. */
export const member = (id) => ({ user_id: id, user_info: { id, name: `User ${id}` } });

/**
 * The body of a successful authorization response: the `auth` signature of
 * `socketId` and `channel`, and for a presence channel the member data
 * (`channelData`, by default the member of `userId`).
 */
export function authorize(socketId, channel, userId, { secret = APP_SECRET, channelData } = {}) {
  if (!channel.startsWith('presence-')) {
    return { auth: `${APP_KEY}:${hmac(secret, `${socketId}:${channel}`)}` };
  }
  const data = JSON.stringify(channelData ?? member(userId));
  return { auth: `${APP_KEY}:${hmac(secret, `${socketId}:${channel}:${data}`)}`, channel_data: data };
}

function respond(res, status, body) {
  res.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));
}

/**
 * Serves the authorization endpoint on a free port. The user is the bearer
 * token of the request, as with Laravel Sanctum. Returns the endpoint's URL
 * and a function that stops the server.
 */
export async function startAuthEndpoint() {
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    const form = new URLSearchParams(body);
    const socketId = form.get('socket_id');
    const channel = form.get('channel_name');
    const userId = req.headers.authorization?.match(/^Bearer (.+)$/)?.[1];

    if (!socketId || !channel || !userId) return respond(res, 400, { message: 'bad request' });
    if (channel === FORBIDDEN_CHANNEL) return respond(res, 403, { message: 'forbidden' });
    const secret = channel === MISSIGNED_CHANNEL ? 'another-secret' : APP_SECRET;
    respond(res, 200, authorize(socketId, channel, userId, { secret }));
  });
  server.listen(0, HOST);
  await once(server, 'listening');
  return {
    url: `http://${HOST}:${server.address().port}/broadcasting/auth`,
    close: () => server.close(),
  };
}

/**
 * A request to the Pusher REST API of `cabby`, signed as the Pusher server
 * libraries sign it (`auth_version=1.0`). Returns the response's JSON body.
 */
async function rest(cabby, method, path, body) {
  const params = {
    auth_key: APP_KEY,
    auth_timestamp: Math.floor(Date.now() / 1000),
    auth_version: '1.0',
    ...(body && { body_md5: createHash('md5').update(body).digest('hex') }),
  };
  const query = Object.keys(params)
    .sort()
    .map((key) => `${key}=${params[key]}`)
    .join('&');
  const signature = hmac(APP_SECRET, `${method}\n${path}\n${query}`);
  const res = await fetch(`${cabby.url}${path}?${query}&auth_signature=${signature}`, {
    method,
    body,
    headers: body ? { 'content-type': 'application/json' } : {},
  });
  if (!res.ok) throw new Error(`${method} ${path}: ${res.status} ${await res.text()}`);
  return res.json();
}

/**
 * Triggers the event `name` with `data` on `channel` through the REST API;
 * with `socketId`, every subscriber but that socket gets it (Laravel's `toOthers()`).
 */
export function trigger(cabby, channel, name, data = {}, socketId = undefined) {
  const event = { name, channel, data: JSON.stringify(data), socket_id: socketId };
  return rest(cabby, 'POST', `/apps/${APP_ID}/events`, JSON.stringify(event));
}

/** The sorted user ids of the presence `channel`, from the REST API. */
export async function presenceUserIds(cabby, channel) {
  const { users } = await rest(cabby, 'GET', `/apps/${APP_ID}/channels/${channel}/users`);
  return users.map((user) => user.id).sort();
}
