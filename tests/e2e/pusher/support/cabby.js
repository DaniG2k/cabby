// Runs the `cabby` binary with Pusher enabled, on a free port on 127.0.0.1.
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { fileURLToPath } from 'node:url';
import { setTimeout as sleep } from 'node:timers/promises';

export const APP_ID = 'e2e-app';
export const APP_KEY = 'e2e-key';
export const APP_SECRET = 'e2e-secret';
export const HOST = '127.0.0.1';

const BINARY = process.env.CABBY_BIN ?? fileURLToPath(new URL('../../../../target/release/cabby', import.meta.url));
const START_TIMEOUT_MS = 10_000;
// More than `--shutdown_timeout` below.
const STOP_GRACE_MS = 3_000;

// The port is free when this returns, until cabby binds it: the test files run
// one at a time (`--test-concurrency=1`) so that no other test server takes it.
async function freePort() {
  const server = createServer().listen(0, HOST);
  await once(server, 'listening');
  const { port } = server.address();
  server.close();
  await once(server, 'close');
  return port;
}

export class Cabby {
  #process = null;

  constructor(port, args) {
    this.port = port;
    this.url = `http://${HOST}:${port}`;
    this.args = [
      '--norpc',
      `--host=${HOST}`,
      `--port=${port}`,
      '--broker=memory',
      // HTTP broadcasts on the main port: no Redis, and no second port.
      '--broadcast_adapter=http',
      `--http_broadcast_port=${port}`,
      `--pusher_app_id=${APP_ID}`,
      `--pusher_app_key=${APP_KEY}`,
      `--pusher_secret=${APP_SECRET}`,
      '--shutdown_timeout=1',
      '--log_level=error',
      ...args,
    ];
  }

  /** Starts a server on a free port; `args` are extra command-line options. */
  static async start(...args) {
    const cabby = new Cabby(await freePort(), args);
    await cabby.start();
    return cabby;
  }

  /**
   * Starts the process and waits until its health endpoint answers; on
   * failure, stops the process before throwing.
   */
  async start() {
    const child = spawn(BINARY, this.args, { stdio: ['ignore', 'inherit', 'inherit'] });
    this.#process = child;
    try {
      await this.#healthy(child);
    } catch (error) {
      await this.stop();
      throw error;
    }
  }

  /**
   * Polls the health endpoint, each request bounded by the startup time left.
   * Another server on the port would answer too, so `child` must still be running.
   */
  async #healthy(child) {
    let spawnError;
    child.on('error', (error) => (spawnError = error));
    const deadline = Date.now() + START_TIMEOUT_MS;
    for (let left = START_TIMEOUT_MS; left > 0; left = deadline - Date.now()) {
      if (spawnError || child.exitCode !== null || child.signalCode !== null) {
        const cause = spawnError?.message ?? `code ${child.exitCode}, signal ${child.signalCode}`;
        throw new Error(`cabby exited during startup (${cause})`);
      }
      try {
        if ((await fetch(`${this.url}/health`, { signal: AbortSignal.timeout(left) })).ok) return;
      } catch {
        // Not listening yet, or the request ran out of time.
      }
      await sleep(25);
    }
    throw new Error(`cabby did not answer on ${this.url}/health within ${START_TIMEOUT_MS} ms`);
  }

  /** Stops the process (SIGTERM, then SIGKILL after a grace period) and waits for it to exit. */
  async stop() {
    const child = this.#process;
    this.#process = null;
    // No pid: the process never started.
    if (!child?.pid || child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, 'exit');
    child.kill('SIGTERM');
    const kill = setTimeout(() => child.kill('SIGKILL'), STOP_GRACE_MS);
    await exited;
    clearTimeout(kill);
  }

  /** Stops the server and starts it again on the same port. */
  async restart() {
    await this.stop();
    await this.start();
  }
}
