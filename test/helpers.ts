// Shared test helpers: a seeded PRNG, a minimal RESP client, port allocation, and a
// child-process server launcher. Tests only bind ports in 6400-6499 (environment rule).
import { after } from 'node:test';
import net from 'node:net';
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { ReplyParser, type RespValue, RespErrorValue, RespSimpleValue } from '../src/server/resp.ts';
import { encodeCommand } from '../src/core/reply.ts';

export const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

/** Mulberry32: small, fast, seeded. */
export function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Plain-JS view of a reply: simple strings become strings, errors become Error objects. */
export function plain(v: RespValue): unknown {
  if (v instanceof RespSimpleValue) return v.value;
  if (v instanceof RespErrorValue) return new Error(v.message);
  if (Array.isArray(v)) return v.map(plain);
  return v;
}

export class Client {
  readonly sock: net.Socket;
  private parser = new ReplyParser();
  private waiting: ((v: RespValue) => void)[] = [];
  private failWaiting: ((e: Error) => void)[] = [];
  closed = false;

  private constructor(sock: net.Socket) {
    this.sock = sock;
    sock.on('data', (chunk) => {
      this.parser.feed(chunk);
      for (let v = this.parser.next(); v !== undefined; v = this.parser.next()) {
        this.failWaiting.shift();
        this.waiting.shift()?.(v);
      }
    });
    const fail = () => {
      this.closed = true;
      const e = new Error('connection closed');
      for (const f of this.failWaiting.splice(0)) f(e);
      this.waiting = [];
    };
    sock.on('close', fail);
    sock.on('error', () => {});
  }

  static connect(port: number, host = '127.0.0.1'): Promise<Client> {
    return new Promise((resolve, reject) => {
      const s = net.connect({ port, host });
      s.setNoDelay(true);
      s.once('connect', () => resolve(new Client(s)));
      s.once('error', reject);
    });
  }

  /** Send a command; resolves with the raw RESP value. */
  raw(...args: (string | number)[]): Promise<RespValue> {
    return new Promise((resolve, reject) => {
      this.waiting.push(resolve);
      this.failWaiting.push(reject);
      this.sock.write(Buffer.from(encodeCommand(args.map(String)), 'latin1'));
    });
  }

  /** Send a command; error replies reject. */
  async call(...args: (string | number)[]): Promise<unknown> {
    const v = plain(await this.raw(...args));
    if (v instanceof Error) throw v;
    return v;
  }

  /** Write raw bytes and collect replies until `count` arrive or the socket closes. */
  sendBytes(bytes: Buffer, count: number): Promise<RespValue[]> {
    const out: RespValue[] = [];
    return new Promise((resolve) => {
      if (count === 0) return resolve(out);
      for (let i = 0; i < count; i++) {
        this.waiting.push((v) => {
          out.push(v);
          if (out.length === count) resolve(out);
        });
        this.failWaiting.push(() => resolve(out));
      }
      this.sock.write(bytes);
    });
  }

  close(): void {
    this.sock.destroy();
  }
}

let nextPort = 6400 + (process.pid % 20) * 5;
/**
 * Find a free port in 6400-6499. Tests run as parallel processes, so each process starts at an
 * offset derived from its pid and probes forward.
 */
export async function freePort(): Promise<number> {
  for (let tries = 0; tries < 100; tries++) {
    const port = 6400 + ((nextPort++ - 6400) % 100);
    const ok = await new Promise<boolean>((resolve) => {
      const srv = net.createServer();
      srv.once('error', () => resolve(false));
      srv.listen(port, '127.0.0.1', () => srv.close(() => resolve(true)));
    });
    if (ok) return port;
  }
  throw new Error('no free port in 6400-6499');
}

export function tempDir(prefix = 'blink-test-'): string {
  return mkdtempSync(path.join(tmpdir(), prefix));
}

export interface Spawned {
  proc: ChildProcess;
  port: number;
  dir: string;
  output: () => string;
  stop: (signal?: NodeJS.Signals) => Promise<number | null>;
}

// A failed test skips its own shutdown. Without this its servers keep the test process alive forever.
// The drills and benchmarks import this file too, outside the test runner.
const running = new Set<ChildProcess>();
if (process.env.NODE_TEST_CONTEXT) {
  after(() => {
    for (const proc of running) proc.kill('SIGKILL');
  });
}

/** Start blink-server as a child process and wait until it accepts connections. */
export async function spawnServer(args: string[], opts: { port?: number; dir?: string } = {}): Promise<Spawned> {
  const port = opts.port ?? (await freePort());
  const dir = opts.dir ?? tempDir();
  const proc = spawn(process.execPath, [path.join(ROOT, 'bin/blink-server.ts'), '--port', String(port), '--dir', dir, ...args], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let out = '';
  proc.stdout!.on('data', (d) => (out += d));
  proc.stderr!.on('data', (d) => (out += d));
  running.add(proc);
  const exited = new Promise<number | null>((resolve) => proc.once('exit', (code) => resolve(code)));
  void exited.then(() => running.delete(proc));
  const deadline = Date.now() + 10_000;
  for (;;) {
    if (proc.exitCode !== null) throw new Error('server exited early:\n' + out);
    try {
      const c = await Client.connect(port);
      const pong = await c.call('PING');
      c.close();
      if (pong === 'PONG') break;
    } catch {
      /* not up yet, or still loading */
    }
    if (Date.now() > deadline) throw new Error('server did not start:\n' + out);
    await sleep(25);
  }
  return {
    proc,
    port,
    dir,
    output: () => out,
    stop: (signal: NodeJS.Signals = 'SIGTERM') => {
      if (proc.exitCode === null && proc.signalCode === null) proc.kill(signal);
      return exited;
    },
  };
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Poll until fn returns truthy or the timeout passes. */
export async function until<T>(fn: () => Promise<T> | T, timeoutMs = 5000, everyMs = 20): Promise<T> {
  const end = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) throw new Error('condition not met in time');
    await sleep(everyMs);
  }
}
