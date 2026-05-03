#!/usr/bin/env node
// blink-bench: a redis-benchmark-style load generator.
//   blink-bench [-h host] [-p port] [-c clients] [-n requests] [-t set,get] [-d bytes]
//               [-P pipeline] [-r keyspace] [--threads N] [--json]
// Clients are spread over worker threads so the generator is not the bottleneck. Every request's
// latency is recorded (no histogram buckets), so percentiles are exact. With -P > 1 the latency
// of a request is the round trip of the batch it was sent in, as redis-benchmark reports it.
import net from 'node:net';
import { Worker, isMainThread, parentPort, workerData } from 'node:worker_threads';
import { cpus } from 'node:os';
import { fileURLToPath } from 'node:url';

interface Job {
  host: string;
  port: number;
  clients: number;
  requests: number;
  test: string;
  size: number;
  pipeline: number;
  keyspace: number;
  seed: number;
}

interface WorkerResult {
  latencies: Float64Array;
  count: number;
  errors: number;
}

function commandBytes(test: string, i: number, job: Job, value: string): string {
  const key = job.keyspace > 0 ? 'key:' + String(i % job.keyspace).padStart(12, '0') : 'key:__rand_int__';
  switch (test) {
    case 'set':
      return `*3\r\n$3\r\nSET\r\n$${key.length}\r\n${key}\r\n$${value.length}\r\n${value}\r\n`;
    case 'get':
      return `*2\r\n$3\r\nGET\r\n$${key.length}\r\n${key}\r\n`;
    case 'incr':
      return `*2\r\n$4\r\nINCR\r\n$${key.length}\r\n${key}\r\n`;
    case 'lpush':
      return `*3\r\n$5\r\nLPUSH\r\n$6\r\nmylist\r\n$${value.length}\r\n${value}\r\n`;
    case 'hset':
      return `*4\r\n$4\r\nHSET\r\n$6\r\nmyhash\r\n$${key.length}\r\n${key}\r\n$${value.length}\r\n${value}\r\n`;
    case 'ping':
      return '*1\r\n$4\r\nPING\r\n';
    default:
      throw new Error('unknown test ' + test);
  }
}

/** Count complete top-level replies in a buffer region; returns [replies, bytesConsumed]. */
function countReplies(buf: Buffer, start: number): [number, number] {
  let n = 0;
  let pos = start;
  for (;;) {
    if (pos >= buf.length) break;
    const nl = buf.indexOf(10, pos);
    if (nl < 0) break;
    const t = buf[pos];
    if (t === 0x24) {
      const len = Number(buf.toString('latin1', pos + 1, nl - 1));
      if (len < 0) pos = nl + 1;
      else {
        if (buf.length < nl + 1 + len + 2) break;
        pos = nl + 1 + len + 2;
      }
    } else if (t === 0x2b || t === 0x2d || t === 0x3a) pos = nl + 1;
    else throw new Error('unexpected reply type ' + String.fromCharCode(t));
    n++;
  }
  return [n, pos];
}

function connectWithRetry(host: string, port: number, tries = 50): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    const attempt = (left: number) => {
      const sock = net.connect({ host, port });
      sock.once('connect', () => {
        sock.removeAllListeners('error');
        resolve(sock);
      });
      sock.once('error', (e) => {
        // macOS caps the listen backlog at kern.ipc.somaxconn (128): a burst of connects can be reset.
        if (left > 0) setTimeout(() => attempt(left - 1), 10);
        else reject(e);
      });
    };
    attempt(tries);
  });
}

async function runClients(job: Job): Promise<WorkerResult> {
  const latencies = new Float64Array(job.requests);
  let recorded = 0;
  let issued = 0;
  let errors = 0;
  const value = 'x'.repeat(job.size);
  // Connect every client first (in small groups), then start the clock.
  const socks: net.Socket[] = [];
  for (let c = 0; c < job.clients; c += 16) {
    socks.push(...(await Promise.all(Array.from({ length: Math.min(16, job.clients - c) }, () => connectWithRetry(job.host, job.port)))));
  }
  return new Promise((resolve, reject) => {
    let finished = 0;
    const starters: (() => void)[] = [];
    for (const sock of socks) {
      sock.setNoDelay(true);
      let buf = Buffer.alloc(0);
      let outstanding = 0;
      let sentAt = 0n;
      const sendBatch = () => {
        const n = Math.min(job.pipeline, job.requests - issued);
        if (n <= 0) {
          sock.end();
          return;
        }
        let wire = '';
        for (let k = 0; k < n; k++) wire += commandBytes(job.test, job.seed + issued++, job, value);
        outstanding = n;
        sentAt = process.hrtime.bigint();
        sock.write(wire, 'latin1');
      };
      sock.on('data', (d) => {
        buf = buf.length ? Buffer.concat([buf, d]) : d;
        const [n, used] = countReplies(buf, 0);
        if (n === 0) return;
        if (buf[0] === 0x2d) errors++;
        buf = buf.subarray(used);
        outstanding -= n;
        if (outstanding === 0) {
          const us = Number(process.hrtime.bigint() - sentAt) / 1000;
          for (let k = 0; k < job.pipeline && recorded < latencies.length; k++) latencies[recorded++] = us;
          sendBatch();
        }
      });
      sock.on('error', reject);
      sock.on('close', () => {
        if (++finished === socks.length) resolve({ latencies: latencies.subarray(0, recorded), count: recorded, errors });
      });
      starters.push(sendBatch);
    }
    for (const start of starters) start();
  });
}

if (!isMainThread) {
  const res = await runClients(workerData as Job);
  parentPort!.postMessage(res, [res.latencies.buffer as ArrayBuffer]);
}

export interface BenchResult {
  test: string;
  clients: number;
  pipeline: number;
  size: number;
  requests: number;
  opsPerSec: number;
  p50ms: number;
  p99ms: number;
  p999ms: number;
  maxms: number;
  errors: number;
}

export async function bench(opts: Omit<Job, 'seed'> & { threads: number }): Promise<BenchResult> {
  const threads = Math.max(1, Math.min(opts.threads, opts.clients));
  const t0 = performance.now();
  const parts = await Promise.all(
    Array.from({ length: threads }, (_, t) => {
      const clients = Math.floor(opts.clients / threads) + (t < opts.clients % threads ? 1 : 0);
      const requests = Math.floor(opts.requests / threads) + (t < opts.requests % threads ? 1 : 0);
      const job: Job = { ...opts, clients, requests, seed: t * 1_000_000_000 };
      return new Promise<WorkerResult>((resolve, reject) => {
        const w = new Worker(fileURLToPath(import.meta.url), { workerData: job });
        w.once('message', resolve);
        w.once('error', reject);
      });
    }),
  );
  const seconds = (performance.now() - t0) / 1000;
  const total = parts.reduce((a, p) => a + p.count, 0);
  const all = new Float64Array(total);
  let off = 0;
  for (const p of parts) {
    all.set(p.latencies, off);
    off += p.latencies.length;
  }
  all.sort();
  const pct = (q: number) => all[Math.min(all.length - 1, Math.floor(q * all.length))] / 1000;
  return {
    test: opts.test,
    clients: opts.clients,
    pipeline: opts.pipeline,
    size: opts.size,
    requests: total,
    opsPerSec: Math.round(total / seconds),
    p50ms: round3(pct(0.5)),
    p99ms: round3(pct(0.99)),
    p999ms: round3(pct(0.999)),
    maxms: round3(all[all.length - 1] / 1000),
    errors: parts.reduce((a, p) => a + p.errors, 0),
  };
}

const round3 = (x: number) => Math.round(x * 1000) / 1000;

async function main(): Promise<void> {
  const a = process.argv.slice(2);
  const get = (flag: string, d: string) => {
    const i = a.indexOf(flag);
    return i >= 0 ? a[i + 1] : d;
  };
  const base = {
    host: get('-h', '127.0.0.1'),
    port: Number(get('-p', '6400')),
    clients: Number(get('-c', '50')),
    requests: Number(get('-n', '100000')),
    size: Number(get('-d', '3')),
    pipeline: Number(get('-P', '1')),
    keyspace: Number(get('-r', '100000')),
    threads: Number(get('--threads', String(Math.max(1, Math.min(4, cpus().length >> 1))))),
  };
  const tests = get('-t', 'set,get').split(',');
  const json = a.includes('--json');
  const results: BenchResult[] = [];
  for (const test of tests) {
    const r = await bench({ ...base, test });
    results.push(r);
    if (!json) {
      process.stdout.write(
        `${test.toUpperCase().padEnd(6)} c=${String(r.clients).padEnd(4)} P=${String(r.pipeline).padEnd(3)} ` +
          `${String(r.opsPerSec).padStart(9)} ops/s  p50 ${r.p50ms.toFixed(3)} ms  p99 ${r.p99ms.toFixed(3)} ms  p99.9 ${r.p999ms.toFixed(3)} ms` +
          (r.errors ? `  errors ${r.errors}` : '') +
          '\n',
      );
    }
  }
  if (json) process.stdout.write(JSON.stringify(results, null, 2) + '\n');
}

if (isMainThread && import.meta.main) await main();
