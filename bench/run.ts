// Benchmark matrix: GET and SET at several client counts, pipelining, and the cost of AOF fsync
// policies. Starts its own blink-server per configuration on a port in 6400-6499, runs
// blink-bench against it (generator in worker threads on the same machine), takes the median of
// three runs, and writes bench/results/throughput.json and .md.
//
// Usage: node bench/run.ts [--quick]
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { bench, type BenchResult } from '../bin/blink-bench.ts';
import { ROOT, spawnServer, type Spawned } from '../test/helpers.ts';

const quick = process.argv.includes('--quick');
const reps = quick ? 1 : 3;
const clientCounts = [1, 10, 50, 100, 200];

interface Row extends BenchResult {
  config: string;
}

async function median(server: Spawned, test: string, clients: number, pipeline: number, requests: number): Promise<BenchResult> {
  const runs: BenchResult[] = [];
  for (let i = 0; i < reps; i++) {
    runs.push(
      await bench({
        host: '127.0.0.1',
        port: server.port,
        clients,
        requests,
        test,
        size: 32,
        pipeline,
        keyspace: 100_000,
        threads: Math.min(4, clients),
      }),
    );
  }
  runs.sort((a, b) => a.opsPerSec - b.opsPerSec);
  return runs[runs.length >> 1];
}

const rows: Row[] = [];
const loadBefore = os.loadavg().map((x) => Math.round(x * 100) / 100);
const print = (r: Row) =>
  console.log(
    `${r.config.padEnd(22)} ${r.test.toUpperCase().padEnd(4)} c=${String(r.clients).padEnd(4)} P=${String(r.pipeline).padEnd(3)} ${String(r.opsPerSec).padStart(8)} ops/s  p50 ${r.p50ms.toFixed(3)}  p99 ${r.p99ms.toFixed(3)} ms`,
  );

async function withServer(config: string, args: string[], fn: (s: Spawned) => Promise<void>): Promise<void> {
  const s = await spawnServer(args);
  try {
    // Warm up V8 and fill the keyspace so GETs hit.
    await bench({ host: '127.0.0.1', port: s.port, clients: 50, requests: 200_000, test: 'set', size: 32, pipeline: 16, keyspace: 100_000, threads: 4 });
    await fn(s);
  } finally {
    await s.stop();
    fs.rmSync(s.dir, { recursive: true, force: true });
  }
  void config;
}

const n = (clients: number) => (quick ? 30_000 : clients === 1 ? 60_000 : 300_000);

await withServer('cache (no AOF)', ['--appendonly', 'no'], async (s) => {
  for (const test of ['set', 'get']) {
    for (const c of clientCounts) {
      const r = { config: 'cache (no AOF)', ...(await median(s, test, c, 1, n(c))) };
      rows.push(r);
      print(r);
    }
    const r = { config: 'cache (no AOF)', ...(await median(s, test, 50, 16, quick ? 100_000 : 1_000_000)) };
    rows.push(r);
    print(r);
  }
});

for (const policy of ['everysec', 'always'] as const) {
  const config = `AOF appendfsync ${policy}`;
  await withServer(config, ['--appendonly', 'yes', '--appendfsync', policy, '--auto-aof-rewrite-percentage', '0'], async (s) => {
    for (const c of [1, 50]) {
      const r = { config, ...(await median(s, 'set', c, 1, policy === 'always' ? (quick ? 2_000 : c === 1 ? 3_000 : 30_000) : n(c))) };
      rows.push(r);
      print(r);
    }
  });
}

const machine = {
  cpu: os.cpus()[0]?.model ?? 'unknown',
  cores: os.cpus().length,
  memoryGb: Math.round(os.totalmem() / 1024 ** 3),
  platform: `${process.platform} ${os.release()} ${process.arch}`,
  node: process.versions.node,
};
const setup = {
  method:
    'blink-server and blink-bench on the same machine over loopback TCP. Generator: up to 4 worker threads, each client sends one request (or one pipeline batch) and waits for the reply. 32-byte values, 100,000-key keyspace, keys pre-filled. Median of 3 runs per row. Latency is per request round trip (per batch with -P).',
  reps,
  // This machine was shared with other work while the benchmark ran; the load average says how busy.
  loadAverage1mBefore: loadBefore[0],
  loadAverage1mAfter: Math.round(os.loadavg()[0] * 100) / 100,
};
const outDir = path.join(ROOT, 'bench/results');
fs.mkdirSync(outDir, { recursive: true });
fs.writeFileSync(path.join(outDir, 'throughput.json'), JSON.stringify({ date: new Date().toISOString(), machine, setup, rows }, null, 2) + '\n');
const md = [
  `Machine: ${machine.cpu}, ${machine.cores} cores, ${machine.memoryGb} GB, ${machine.platform}, Node ${machine.node}. Load average (1 min) ${setup.loadAverage1mBefore} before, ${setup.loadAverage1mAfter} after (shared machine).`,
  '',
  '| Config | Command | Clients | Pipeline | ops/s | p50 ms | p99 ms | p99.9 ms |',
  '|---|---|---:|---:|---:|---:|---:|---:|',
  ...rows.map((r) => `| ${r.config} | ${r.test.toUpperCase()} | ${r.clients} | ${r.pipeline} | ${r.opsPerSec.toLocaleString('en-US')} | ${r.p50ms.toFixed(3)} | ${r.p99ms.toFixed(3)} | ${r.p999ms.toFixed(3)} |`),
].join('\n');
fs.writeFileSync(path.join(outDir, 'throughput.md'), md + '\n');
console.log('\n' + md);
