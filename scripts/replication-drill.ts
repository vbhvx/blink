// Replication drill: a primary under steady write load, a replica whose link is cut for longer
// and longer, and after each cut: which sync path was taken, how long until the replica's
// dataset digest equals the primary's again, and the replication lag in bytes while streaming.
//
// Usage: node scripts/replication-drill.ts [--writers 4] [--backlog 1mb]
// Writes bench/results/replication-drill.json.
import fs from 'node:fs';
import path from 'node:path';
import { Client, ROOT, rng, sleep, spawnServer, until } from '../test/helpers.ts';

const argv = process.argv.slice(2);
const opt = (name: string, d: string) => {
  const i = argv.indexOf('--' + name);
  return i >= 0 ? argv[i + 1] : d;
};
const writers = Number(opt('writers', '4'));
const backlog = opt('backlog', '1mb');

const stat = (info: string, name: string) => Number(new RegExp(`${name}:(\\d+)`).exec(info)?.[1] ?? NaN);

const p = await spawnServer(['--appendonly', 'yes', '--appendfsync', 'everysec', '--repl-backlog-size', backlog]);
const r = await spawnServer(['--appendonly', 'yes', '--appendfsync', 'everysec', '--replicaof', '127.0.0.1', String(p.port)]);
const pc = await Client.connect(p.port);
const rc = await Client.connect(r.port);
await until(async () => /master_link_status:up/.test((await rc.call('INFO', 'replication')) as string), 10_000);

// Seed a dataset so full syncs have something to move.
let wire = '';
for (let i = 0; i < 50_000; i++) wire += `*3\r\n$3\r\nSET\r\n$${('seed' + i).length}\r\nseed${i}\r\n$32\r\n${'s'.repeat(32)}\r\n`;
await pc.sendBytes(Buffer.from(wire, 'latin1'), 50_000);

let stop = false;
let ops = 0;
const conns = await Promise.all(Array.from({ length: writers }, () => Client.connect(p.port)));
const loops = conns.map(async (c, w) => {
  const g = rng(w + 1);
  for (let i = 0; !stop; i++) {
    const k = 'k' + Math.floor(g() * 20_000);
    const x = g();
    if (x < 0.6) await c.call('SET', k, 'v'.repeat(16 + (i % 48)));
    else if (x < 0.75) await c.call('SET', k, 'ttl', 'PX', String(200 + Math.floor(g() * 3000)));
    else if (x < 0.85) await c.call('HINCRBY', 'h' + (i % 100), 'f' + (i % 7), '1');
    else if (x < 0.95) await c.call('RPUSH', 'l' + (i % 100), String(i));
    else await c.call('DEL', k);
    ops++;
  }
});

// Lag while streaming normally.
const lags: number[] = [];
for (let i = 0; i < 20; i++) {
  await sleep(50);
  const [pi, ri] = await Promise.all([pc.call('INFO', 'replication'), rc.call('INFO', 'replication')]);
  lags.push(stat(pi as string, 'master_repl_offset') - stat(ri as string, 'slave_repl_offset'));
}

interface Cut {
  cutMs: number;
  path: 'partial' | 'full';
  bytesWrittenDuringCut: number;
  reconnectMs: number;
}
const cuts: Cut[] = [];
const t0 = performance.now();
const opsAtStart = ops;
for (const cutMs of [50, 200, 500, 1000, 2000]) {
  const before = (await pc.call('INFO')) as string;
  const offBefore = stat(before, 'master_repl_offset');
  const full0 = stat(before, 'sync_full');
  const part0 = stat(before, 'sync_partial_ok');
  const tCut = performance.now();
  await rc.call('DEBUG', 'REPLICA-PAUSE', String(cutMs));
  await sleep(cutMs);
  const offAtReconnect = stat((await pc.call('INFO', 'replication')) as string, 'master_repl_offset');
  await until(async () => /master_link_status:up/.test((await rc.call('INFO', 'replication')) as string), 20_000, 5);
  const after = (await pc.call('INFO', 'stats')) as string;
  cuts.push({
    cutMs,
    path: stat(after, 'sync_partial_ok') > part0 ? 'partial' : stat(after, 'sync_full') > full0 ? 'full' : 'partial',
    bytesWrittenDuringCut: offAtReconnect - offBefore,
    reconnectMs: Math.round(performance.now() - tCut - cutMs),
  });
  await sleep(300);
}
const writeSeconds = (performance.now() - t0) / 1000;
const opsPerSec = Math.round((ops - opsAtStart) / writeSeconds);
stop = true;
await Promise.all(loops);
const tConv = performance.now();
let digest = '';
await until(async () => {
  digest = (await pc.call('DEBUG', 'DIGEST')) as string;
  return digest === (await rc.call('DEBUG', 'DIGEST'));
}, 20_000, 5);
const convergeMs = Math.round(performance.now() - tConv);
const keys = await pc.call('DBSIZE');
const result = {
  date: new Date().toISOString(),
  node: process.versions.node,
  writers,
  backlog,
  writeOpsPerSec: opsPerSec,
  streamingLagBytes: { median: lags.sort((a, b) => a - b)[lags.length >> 1], max: Math.max(...lags) },
  cuts,
  convergeAfterWritesStopMs: convergeMs,
  finalDigest: digest,
  keys,
};
console.log(JSON.stringify(result, null, 2));
for (const c of conns) c.close();
pc.close();
rc.close();
await Promise.all([p.stop(), r.stop()]);
const out = path.join(ROOT, 'bench/results/replication-drill.json');
fs.mkdirSync(path.dirname(out), { recursive: true });
fs.writeFileSync(out, JSON.stringify(result, null, 2) + '\n');
console.log(`wrote ${path.relative(ROOT, out)}`);
