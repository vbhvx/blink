// How good is used_memory (Blink's logical estimate) compared with real V8 heap growth?
// Run with: node --expose-gc bench/memory.ts → bench/results/memory.json and .md
import fs from 'node:fs';
import path from 'node:path';
import { createEngine } from '../src/core/commands.ts';
import { CLIENT_CTX } from '../src/core/engine.ts';
import { ROOT } from '../test/helpers.ts';

const gc = (globalThis as { gc?: () => void }).gc;
if (!gc) throw new Error('run with node --expose-gc');

function heap(): number {
  gc!();
  gc!();
  return process.memoryUsage().heapUsed;
}

// Build every key and value the way the server does: a fresh flat string decoded from bytes.
// (A concatenation like 'v'.repeat(1020) + i is a V8 rope that shares the 1020-byte part, which
// made my first calibration run report 1 KB values as cheaper than their bytes.)
const flat = (s: string) => Buffer.from(s, 'latin1').toString('latin1');

interface Case {
  name: string;
  fill: (run: (...a: string[]) => void) => void;
}

const fixed = (n: number, ch: string) => ch.repeat(n);
const cases: Case[] = [
  { name: '200k strings, 16 B key, 8 B value', fill: (run) => { for (let i = 0; i < 200_000; i++) run('SET', 'key:' + String(i).padStart(12, '0'), String(10_000_000 + i).slice(0, 8)); } },
  { name: '200k strings, 16 B key, 64 B value', fill: (run) => { for (let i = 0; i < 200_000; i++) run('SET', 'key:' + String(i).padStart(12, '0'), fixed(60, 'v') + String(i % 10_000).padStart(4, '0')); } },
  { name: '50k strings, 16 B key, 1 KB value', fill: (run) => { for (let i = 0; i < 50_000; i++) run('SET', 'key:' + String(i).padStart(12, '0'), fixed(1020, 'v') + String(i % 10_000).padStart(4, '0')); } },
  { name: '100k strings with TTL, 64 B value', fill: (run) => { for (let i = 0; i < 100_000; i++) run('SET', 'key:' + String(i).padStart(12, '0'), fixed(60, 'v') + String(i % 10_000).padStart(4, '0'), 'EX', '3600'); } },
  { name: '2k lists x 100 elements of 16 B', fill: (run) => { for (let i = 0; i < 2_000; i++) for (let j = 0; j < 100; j += 10) run('RPUSH', 'list:' + i, ...Array.from({ length: 10 }, (_, k) => 'e' + String(i * 100 + j + k).padStart(15, '0'))); } },
  { name: '2k hashes x 100 fields (8 B / 16 B)', fill: (run) => { for (let i = 0; i < 2_000; i++) for (let j = 0; j < 100; j += 10) run('HSET', 'hash:' + i, ...Array.from({ length: 10 }, (_, k) => ['f' + String(j + k).padStart(7, '0'), 'v' + String(i * 100 + j + k).padStart(15, '0')]).flat()); } },
];

// Warm-up: run every case once unmeasured, so one-time allocations (compiled code, inline caches)
// are not charged to whichever case happens to run first.
for (const c of cases) {
  const e = createEngine();
  c.fill((...a) => void e.dispatch(a.map(flat), CLIENT_CTX));
}

const rows: { case: string; estimateBytes: number; heapBytes: number; ratio: number }[] = [];
for (const c of cases) {
  const e = createEngine();
  const before = heap();
  c.fill((...a) => void e.dispatch(a.map(flat), CLIENT_CTX));
  const after = heap();
  const real = after - before;
  rows.push({ case: c.name, estimateBytes: e.usedMemory, heapBytes: real, ratio: Math.round((real / e.usedMemory) * 100) / 100 });
  console.log(rows[rows.length - 1]);
  // keep e alive until measured
  if (e.dict.size < 0) console.log('unreachable');
}

const md = [
  'Ratio = real V8 heap growth / Blink used_memory estimate (1.00 = exact; > 1 means Blink under-counts).',
  '',
  '| Data | used_memory (estimate) | V8 heap growth | ratio |',
  '|---|---:|---:|---:|',
  ...rows.map((r) => `| ${r.case} | ${(r.estimateBytes / 1048576).toFixed(1)} MB | ${(r.heapBytes / 1048576).toFixed(1)} MB | ${r.ratio.toFixed(2)} |`),
].join('\n');
const outDir = path.join(ROOT, 'bench/results');
fs.mkdirSync(outDir, { recursive: true });
fs.writeFileSync(path.join(outDir, 'memory.json'), JSON.stringify({ date: new Date().toISOString(), node: process.versions.node, rows }, null, 2) + '\n');
fs.writeFileSync(path.join(outDir, 'memory.md'), md + '\n');
console.log('\n' + md);
