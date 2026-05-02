// Eviction quality: how close Blink's sampled LRU/LFU gets to exact policies.
//
// Cache-aside simulation: each request GETs a key; on a miss it SETs the key (as an application
// would). The Blink engine runs in-process with a fake clock (0.05 ms per request, i.e. a
// 20k req/s workload) so runs are deterministic. Exact LRU, exact LFU (perfect counts, no decay)
// and the theoretical optimum (Belady/MIN, which knows the future) are simulated by key count with
// the same capacity Blink reaches.
//
// Usage: node bench/eviction.ts  → bench/results/eviction.json and .md
import fs from 'node:fs';
import path from 'node:path';
import { createEngine } from '../src/core/commands.ts';
import { CLIENT_CTX, type Policy } from '../src/core/engine.ts';
import { rng } from '../test/helpers.ts';
import { ROOT } from '../test/helpers.ts';

const KEYS = 100_000;
const REQUESTS = 1_000_000;
const VALUE = 'v'.repeat(64);
const keyName = (i: number) => 'key:' + String(i).padStart(8, '0');

function zipfSampler(n: number, s: number, r: () => number): () => number {
  const cdf = new Float64Array(n);
  let sum = 0;
  for (let i = 0; i < n; i++) {
    sum += 1 / Math.pow(i + 1, s);
    cdf[i] = sum;
  }
  for (let i = 0; i < n; i++) cdf[i] /= sum;
  // Shuffle rank → key so popular keys are spread over the keyspace.
  const perm = Array.from({ length: n }, (_, i) => i);
  for (let i = n - 1; i > 0; i--) {
    const j = Math.floor(r() * (i + 1));
    [perm[i], perm[j]] = [perm[j], perm[i]];
  }
  return () => {
    const u = r();
    let lo = 0;
    let hi = n - 1;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (cdf[mid] < u) lo = mid + 1;
      else hi = mid;
    }
    return perm[lo];
  };
}

interface Workload {
  name: string;
  make: (seed: number) => Int32Array;
}

const workloads: Workload[] = [
  {
    name: 'zipf 0.9',
    make: (seed) => {
      const r = rng(seed);
      const z = zipfSampler(KEYS, 0.9, r);
      return Int32Array.from({ length: REQUESTS }, z);
    },
  },
  {
    name: 'zipf 0.9 + scans',
    // In the first 20,000 requests of every 50,000, every other request is a key never seen
    // before or again (a scan). Recency-only policies let it push out the hot set.
    make: (seed) => {
      const r = rng(seed);
      const z = zipfSampler(KEYS, 0.9, r);
      const out = new Int32Array(REQUESTS);
      let scanNext = KEYS;
      for (let i = 0; i < REQUESTS; i++) {
        if (i % 50_000 < 20_000 && i % 2 === 0) out[i] = scanNext++; // every other request in the window
        else out[i] = z();
      }
      return out;
    },
  },
  {
    name: 'shifting hotspot',
    // The popular set moves every 100,000 requests: frequency history goes stale.
    make: (seed) => {
      const r = rng(seed);
      const z = zipfSampler(KEYS, 0.9, r);
      const out = new Int32Array(REQUESTS);
      for (let i = 0; i < REQUESTS; i++) out[i] = (z() + Math.floor(i / 100_000) * 7919) % KEYS;
      return out;
    },
  },
];

function runBlink(trace: Int32Array, policy: Policy, samples: number, maxmemory: number): { hit: number; capacity: number } {
  let t = 1_700_000_000_000;
  const clock = { now: () => Math.floor(t), mono: () => t };
  const e = createEngine({ maxmemory, policy, samples }, clock, rng(99));
  let hits = 0;
  let capSum = 0;
  let capN = 0;
  for (let i = 0; i < trace.length; i++) {
    t += 0.05;
    const k = keyName(trace[i]);
    if (e.dispatch(['GET', k], CLIENT_CTX) !== null) hits++;
    else e.dispatch(['SET', k, VALUE], CLIENT_CTX);
    if (i > trace.length / 2 && (i & 1023) === 0) {
      capSum += e.dict.size;
      capN++;
    }
  }
  return { hit: hits / trace.length, capacity: Math.round(capSum / capN) };
}

function exactLru(trace: Int32Array, cap: number): number {
  const m = new Map<number, true>();
  let hits = 0;
  for (const k of trace) {
    if (m.has(k)) {
      hits++;
      m.delete(k);
      m.set(k, true);
    } else {
      m.set(k, true);
      if (m.size > cap) m.delete(m.keys().next().value!);
    }
  }
  return hits / trace.length;
}

/** Exact LFU with perfect counts (no decay), ties broken by least recent. O(log n) via a heap. */
function exactLfu(trace: Int32Array, cap: number): number {
  const count = new Map<number, number>();
  const stamp = new Map<number, number>();
  const inCache = new Set<number>();
  // Lazy min-heap of [count, stamp, key]; stale entries skipped on pop.
  const heap: [number, number, number][] = [];
  const less = (a: [number, number, number], b: [number, number, number]) => a[0] < b[0] || (a[0] === b[0] && a[1] < b[1]);
  const push = (x: [number, number, number]) => {
    heap.push(x);
    let i = heap.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (!less(heap[i], heap[p])) break;
      [heap[i], heap[p]] = [heap[p], heap[i]];
      i = p;
    }
  };
  const pop = () => {
    const top = heap[0];
    const last = heap.pop()!;
    if (heap.length > 0) {
      heap[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < heap.length && less(heap[l], heap[m])) m = l;
        if (r < heap.length && less(heap[r], heap[m])) m = r;
        if (m === i) break;
        [heap[i], heap[m]] = [heap[m], heap[i]];
        i = m;
      }
    }
    return top;
  };
  let hits = 0;
  let t = 0;
  for (const k of trace) {
    t++;
    const c = (count.get(k) ?? 0) + 1;
    count.set(k, c);
    stamp.set(k, t);
    if (inCache.has(k)) hits++;
    else {
      inCache.add(k);
      while (inCache.size > cap) {
        const [hc, hs, hk] = pop();
        if (inCache.has(hk) && count.get(hk) === hc && stamp.get(hk) === hs && hk !== k) inCache.delete(hk);
      }
    }
    push([c, t, k]);
  }
  return hits / trace.length;
}

/** Belady's MIN: evict the key whose next use is furthest away. The upper bound for any policy. */
function belady(trace: Int32Array, cap: number): number {
  const next = new Int32Array(trace.length);
  const last = new Map<number, number>();
  for (let i = trace.length - 1; i >= 0; i--) {
    next[i] = last.get(trace[i]) ?? 2 ** 31 - 1;
    last.set(trace[i], i);
  }
  const nextUse = new Map<number, number>();
  const heap: [number, number][] = []; // max-heap by next use
  const push = (x: [number, number]) => {
    heap.push(x);
    let i = heap.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (heap[i][0] <= heap[p][0]) break;
      [heap[i], heap[p]] = [heap[p], heap[i]];
      i = p;
    }
  };
  const pop = () => {
    const top = heap[0];
    const lastEl = heap.pop()!;
    if (heap.length > 0) {
      heap[0] = lastEl;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < heap.length && heap[l][0] > heap[m][0]) m = l;
        if (r < heap.length && heap[r][0] > heap[m][0]) m = r;
        if (m === i) break;
        [heap[i], heap[m]] = [heap[m], heap[i]];
        i = m;
      }
    }
    return top;
  };
  let hits = 0;
  for (let i = 0; i < trace.length; i++) {
    const k = trace[i];
    if (nextUse.has(k)) hits++;
    nextUse.set(k, next[i]);
    push([next[i], k]);
    while (nextUse.size > cap) {
      const [nu, key] = pop();
      if (nextUse.get(key) === nu) nextUse.delete(key);
    }
  }
  return hits / trace.length;
}

const MAXMEMORY = 2_500_000; // about 10% of the keyspace
const pct = (x: number) => Math.round(x * 10_000) / 100;
const results: Record<string, unknown>[] = [];
for (const w of workloads) {
  const trace = w.make(7);
  const row: Record<string, unknown> = { workload: w.name };
  let capacity = 0;
  for (const samples of [1, 3, 5, 10]) {
    const r = runBlink(trace, 'allkeys-lru', samples, MAXMEMORY);
    row[`blink LRU s=${samples}`] = pct(r.hit);
    capacity = r.capacity;
  }
  row['blink LFU s=5'] = pct(runBlink(trace, 'allkeys-lfu', 5, MAXMEMORY).hit);
  row['blink random'] = pct(runBlink(trace, 'allkeys-random', 5, MAXMEMORY).hit);
  row['exact LRU'] = pct(exactLru(trace, capacity));
  row['exact LFU'] = pct(exactLfu(trace, capacity));
  row['optimal (Belady)'] = pct(belady(trace, capacity));
  row.capacityKeys = capacity;
  results.push(row);
  console.log(JSON.stringify(row));
}

const cols = ['blink LRU s=1', 'blink LRU s=3', 'blink LRU s=5', 'blink LRU s=10', 'exact LRU', 'blink LFU s=5', 'exact LFU', 'blink random', 'optimal (Belady)'];
const md = [
  `Hit rate (%), ${REQUESTS.toLocaleString('en-US')} requests over ${KEYS.toLocaleString('en-US')} keys, cache-aside, maxmemory ${MAXMEMORY.toLocaleString('en-US')} bytes (~${results[0].capacityKeys} keys). s = maxmemory-samples.`,
  '',
  `| Workload | ${cols.join(' | ')} |`,
  `|---|${cols.map(() => '---:').join('|')}|`,
  ...results.map((r) => `| ${r.workload} | ${cols.map((c) => (r[c] as number).toFixed(2)).join(' | ')} |`),
].join('\n');
const outDir = path.join(ROOT, 'bench/results');
fs.mkdirSync(outDir, { recursive: true });
fs.writeFileSync(path.join(outDir, 'eviction.json'), JSON.stringify({ date: new Date().toISOString(), keys: KEYS, requests: REQUESTS, maxmemory: MAXMEMORY, results }, null, 2) + '\n');
fs.writeFileSync(path.join(outDir, 'eviction.md'), md + '\n');
console.log('\n' + md);
