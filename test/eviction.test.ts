// Eviction policy behaviour and the memory bound (INV-5).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { testEngine, isErr } from './engine-helpers.ts';
import { REPLICATION_CTX, type Policy } from '../src/core/engine.ts';
import { rng } from './helpers.ts';

const LIMIT = 200_000;

test('INV-5: used_memory <= maxmemory after every write, for every evicting policy', () => {
  const policies: Policy[] = ['allkeys-lru', 'allkeys-lfu', 'allkeys-random', 'volatile-lru', 'volatile-lfu', 'volatile-random', 'volatile-ttl'];
  for (const policy of policies) {
    const { run, e } = testEngine({ maxmemory: LIMIT, policy }, 11);
    const r = rng(5);
    for (let i = 0; i < 5000; i++) {
      const k = 'k' + Math.floor(r() * 3000);
      const op = r();
      if (op < 0.6) run('SET', k, 'x'.repeat(Math.floor(r() * 200)), 'EX', '1000');
      else if (op < 0.8) run('RPUSH', 'l' + (i % 50), 'x'.repeat(Math.floor(r() * 50)));
      else if (op < 0.9) run('HSET', 'h' + (i % 50), 'f' + i, 'v');
      else run('GET', k);
      assert.ok(e.usedMemory <= LIMIT, `${policy}: used ${e.usedMemory} > ${LIMIT} after op ${i}`);
    }
    assert.ok(e.stats.evictedKeys > 0, `${policy} evicted something`);
  }
});

test('used_memory accounting returns to zero when everything is deleted', () => {
  const { run, e } = testEngine();
  run('SET', 's', 'abc', 'EX', '10');
  run('RPUSH', 'l', 'a', 'bb', 'ccc');
  run('LPOP', 'l');
  run('LTRIM', 'l', '0', '0');
  run('HSET', 'h', 'f', 'v', 'g', 'w');
  run('HSET', 'h', 'f', 'longer value');
  run('HDEL', 'h', 'g');
  run('HINCRBY', 'h', 'n', '5');
  run('APPEND', 's', 'more');
  run('INCR', 'i');
  run('PERSIST', 's');
  run('EXPIRE', 'i', '100');
  assert.ok(e.usedMemory > 0);
  // Recompute from scratch and compare with the incremental count.
  let recomputed = 0;
  for (const ent of e.dict.values()) recomputed += ent.size;
  assert.equal(e.usedMemory, recomputed);
  run('DEL', 's', 'l', 'h', 'i');
  assert.equal(e.usedMemory, 0);
});

test('noeviction: writes that need memory get -OOM, reads and deletes still work', () => {
  const { run, e } = testEngine({ maxmemory: 5_000, policy: 'noeviction' });
  let oom: unknown = null;
  for (let i = 0; i < 1000 && oom === null; i++) {
    const r = run('SET', 'k' + i, 'x'.repeat(100));
    if (isErr(r, /OOM/)) oom = r;
  }
  assert.ok(isErr(oom, /^OOM command not allowed/));
  assert.equal(run('GET', 'k0'), 'x'.repeat(100));
  assert.equal(run('DEL', 'k0'), 1);
  assert.equal(e.stats.evictedKeys, 0);
});

test('volatile policies never evict keys without a TTL; with none left, writes get -OOM', () => {
  for (const policy of ['volatile-lru', 'volatile-lfu', 'volatile-random', 'volatile-ttl'] as Policy[]) {
    const { run, e } = testEngine({ maxmemory: 20_000, policy });
    for (let i = 0; i < 50; i++) run('SET', 'persist' + i, 'x'.repeat(100));
    for (let i = 0; i < 500; i++) run('SET', 'tmp' + i, 'x'.repeat(100), 'EX', '100');
    for (let i = 0; i < 50; i++) assert.equal(run('EXISTS', 'persist' + i), 1, policy);
    // Fill with persistent keys until nothing volatile remains.
    let sawOom = false;
    for (let i = 0; i < 500; i++) if (isErr(run('SET', 'more' + i, 'x'.repeat(100)), /OOM/)) sawOom = true;
    assert.ok(sawOom, `${policy} refused once nothing was evictable`);
    assert.equal(e.volatileKeys.length, 0);
  }
});

test('volatile-ttl evicts the keys closest to expiry first', () => {
  const { run, e } = testEngine({ maxmemory: 30_000, policy: 'volatile-ttl', samples: 10 });
  for (let i = 0; i < 100; i++) run('SET', 'k' + i, 'x'.repeat(100), 'EX', String(1000 + i * 10));
  for (let i = 0; i < 60; i++) run('SET', 'extra' + i, 'x'.repeat(100), 'EX', '100000');
  const survivors = [...e.dict.keys()].filter((k) => k.startsWith('k')).map((k) => Number(k.slice(1)));
  const evicted = 100 - survivors.length;
  assert.ok(evicted > 20);
  // Approximate: survivors should be biased to long TTLs. Mean survivor index well above 50.
  const mean = survivors.reduce((a, b) => a + b, 0) / survivors.length;
  assert.ok(mean > 60, `mean surviving index ${mean.toFixed(1)}`);
});

/**
 * Cache-aside: hot keys are read constantly (a miss writes the key back, as an application
 * would) while a stream of one-off cold keys flows through. Returns the hot-key hit rate.
 */
function hotHitRate(policy: Policy, seed: number): number {
  const { run } = testEngine({ maxmemory: 100_000, policy, samples: 5 }, seed);
  const r = rng(seed);
  const HOT = 100;
  let hits = 0;
  let reads = 0;
  for (let i = 0; i < 20_000; i++) {
    run('SET', 'cold' + i, 'x'.repeat(100));
    for (let j = 0; j < 2; j++) {
      const k = 'hot' + Math.floor(r() * HOT);
      reads++;
      if (run('GET', k) !== null) hits++;
      else run('SET', k, 'x'.repeat(100));
    }
  }
  return hits / reads;
}

test('LRU and LFU keep a hot set cached through a scan; random does much worse', () => {
  const lru = hotHitRate('allkeys-lru', 1);
  const lfu = hotHitRate('allkeys-lfu', 1);
  const random = hotHitRate('allkeys-random', 1);
  assert.ok(lru >= 0.95, `LRU hot hit rate ${lru}`);
  assert.ok(lfu >= 0.95, `LFU hot hit rate ${lfu}`);
  // Measured: LRU misses ~0.5% of hot reads, random ~13%.
  assert.ok(1 - random > 5 * (1 - lru), `random hot hit rate ${random} vs LRU ${lru}`);
});

test('LFU protects frequently used keys from a burst of recently used one-off keys', () => {
  // LRU's known weakness: a burst of new keys is "more recent" than an old favourite.
  const run1 = (policy: Policy) => {
    const { run, e, clock } = testEngine({ maxmemory: 60_000, policy, lfuDecayTime: 0 }, 2);
    for (let i = 0; i < 50; i++) run('SET', 'fav' + i, 'x'.repeat(100));
    for (let round = 0; round < 50; round++) for (let i = 0; i < 50; i++) run('GET', 'fav' + i);
    clock.advance(1000);
    for (let i = 0; i < 2_000; i++) run('SET', 'burst' + i, 'x'.repeat(100));
    let alive = 0;
    for (let i = 0; i < 50; i++) if (e.dict.has('fav' + i)) alive++;
    return alive / 50;
  };
  const lfu = run1('allkeys-lfu');
  const lru = run1('allkeys-lru');
  assert.ok(lfu >= 0.9, `LFU kept ${lfu}`);
  assert.ok(lru <= 0.1, `LRU kept ${lru}`);
});

test('LFU counter is logarithmic and decays with idle time', () => {
  const { run, clock, e } = testEngine({ policy: 'allkeys-lfu', lfuDecayTime: 1, maxmemory: 1e9 }, 8);
  run('SET', 'k', 'v');
  assert.equal(run('OBJECT', 'FREQ', 'k'), 5);
  for (let i = 0; i < 1000; i++) run('GET', 'k');
  const f = run('OBJECT', 'FREQ', 'k') as number;
  assert.ok(f > 10 && f < 40, `1000 hits gives a log-scale counter, got ${f}`);
  clock.advance(5 * 60_000);
  assert.equal(run('OBJECT', 'FREQ', 'k'), f - 5, 'one step of decay per idle minute');
  void e;
});

test('evictions are propagated as DEL effects', () => {
  const { run, effects } = testEngine({ maxmemory: 5_000, policy: 'allkeys-lru' });
  for (let i = 0; i < 100; i++) run('SET', 'k' + i, 'x'.repeat(100));
  const dels = effects.filter((x) => x[0] === 'DEL');
  assert.ok(dels.length > 50);
});

test('replicas ignore maxmemory; the primary DELs keep them in bounds', () => {
  const { runAs, e } = testEngine({ maxmemory: 5_000, policy: 'allkeys-lru' });
  e.isReplica = true;
  for (let i = 0; i < 100; i++) runAs(REPLICATION_CTX, 'SET', 'k' + i, 'x'.repeat(100));
  assert.equal(e.dict.size, 100);
  assert.equal(e.stats.evictedKeys, 0);
});
