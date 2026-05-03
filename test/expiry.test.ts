// Expiry correctness: lazy (INV-3), active cycle, absolute deadlines (INV-4), replica behaviour.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { testEngine, isErr } from './engine-helpers.ts';
import { REPLICATION_CTX } from '../src/core/engine.ts';
import { rng } from './helpers.ts';

test('lazy expiry: visible until the deadline, gone at it, and a DEL is propagated', () => {
  const { run, clock, effects, e } = testEngine();
  run('SET', 'k', 'v', 'PX', '1000');
  clock.advance(999);
  assert.equal(run('GET', 'k'), 'v');
  assert.equal(run('PTTL', 'k'), 1);
  clock.advance(1);
  effects.length = 0;
  assert.equal(run('GET', 'k'), null);
  assert.deepEqual(effects, [['DEL', 'k']]);
  assert.equal(e.dict.has('k'), false);
  assert.equal(e.stats.expiredKeys, 1);
  assert.equal(run('TTL', 'k'), -2);
});

test('TTL/PTTL/PERSIST and EXPIRE options NX XX GT LT', () => {
  const { run } = testEngine();
  run('SET', 'k', 'v');
  assert.equal(run('TTL', 'k'), -1);
  assert.equal(run('EXPIRE', 'k', '100', 'XX'), 0);
  assert.equal(run('EXPIRE', 'k', '100', 'NX'), 1);
  assert.equal(run('EXPIRE', 'k', '50', 'GT'), 0);
  assert.equal(run('EXPIRE', 'k', '200', 'GT'), 1);
  assert.equal(run('EXPIRE', 'k', '300', 'LT'), 0);
  assert.equal(run('PEXPIRE', 'k', '1500', 'LT'), 1);
  assert.equal(run('PTTL', 'k'), 1500);
  assert.equal(run('TTL', 'k'), 2); // rounds like Redis: (1500 + 500) / 1000
  assert.equal(run('PERSIST', 'k'), 1);
  assert.equal(run('PERSIST', 'k'), 0);
  assert.equal(run('EXPIRE', 'missing', '10'), 0);
  assert.ok(isErr(run('EXPIRE', 'k', '10', 'NX', 'XX'), /not compatible/));
  assert.ok(isErr(run('EXPIRE', 'k', 'soon'), /not an integer/));
});

test('a deadline in the past deletes the key on a primary', () => {
  const { run, effects } = testEngine();
  run('SET', 'k', 'v');
  effects.length = 0;
  assert.equal(run('EXPIRE', 'k', '-1'), 1);
  assert.equal(run('EXISTS', 'k'), 0);
  assert.deepEqual(effects, [['DEL', 'k']]);
  run('SET', 'a', 'v');
  assert.equal(run('EXPIREAT', 'a', '1'), 1);
  assert.equal(run('EXISTS', 'a'), 0);
  assert.equal(run('SET', 'b', 'v', 'PXAT', '1'), 'OK');
  assert.equal(run('EXISTS', 'b'), 0);
});

test('INV-4: every TTL reaches the effect stream as an absolute deadline', () => {
  const { run, effects, clock } = testEngine();
  const t0 = clock.t;
  run('SET', 'a', 'v', 'EX', '10');
  run('SET', 'b', 'v', 'PX', '10');
  run('SETEX', 'c', '10', 'v');
  run('PSETEX', 'd', '10', 'v');
  run('EXPIRE', 'a', '20');
  run('PEXPIRE', 'a', '20');
  assert.deepEqual(effects, [
    ['SET', 'a', 'v', 'PXAT', String(t0 + 10_000)],
    ['SET', 'b', 'v', 'PXAT', String(t0 + 10)],
    ['SET', 'c', 'v', 'PXAT', String(t0 + 10_000)],
    ['SET', 'd', 'v', 'PXAT', String(t0 + 10)],
    ['PEXPIREAT', 'a', String(t0 + 20_000)],
    ['PEXPIREAT', 'a', String(t0 + 20)],
  ]);
  for (const eff of effects) assert.ok(!eff.includes('EX') && !eff.includes('PX') && eff[0] !== 'EXPIRE');
});

test('INV-3 property: no read ever returns a value past its deadline (20,000 random ops)', () => {
  const { run, clock } = testEngine({}, 99);
  const r = rng(12345);
  const model = new Map<string, { v: string; at: number }>();
  for (let i = 0; i < 20_000; i++) {
    const key = 'k' + Math.floor(r() * 50);
    const op = r();
    if (op < 0.35) {
      const v = 'v' + i;
      if (r() < 0.6) {
        const ttl = 1 + Math.floor(r() * 200);
        run('SET', key, v, 'PX', ttl);
        model.set(key, { v, at: clock.t + ttl });
      } else {
        run('SET', key, v);
        model.set(key, { v, at: 0 });
      }
    } else if (op < 0.45) {
      const ttl = Math.floor(r() * 200) - 20;
      const res = run('PEXPIRE', key, ttl);
      const m = model.get(key);
      const live = m && (m.at === 0 || m.at > clock.t);
      assert.equal(res, live ? 1 : 0);
      if (live) {
        if (ttl <= 0) model.delete(key);
        else m!.at = clock.t + ttl;
      }
    } else if (op < 0.5) {
      run('DEL', key);
      model.delete(key);
    } else {
      const m = model.get(key);
      const expect = m && (m.at === 0 || m.at > clock.t) ? m.v : null;
      assert.equal(run('GET', key), expect, `op ${i} key ${key}`);
    }
    if (r() < 0.3) clock.advance(Math.floor(r() * 30));
  }
});

test('active expiry removes expired keys nobody reads, and leaves the rest alone', () => {
  const { run, clock, e } = testEngine({}, 3);
  for (let i = 0; i < 10_000; i++) run('SET', 'tmp' + i, 'v', 'PX', '1000');
  for (let i = 0; i < 10_000; i++) run('SET', 'keep' + i, 'v');
  for (let i = 0; i < 2_000; i++) run('SET', 'later' + i, 'v', 'EX', '3600');
  clock.advance(2000);
  // hz = 10: ten cycles is one second of server time.
  for (let c = 0; c < 10; c++) e.activeExpireCycle(25);
  const remaining = [...e.dict.keys()].filter((k) => k.startsWith('tmp')).length;
  assert.ok(remaining <= 2_500, `at least 75% of expired keys removed within one second, ${remaining} left`);
  assert.equal([...e.dict.keys()].filter((k) => k.startsWith('keep')).length, 10_000);
  assert.equal([...e.dict.keys()].filter((k) => k.startsWith('later')).length, 2_000);
  assert.equal(e.stats.expiredByActive, 10_000 - remaining);
});

test('active expiry respects its time budget', () => {
  const { run, clock, e } = testEngine({}, 4);
  for (let i = 0; i < 50_000; i++) run('SET', 'tmp' + i, 'v', 'PX', '10');
  clock.advance(100);
  // Make every clock read cost 0.01 ms of monotonic time: the budget, not the work, ends the cycle.
  const realMono = clock.mono;
  let m = 0;
  clock.mono = () => (m += 0.01);
  const deleted = e.activeExpireCycle(1);
  clock.mono = realMono;
  assert.ok(deleted > 0 && deleted < 50_000, `deleted ${deleted}`);
});

test('replica: expired keys are hidden from clients but not deleted, and no DEL is emitted', () => {
  const { run, runAs, clock, effects, e } = testEngine();
  runAs(REPLICATION_CTX, 'SET', 'k', 'v', 'PXAT', String(clock.t + 100));
  e.isReplica = true;
  clock.advance(200);
  effects.length = 0;
  assert.equal(run('GET', 'k'), null);
  assert.equal(run('EXISTS', 'k'), 0);
  assert.equal(e.dict.has('k'), true, 'the replica waits for the primary DEL');
  assert.equal(e.activeExpireCycle(25), 0);
  assert.deepEqual(effects, []);
  // The primary's DEL arrives through replication.
  runAs(REPLICATION_CTX, 'DEL', 'k');
  assert.equal(e.dict.has('k'), false);
});

test('replication and log replay apply past deadlines without deleting (INV-3 + INV-10)', () => {
  const { runAs, run, e } = testEngine();
  runAs(REPLICATION_CTX, 'SET', 'k', 'v');
  runAs(REPLICATION_CTX, 'PEXPIREAT', 'k', '1');
  assert.equal(e.dict.has('k'), true);
  assert.equal(e.dict.get('k')!.expireAt, 1);
  e.isReplica = true;
  assert.equal(run('GET', 'k'), null);
});
