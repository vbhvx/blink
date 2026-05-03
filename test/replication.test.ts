// Replication: full sync, stream, partial resync, backlog overrun, primary restart, expiry on
// replicas, WAIT, promotion, and convergence while the link flaps (INV-10, INV-11, INV-12).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Client, rng, sleep, spawnServer, until, type Spawned } from './helpers.ts';
import { encodeCommand } from '../src/core/reply.ts';

async function pair(primaryArgs: string[] = [], replicaArgs: string[] = []) {
  const p = await spawnServer(['--appendonly', 'no', ...primaryArgs]);
  const r = await spawnServer(['--appendonly', 'no', '--replicaof', '127.0.0.1', String(p.port), ...replicaArgs]);
  const pc = await Client.connect(p.port);
  const rc = await Client.connect(r.port);
  await linkUp(rc);
  return { p, r, pc, rc };
}

async function linkUp(rc: Client): Promise<void> {
  await until(async () => /master_link_status:up/.test((await rc.call('INFO', 'replication')) as string), 10_000);
}

async function converge(pc: Client, rc: Client, timeout = 10_000): Promise<string> {
  let d = '';
  await until(async () => {
    d = (await pc.call('DEBUG', 'DIGEST')) as string;
    return d === (await rc.call('DEBUG', 'DIGEST'));
  }, timeout);
  return d;
}

function stat(info: string, name: string): number {
  return Number(new RegExp(`${name}:(\\d+)`).exec(info)?.[1] ?? NaN);
}

async function load(c: Client, prefix: string, n: number, seed: number): Promise<void> {
  const r = rng(seed);
  let wire = '';
  let count = 0;
  for (let i = 0; i < n; i++) {
    const k = `${prefix}${i}`;
    const op = r();
    if (op < 0.5) wire += encodeCommand(['SET', k, 'v'.repeat(Math.floor(r() * 100))]);
    else if (op < 0.65) wire += encodeCommand(['SET', k, 'ttl', 'EX', String(100 + Math.floor(r() * 1000))]);
    else if (op < 0.8) wire += encodeCommand(['RPUSH', `${prefix}list${i % 50}`, String(i)]);
    else if (op < 0.95) wire += encodeCommand(['HSET', `${prefix}hash${i % 50}`, `f${i}`, String(i)]);
    else wire += encodeCommand(['INCR', `${prefix}ctr`]);
    count++;
  }
  await c.sendBytes(Buffer.from(wire, 'latin1'), count);
}

async function shutdown(...s: Spawned[]): Promise<void> {
  await Promise.all(s.map((x) => x.stop()));
}

test('full sync of an existing dataset, then the live stream; replica is read-only', async () => {
  const p = await spawnServer(['--appendonly', 'no']);
  const pc = await Client.connect(p.port);
  await load(pc, 'pre:', 20_000, 1);
  const r = await spawnServer(['--appendonly', 'no', '--replicaof', '127.0.0.1', String(p.port)]);
  const rc = await Client.connect(r.port);
  await linkUp(rc);
  await converge(pc, rc);
  assert.equal(await rc.call('DBSIZE'), await pc.call('DBSIZE'));
  await load(pc, 'live:', 5_000, 2);
  await converge(pc, rc);
  // INV-12
  await assert.rejects(rc.call('SET', 'x', '1'), /READONLY/);
  assert.equal(await rc.call('GET', 'x'), null);
  const role = (await pc.call('ROLE')) as unknown[];
  assert.equal(role[0], 'master');
  assert.equal((role[2] as unknown[]).length, 1);
  const rrole = (await rc.call('ROLE')) as unknown[];
  assert.deepEqual(rrole.slice(0, 4), ['slave', '127.0.0.1', p.port, 'connected']);
  pc.close();
  rc.close();
  await shutdown(p, r);
});

test('link drop within the backlog: partial resync (+CONTINUE), no second full sync', async () => {
  const { p, r, pc, rc } = await pair();
  await load(pc, 'a:', 2_000, 3);
  await converge(pc, rc);
  await rc.call('DEBUG', 'REPLICA-PAUSE', '400');
  await load(pc, 'b:', 1_000, 4); // ~60 KB, inside the 1 MB backlog
  await linkUp(rc);
  await converge(pc, rc);
  const info = (await pc.call('INFO', 'stats')) as string;
  assert.equal(stat(info, 'sync_full'), 1);
  assert.ok(stat(info, 'sync_partial_ok') >= 1);
  // INV-11: offsets agree exactly once drained.
  await until(async () => {
    const po = stat((await pc.call('INFO', 'replication')) as string, 'master_repl_offset');
    const ro = stat((await rc.call('INFO', 'replication')) as string, 'slave_repl_offset');
    return po === ro;
  });
  pc.close();
  rc.close();
  await shutdown(p, r);
});

test('link drop longer than the backlog: falls back to a full resync and converges', async () => {
  const { p, r, pc, rc } = await pair(['--repl-backlog-size', '16kb']);
  await load(pc, 'a:', 1_000, 5);
  await converge(pc, rc);
  await rc.call('DEBUG', 'REPLICA-PAUSE', '400');
  await load(pc, 'b:', 5_000, 6); // ~300 KB, far beyond a 16 KB backlog
  await linkUp(rc);
  await converge(pc, rc);
  const info = (await pc.call('INFO', 'stats')) as string;
  assert.equal(stat(info, 'sync_full'), 2);
  assert.ok(stat(info, 'sync_partial_err') >= 1);
  pc.close();
  rc.close();
  await shutdown(p, r);
});

test('primary restart (new replication id): the replica reconnects, full-syncs and converges', async () => {
  const p = await spawnServer(['--appendonly', 'yes', '--appendfsync', 'always']);
  const pc = await Client.connect(p.port);
  const r = await spawnServer(['--appendonly', 'no', '--replicaof', '127.0.0.1', String(p.port)]);
  const rc = await Client.connect(r.port);
  await linkUp(rc);
  await load(pc, 'x:', 3_000, 7);
  await converge(pc, rc);
  pc.close();
  await p.stop();
  // While the primary is down the replica keeps serving reads (stale but available).
  assert.ok(((await rc.call('DBSIZE')) as number) > 0);
  const p2 = await spawnServer(['--appendonly', 'yes', '--appendfsync', 'always'], { dir: p.dir, port: p.port });
  const pc2 = await Client.connect(p2.port);
  await load(pc2, 'y:', 1_000, 8);
  await linkUp(rc);
  await converge(pc2, rc);
  const info = (await rc.call('INFO', 'replication')) as string;
  assert.ok(stat(info, 'full_syncs') >= 2);
  pc2.close();
  rc.close();
  await shutdown(p2, r);
});

test('expiry on a replica: hidden at the deadline, removed when the primary DEL arrives', async () => {
  const { p, r, pc, rc } = await pair();
  await pc.call('DEBUG', 'SET-ACTIVE-EXPIRE', '0'); // so only a read on the primary deletes it
  await pc.call('SET', 'k', 'v', 'PX', '300');
  await until(async () => (await rc.call('GET', 'k')) === 'v');
  await sleep(400);
  assert.equal(await rc.call('GET', 'k'), null, 'INV-3 on the replica');
  assert.equal(await rc.call('DBSIZE'), 1, 'still held until the primary says DEL');
  assert.equal(await pc.call('GET', 'k'), null); // lazy expiry on the primary → DEL
  await until(async () => (await rc.call('DBSIZE')) === 0);
  pc.close();
  rc.close();
  await shutdown(p, r);
});

test('WAIT returns once the replica has acknowledged the write', async () => {
  const { p, r, pc, rc } = await pair();
  await pc.call('SET', 'w', '1');
  assert.equal(await pc.call('WAIT', '1', '2000'), 1);
  assert.equal(await rc.call('GET', 'w'), '1');
  assert.equal(await pc.call('WAIT', '2', '200'), 1, 'times out with the count it has');
  await assert.rejects(rc.call('WAIT', '1', '10'), /replica/);
  pc.close();
  rc.close();
  await shutdown(p, r);
});

test('promotion: REPLICAOF NO ONE makes the replica writable with its data', async () => {
  const { p, r, pc, rc } = await pair();
  await load(pc, 'z:', 500, 9);
  await converge(pc, rc);
  assert.equal(await rc.call('REPLICAOF', 'NO', 'ONE'), 'OK');
  assert.equal(await rc.call('SET', 'after', 'promotion'), 'OK');
  assert.equal(((await rc.call('ROLE')) as unknown[])[0], 'master');
  assert.equal(await rc.call('EXISTS', 'z:1'), await pc.call('EXISTS', 'z:1'));
  pc.close();
  rc.close();
  await shutdown(p, r);
});

test('INV-10: converges after writes from 4 clients while the link is cut 6 times', async () => {
  // 1 MB backlog: short cuts fit (partial resync), long cuts do not (full resync).
  // Each long cut also writes 1.5 MB, so it overruns the backlog however slow the machine is.
  const { p, r, pc, rc } = await pair(['--repl-backlog-size', '1mb']);
  const writers = await Promise.all(Array.from({ length: 4 }, () => Client.connect(p.port)));
  let stop = false;
  const loops = writers.map(async (c, w) => {
    const g = rng(100 + w);
    for (let i = 0; !stop; i++) {
      const k = 'k' + Math.floor(g() * 500);
      const op = g();
      if (op < 0.4) await c.call('SET', k, String(i));
      else if (op < 0.55) await c.call('SET', k, String(i), 'PX', String(50 + Math.floor(g() * 500)));
      else if (op < 0.65) await c.call('DEL', k);
      else if (op < 0.8) await c.call('RPUSH', 'list' + (i % 9), String(i));
      else if (op < 0.85) await c.call('LPOP', 'list' + (i % 9));
      else if (op < 0.95) await c.call('HINCRBY', 'h' + (i % 5), 'f' + (i % 3), '1');
      else await c.call('INCR', 'ctr');
    }
  });
  for (let cut = 0; cut < 6; cut++) {
    await sleep(150);
    const long = cut % 2 === 1;
    await rc.call('DEBUG', 'REPLICA-PAUSE', String(long ? 1500 : 20));
    for (let i = 0; long && i < 3; i++) await pc.call('SET', 'burst' + i, 'x'.repeat(512 * 1024));
  }
  await sleep(300);
  stop = true;
  await Promise.all(loops);
  await linkUp(rc);
  const digest = await converge(pc, rc, 15_000);
  const info = (await pc.call('INFO', 'stats')) as string;
  console.log(`  converged on ${digest} after ${stat(info, 'sync_full')} full and ${stat(info, 'sync_partial_ok')} partial syncs`);
  assert.ok(stat(info, 'sync_partial_ok') >= 1, 'some reconnects continued from the backlog');
  assert.ok(stat(info, 'sync_full') >= 2, 'some reconnects needed a full resync');
  for (const c of writers) c.close();
  pc.close();
  rc.close();
  await shutdown(p, r);
});
