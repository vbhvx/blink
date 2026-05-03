// Persistence: replay equivalence (INV-7), absolute TTLs (INV-4), torn tails and corruption
// (INV-8), rewrite under concurrent writes and crashes during rewrite (INV-9).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { createEngine } from '../src/core/commands.ts';
import { CLIENT_CTX, type Engine } from '../src/core/engine.ts';
import { encodeCommand } from '../src/core/reply.ts';
import { Aof, AofCorruption, loadFile } from '../src/server/aof.ts';
import { DEFAULTS, type Config } from '../src/server/config.ts';
import { Client, ROOT, rng, sleep, spawnServer, tempDir } from './helpers.ts';

const quiet = () => {};

function cfgFor(dir: string, extra: Partial<Config> = {}): Config {
  // fsync policy does not matter in these in-process tests (no crash); 'no' keeps them fast.
  return { ...structuredClone(DEFAULTS), dir, appendfsync: 'no', autoAofRewritePercentage: 0, ...extra };
}

/** An engine wired to an Aof the way the server wires them. */
function openPair(dir: string, extra: Partial<Config> = {}): { e: Engine; aof: Aof; run: (...a: (string | number)[]) => unknown } {
  const e = createEngine();
  const aof = new Aof(cfgFor(dir, extra), quiet);
  aof.open(e);
  e.onEffect = (argv) => aof.append(encodeCommand(argv));
  const run = (...a: (string | number)[]) => {
    const r = e.dispatch(a.map(String), CLIENT_CTX);
    aof.flush();
    return r;
  };
  return { e, aof, run };
}

function randomWorkload(run: (...a: (string | number)[]) => unknown, n: number, seed: number, keyRange = 300): void {
  const r = rng(seed);
  for (let i = 0; i < n; i++) {
    const k = 'k' + Math.floor(r() * keyRange);
    const op = Math.floor(r() * 12);
    switch (op) {
      case 0:
        run('SET', k, 'v' + i);
        break;
      case 1:
        run('SET', k, 'v' + i, 'EX', 1000 + Math.floor(r() * 1000));
        break;
      case 2:
        run('INCRBY', 'n' + (i % 7), Math.floor(r() * 100) - 50);
        break;
      case 3:
        run('RPUSH', 'l' + (i % 11), 'a' + i, 'b' + i);
        break;
      case 4:
        run('LPOP', 'l' + (i % 11));
        break;
      case 5:
        run('HSET', 'h' + (i % 13), 'f' + (i % 17), 'x' + i);
        break;
      case 6:
        run('HDEL', 'h' + (i % 13), 'f' + (i % 17));
        break;
      case 7:
        run('DEL', k);
        break;
      case 8:
        run('EXPIRE', k, 500 + Math.floor(r() * 500));
        break;
      case 9:
        run('APPEND', k, 'z');
        break;
      case 10:
        run('PERSIST', k);
        break;
      default:
        run('HINCRBY', 'hc', 'f' + (i % 5), 3);
    }
  }
}

test('INV-7: restart replays the log to an identical dataset', () => {
  const dir = tempDir();
  const a = openPair(dir);
  randomWorkload(a.run, 5000, 1);
  const digest = a.e.digest();
  a.aof.close();
  const b = openPair(dir);
  assert.equal(b.e.digest(), digest);
  assert.ok(b.e.dict.size > 50);
  b.aof.close();
});

test('INV-4: a TTL set before a restart still ends on time after it', async () => {
  const srv = await spawnServer(['--appendfsync', 'always']);
  const c = await Client.connect(srv.port);
  await c.call('SET', 'short', 'v', 'PX', '600');
  await c.call('SET', 'long', 'v', 'EX', '100');
  c.close();
  await srv.stop();
  await sleep(700);
  const again = await spawnServer(['--appendfsync', 'always'], { dir: srv.dir, port: srv.port });
  const d = await Client.connect(again.port);
  assert.equal(await d.call('GET', 'short'), null, 'replay must not restart the 600 ms clock');
  const ttl = (await d.call('TTL', 'long')) as number;
  assert.ok(ttl > 90 && ttl <= 100);
  d.close();
  await again.stop();
});

function buildLog(dir: string): { file: string; ends: number[]; digests: string[] } {
  // Write commands one at a time and record the file size and digest after each.
  const a = openPair(dir);
  const ends: number[] = [0];
  const digests: string[] = [a.e.digest()];
  const cmds: string[][] = [
    ['SET', 'a', '1'],
    ['RPUSH', 'l', 'x', 'y', 'zzzzzzzzzz'],
    ['HSET', 'h', 'field', 'value'],
    ['INCR', 'a'],
    ['SET', 'b', 'bbbbbbbbbbbbbbbbbbbb', 'EX', '1000'],
    ['DEL', 'l'],
  ];
  for (const c of cmds) {
    a.run(...c);
    ends.push(a.aof.incrSize);
    digests.push(a.e.digest());
  }
  a.aof.close();
  return { file: path.join(dir, 'appendonly', a.aof.manifest.incrs[0]), ends, digests };
}

test('INV-8: a log cut at every byte loads exactly the complete commands before the cut', () => {
  const dir = tempDir();
  const { file, ends, digests } = buildLog(dir);
  const full = fs.readFileSync(file);
  for (let cut = 0; cut <= full.length; cut++) {
    fs.writeFileSync(file, full.subarray(0, cut));
    const e = createEngine();
    const r = loadFile(file, e, true, true);
    // The last complete command boundary at or before the cut.
    let k = 0;
    while (k + 1 < ends.length && ends[k + 1] <= cut) k++;
    assert.equal(e.digest(), digests[k], `cut at ${cut}`);
    assert.equal(r.truncatedBytes, cut - ends[k], `cut at ${cut}`);
    assert.equal(fs.statSync(file).size, ends[k], 'file truncated to the boundary');
  }
});

test('INV-8: a torn tail followed by zero bytes (size extended, data lost) is truncated', () => {
  const dir = tempDir();
  const { file, ends, digests } = buildLog(dir);
  const full = fs.readFileSync(file);
  const mid = ends[4] + 7; // inside command 5
  fs.writeFileSync(file, Buffer.concat([full.subarray(0, mid), Buffer.alloc(4096)]));
  const e = createEngine();
  const r = loadFile(file, e, true, true);
  assert.equal(e.digest(), digests[4]);
  assert.equal(r.truncatedBytes, mid - ends[4] + 4096);
});

test('INV-8: damage in the middle refuses to load, and blink-check-aof --fix cuts there', async () => {
  const dir = tempDir();
  const { file, ends, digests } = buildLog(dir);
  const bytes = fs.readFileSync(file);
  bytes[ends[2]] = 0x21; // '!' where command 3 should start with '*'
  fs.writeFileSync(file, bytes);
  assert.throws(() => loadFile(file, createEngine(), true, true), AofCorruption);
  // The server refuses to start.
  const port = 6400 + (process.pid % 50) + 40;
  let failed = false;
  try {
    await spawnServer([], { dir, port });
  } catch (e) {
    failed = /Bad append-only file/.test((e as Error).message);
  }
  assert.ok(failed, 'server must refuse a corrupt log');
  // The checker reports, then fixes.
  let report = '';
  try {
    execFileSync(process.execPath, [path.join(ROOT, 'bin/blink-check-aof.ts'), dir], { encoding: 'utf8' });
  } catch (e) {
    report = (e as { stdout: string }).stdout;
  }
  assert.match(report, /CORRUPT: .*expected '\*', got '!'/);
  const out = execFileSync(process.execPath, [path.join(ROOT, 'bin/blink-check-aof.ts'), '--fix', dir], { encoding: 'utf8' });
  assert.match(out, /truncated/i);
  const e = createEngine();
  loadFile(file, e, false, true);
  assert.equal(e.digest(), digests[2]);
});

test('INV-9: rewrite under concurrent writes keeps exactly the live state', async () => {
  const dir = tempDir();
  const a = openPair(dir);
  // 30,000 keys: the rewrite walks 2,000 per event-loop turn, so it spans ~15 turns.
  for (let i = 0; i < 30_000; i++) a.run('SET', 'k' + i, 'initial' + i);
  randomWorkload(a.run, 5_000, 2, 30_000);
  const done = new Promise<Error | null>((resolve) => a.aof.startRewrite(a.e, resolve));
  // Between rewrite steps, mutate, delete and create keys all over the keyspace, including keys
  // the snapshot has not reached yet (copy-on-write must save their old value first).
  let n = 0;
  const r = rng(3);
  while (a.aof.rewriting) {
    randomWorkload(a.run, 200, Math.floor(r() * 1e9), 40_000);
    n += 200;
    await new Promise((res) => setImmediate(res));
  }
  assert.equal(await done, null);
  assert.ok(n >= 1_000, `only ${n} writes happened during the rewrite`);
  randomWorkload(a.run, 500, 4, 40_000);
  const live = a.e.digest();
  a.aof.close();
  const files = fs.readdirSync(path.join(dir, 'appendonly')).sort();
  assert.deepEqual(files, ['blink.2.base.aof', 'blink.2.incr.aof', 'manifest'], 'old files deleted after the swap');
  const b = openPair(dir);
  assert.equal(b.e.digest(), live, `after ${n} concurrent writes`);
  b.aof.close();
});

test('INV-9: a crash during rewrite (before the manifest swap) recovers everything', async () => {
  const dir = tempDir();
  const a = openPair(dir);
  randomWorkload(a.run, 5000, 5);
  a.aof.startRewrite(a.e);
  randomWorkload(a.run, 200, 6); // these go to the new incr file
  a.aof.flush();
  const live = a.e.digest();
  // "Crash": open the directory as a fresh process would, while the rewrite is mid-way.
  const files = fs.readdirSync(path.join(dir, 'appendonly'));
  assert.ok(files.some((f) => f.endsWith('.tmp')), 'a temp base file exists mid-rewrite');
  const b = openPair(dir);
  assert.equal(b.e.digest(), live);
  assert.ok(!fs.readdirSync(path.join(dir, 'appendonly')).some((f) => f.endsWith('.tmp')), 'orphans removed');
  b.aof.close();
});

test('auto rewrite triggers when the log doubles past the minimum size', async () => {
  const srv = await spawnServer(['--appendfsync', 'no', '--auto-aof-rewrite-min-size', '64kb', '--auto-aof-rewrite-percentage', '100']);
  const c = await Client.connect(srv.port);
  for (let i = 0; i < 3000; i++) await c.call('SET', 'same-key', 'x'.repeat(50));
  await sleep(400);
  const info = (await c.call('INFO', 'persistence')) as string;
  assert.match(info, /aof_rewrites:[1-9]/);
  const size = Number(/aof_current_size:(\d+)/.exec(info)![1]);
  assert.ok(size < 64 * 1024, `compacted to ${size} bytes`);
  c.close();
  await srv.stop();
});
