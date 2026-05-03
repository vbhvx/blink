// Compatibility: two widely used third-party RESP clients (ioredis 5, node-redis 4) connect to
// Blink unchanged, run their handshakes, and use strings, TTLs, lists, hashes, pipelines and errors.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { Redis } from 'ioredis';
import { createClient } from 'redis';
import { spawnServer, type Spawned } from './helpers.ts';

let srv: Spawned;
before(async () => {
  srv = await spawnServer(['--appendonly', 'no']);
});
after(async () => {
  await srv.stop();
});

test('ioredis: handshake, commands, pipeline and error mapping', async () => {
  const r = new Redis({ port: srv.port, host: '127.0.0.1', connectionName: 'compat-test', lazyConnect: true, maxRetriesPerRequest: 1 });
  await r.connect(); // ioredis checks INFO for loading:0 before it is ready
  assert.equal(await r.set('io:k', 'v', 'EX', 100), 'OK');
  assert.equal(await r.get('io:k'), 'v');
  assert.equal(await r.ttl('io:k'), 100);
  assert.equal(await r.set('io:k', 'w', 'NX'), null);
  assert.equal(await r.incrby('io:n', 5), 5);
  assert.equal(await r.rpush('io:l', 'a', 'b', 'c'), 3);
  assert.deepEqual(await r.lrange('io:l', 0, -1), ['a', 'b', 'c']);
  await r.hset('io:h', { name: 'Ada', lang: 'en' });
  assert.deepEqual(await r.hgetall('io:h'), { name: 'Ada', lang: 'en' });
  const res = await r.pipeline().incr('io:p').incr('io:p').get('io:p').exec();
  assert.deepEqual(res!.map(([, v]) => v), [1, 2, '2']);
  await assert.rejects(r.lpush('io:k', 'x'), /WRONGTYPE/);
  assert.equal(await r.client('GETNAME'), 'compat-test');
  const buf = Buffer.from([0, 255, 13, 10, 128]);
  await r.set('io:bin', buf);
  assert.deepEqual(await r.getBuffer('io:bin'), buf);
  r.disconnect();
});

test('node-redis: handshake, commands, multi-key and scan iterator', async () => {
  const c = createClient({ url: `redis://127.0.0.1:${srv.port}`, name: 'compat-node-redis' });
  c.on('error', () => {});
  await c.connect();
  assert.equal(await c.set('nr:k', 'v', { PX: 5000 }), 'OK');
  assert.equal(await c.get('nr:k'), 'v');
  assert.ok((await c.pTTL('nr:k')) > 4000);
  assert.equal(await c.mSet({ 'nr:a': '1', 'nr:b': '2' }), 'OK');
  assert.deepEqual(await c.mGet(['nr:a', 'nr:b', 'nr:none']), ['1', '2', null]);
  assert.equal(await c.hIncrBy('nr:h', 'f', 3), 3);
  const seen: string[] = [];
  for await (const k of c.scanIterator({ MATCH: 'nr:*', COUNT: 2 })) seen.push(k);
  assert.deepEqual(seen.sort(), ['nr:a', 'nr:b', 'nr:h', 'nr:k']);
  assert.equal(await c.ping(), 'PONG');
  await c.quit();
});
