// INV-2: commands are atomic. Many concurrent clients incrementing the same keys lose nothing.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { Client, spawnServer, type Spawned } from './helpers.ts';
import { encodeCommand } from '../src/core/reply.ts';

let srv: Spawned;
before(async () => {
  srv = await spawnServer(['--appendonly', 'yes', '--appendfsync', 'everysec']);
});
after(async () => {
  await srv.stop();
});

test('50 clients x 200 INCR on one key = exactly 10,000', async () => {
  const clients = await Promise.all(Array.from({ length: 50 }, () => Client.connect(srv.port)));
  await Promise.all(
    clients.map(async (c) => {
      for (let i = 0; i < 200; i++) await c.call('INCR', 'counter');
    }),
  );
  const c = clients[0];
  assert.equal(await c.call('GET', 'counter'), '10000');
  for (const x of clients) x.close();
});

test('pipelined INCRBY and HINCRBY from 20 clients interleave without lost updates', async () => {
  const clients = await Promise.all(Array.from({ length: 20 }, () => Client.connect(srv.port)));
  await Promise.all(
    clients.map(async (c, n) => {
      let wire = '';
      for (let i = 0; i < 500; i++) {
        wire += encodeCommand(['INCRBY', 'pipe', String(n + 1)]);
        wire += encodeCommand(['HINCRBY', 'h', 'f', '-1']);
      }
      await c.sendBytes(Buffer.from(wire, 'latin1'), 1000);
    }),
  );
  const expected = 500 * ((20 * 21) / 2);
  assert.equal(await clients[0].call('GET', 'pipe'), String(expected));
  assert.equal(await clients[0].call('HGET', 'h', 'f'), '-10000');
  for (const x of clients) x.close();
});

test('SET NX as a lock: exactly one of 100 racing clients wins', async () => {
  const clients = await Promise.all(Array.from({ length: 100 }, () => Client.connect(srv.port)));
  const results = await Promise.all(clients.map((c, i) => c.call('SET', 'lock', 'owner' + i, 'NX', 'PX', '10000')));
  assert.equal(results.filter((r) => r === 'OK').length, 1);
  for (const x of clients) x.close();
});
