// Server over TCP: client handshakes, pipelining, protocol errors (NFR-4), limits, slow consumers.
import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { Client, spawnServer, rng, sleep, type Spawned } from './helpers.ts';
import { encodeCommand } from '../src/core/reply.ts';
import { RespErrorValue } from '../src/server/resp.ts';

let srv: Spawned;
before(async () => {
  srv = await spawnServer(['--appendonly', 'no', '--proto-max-bulk-len', '1mb']);
});
after(async () => {
  await srv.stop();
});

test('handshakes used by common clients succeed', async () => {
  const c = await Client.connect(srv.port);
  await assert.rejects(c.call('HELLO', '3'), /NOPROTO/); // clients fall back to RESP2
  const hello = (await c.call('HELLO', '2', 'SETNAME', 'app')) as unknown[];
  assert.equal(hello[1], 'blink');
  assert.equal(await c.call('CLIENT', 'GETNAME'), 'app');
  assert.equal(await c.call('CLIENT', 'SETINFO', 'LIB-NAME', 'redis-py'), 'OK');
  assert.deepEqual(await c.call('COMMAND', 'DOCS'), []);
  assert.ok((await c.call('COMMAND', 'COUNT')) as number > 60);
  assert.equal(await c.call('SELECT', '0'), 'OK');
  await assert.rejects(c.call('SELECT', '1'), /out of range/);
  assert.match((await c.call('INFO', 'server')) as string, /blink_version:0\.1\.0/);
  assert.match((await c.call('INFO')) as string, /# Replication[\s\S]*role:master/);
  c.close();
});

test('pipelining: 5,000 commands in one write come back in order', async () => {
  const c = await Client.connect(srv.port);
  let wire = '';
  for (let i = 0; i < 2500; i++) wire += encodeCommand(['SET', 'p' + i, String(i)]) + encodeCommand(['GET', 'p' + i]);
  const replies = await c.sendBytes(Buffer.from(wire, 'latin1'), 5000);
  for (let i = 0; i < 2500; i++) assert.equal(replies[2 * i + 1], String(i));
  c.close();
});

test('a protocol error closes only the offending connection', async () => {
  const good = await Client.connect(srv.port);
  const bad = await Client.connect(srv.port);
  const replies = await bad.sendBytes(Buffer.from('*1\r\n$3\r\nfoo\r\n*2\r\n:1\r\n'), 2);
  assert.ok(replies[0] instanceof RespErrorValue); // unknown command 'foo'
  assert.match((replies[1] as RespErrorValue).message, /Protocol error: expected '\$', got ':'/);
  await sleep(50);
  assert.equal(bad.closed, true);
  assert.equal(await good.call('PING'), 'PONG');
  good.close();
});

test('oversized bulk length is rejected from the header (INV-13)', async () => {
  const c = await Client.connect(srv.port);
  const replies = await c.sendBytes(Buffer.from('*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2000000\r\n'), 1);
  assert.match((replies[0] as RespErrorValue).message, /invalid bulk length/);
  c.close();
});

test('fuzz: 200 connections sending random and mutated bytes never take the server down', async () => {
  const r = rng(2026);
  const tasks: Promise<void>[] = [];
  for (let i = 0; i < 200; i++) {
    tasks.push(
      new Promise<void>((resolve) => {
        const sock = net.connect(srv.port, '127.0.0.1', () => {
          let bytes: Buffer;
          if (r() < 0.5) {
            bytes = Buffer.alloc(1 + Math.floor(r() * 300));
            for (let j = 0; j < bytes.length; j++) bytes[j] = Math.floor(r() * 256);
          } else {
            bytes = Buffer.from(encodeCommand(['SET', 'fz' + i, 'v'.repeat(Math.floor(r() * 50))]), 'latin1');
            for (let m = 0; m < 3; m++) bytes[Math.floor(r() * bytes.length)] = Math.floor(r() * 256);
          }
          sock.end(bytes);
        });
        sock.on('data', () => {});
        sock.on('error', () => resolve());
        sock.on('close', () => resolve());
        setTimeout(() => {
          sock.destroy();
          resolve();
        }, 1000);
      }),
    );
  }
  await Promise.all(tasks);
  const c = await Client.connect(srv.port);
  assert.equal(await c.call('PING'), 'PONG');
  assert.equal(await c.call('SET', 'after-fuzz', '1'), 'OK');
  c.close();
  assert.equal(srv.proc.exitCode, null, 'server still running');
});

test('a client that never reads its replies does not stall other clients', async () => {
  const hog = await Client.connect(srv.port);
  await hog.call('SET', 'big', 'x'.repeat(500_000));
  const rssOf = async (c: Client) => Number(/process_rss:(\d+)/.exec((await c.call('INFO', 'memory')) as string)![1]);
  const rssBefore = await rssOf(hog);
  hog.sock.pause(); // stop reading
  let wire = '';
  for (let i = 0; i < 400; i++) wire += encodeCommand(['GET', 'big']);
  hog.sock.write(Buffer.from(wire, 'latin1')); // 200 MB of replies requested
  await sleep(200);
  const other = await Client.connect(srv.port);
  const t0 = performance.now();
  assert.equal(await other.call('PING'), 'PONG');
  assert.ok(performance.now() - t0 < 500);
  const growth = (await rssOf(other)) - rssBefore;
  // 200 MB of replies were requested; only about the high-water mark may be buffered.
  assert.ok(growth < 80 * 1024 * 1024, `server memory grew by ${(growth / 1048576).toFixed(0)} MB`);
  hog.close();
  other.close();
});

test('QUIT replies OK and closes', async () => {
  const c = await Client.connect(srv.port);
  assert.equal(await c.call('QUIT'), 'OK');
  await sleep(50);
  assert.equal(c.closed, true);
});

test('CONFIG GET/SET', async () => {
  const c = await Client.connect(srv.port);
  assert.deepEqual(await c.call('CONFIG', 'GET', 'maxmemory-policy'), ['maxmemory-policy', 'noeviction']);
  assert.equal(await c.call('CONFIG', 'SET', 'maxmemory-policy', 'allkeys-lfu'), 'OK');
  assert.deepEqual(await c.call('CONFIG', 'GET', 'maxmemory*'), ['maxmemory', '0', 'maxmemory-policy', 'allkeys-lfu', 'maxmemory-samples', '5']);
  await assert.rejects(c.call('CONFIG', 'SET', 'port', '1'), /immutable/);
  await assert.rejects(c.call('CONFIG', 'SET', 'maxmemory-policy', 'nope'), /must be one of/);
  await c.call('CONFIG', 'SET', 'maxmemory-policy', 'noeviction');
  c.close();
});
