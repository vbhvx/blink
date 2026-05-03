// RESP parser tests: framing (INV-1), limits (INV-13) and fuzzing of partial and malformed frames.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { RespParser, ProtocolError, ReplyParser, splitInline, RespErrorValue, RespSimpleValue } from '../src/server/resp.ts';
import { encodeCommand, encodeReply, OK, err, NIL_ARRAY } from '../src/core/reply.ts';
import { rng as makeRng } from './helpers.ts';

function parseAll(p: RespParser): string[][] {
  const out: string[][] = [];
  for (let c = p.next(); c !== null; c = p.next()) out.push(c);
  return out;
}

function bin(s: string): Buffer {
  return Buffer.from(s, 'latin1');
}

test('parses a pipeline of multibulk commands', () => {
  const p = new RespParser();
  p.feed(bin(encodeCommand(['SET', 'k', 'v']) + encodeCommand(['GET', 'k'])));
  assert.deepEqual(parseAll(p), [['SET', 'k', 'v'], ['GET', 'k']]);
});

test('parses inline commands with quotes and escapes', () => {
  const p = new RespParser();
  p.feed(bin('PING\r\nSET "a b" \'c d\'\r\n\r\nECHO "x\\x41\\n"\n'));
  assert.deepEqual(parseAll(p), [['PING'], ['SET', 'a b', 'c d'], ['ECHO', 'xA\n']]);
});

test('unbalanced quotes are a protocol error', () => {
  assert.throws(() => splitInline('SET "abc'), ProtocolError);
  assert.throws(() => splitInline('SET "abc"def'), ProtocolError);
});

test('binary-safe: every byte value round-trips through a bulk string', () => {
  let all = '';
  for (let i = 0; i < 256; i++) all += String.fromCharCode(i);
  const p = new RespParser();
  p.feed(bin(encodeCommand(['SET', all, all + '\r\n'])));
  assert.deepEqual(p.next(), ['SET', all, all + '\r\n']);
});

test('empty multibulk (*0 and *-1) is skipped like Redis', () => {
  const p = new RespParser();
  p.feed(bin('*0\r\n*-1\r\n' + encodeCommand(['PING'])));
  assert.deepEqual(parseAll(p), [['PING']]);
});

test('tracks byte offsets of complete commands (used for replication offsets)', () => {
  const p = new RespParser({ allowInline: false });
  const a = encodeCommand(['SET', 'k', 'v']);
  const b = encodeCommand(['DEL', 'k']);
  p.feed(bin(a + b.slice(0, 5)));
  assert.deepEqual(p.next(), ['SET', 'k', 'v']);
  assert.equal(p.consumed, a.length);
  assert.equal(p.lastLength, a.length);
  assert.equal(p.next(), null);
  p.feed(bin(b.slice(5)));
  assert.deepEqual(p.next(), ['DEL', 'k']);
  assert.equal(p.consumed, a.length + b.length);
});

test('limits are enforced on the header, before allocation (INV-13)', () => {
  const p = new RespParser({ maxBulk: 100, maxArgs: 10 });
  p.feed(bin('*11\r\n'));
  assert.throws(() => p.next(), /invalid multibulk length/);
  const q = new RespParser({ maxBulk: 100 });
  q.feed(bin('*1\r\n$101\r\n'));
  assert.throws(() => q.next(), /invalid bulk length/);
  const r = new RespParser();
  r.feed(bin('*1\r\n$' + '9'.repeat(30) + '\r\n'));
  assert.throws(() => r.next(), /invalid bulk length/);
  const s = new RespParser({ maxInline: 1000 });
  s.feed(Buffer.alloc(2000, 0x41));
  assert.throws(() => s.next(), /too big inline request/);
  const t = new RespParser({ maxInline: 1000 });
  t.feed(bin('*' + '1'.repeat(1500)));
  assert.throws(() => t.next(), /too big mbulk count/);
});

test('malformed frames raise ProtocolError with Redis-style messages', () => {
  const cases: [string, RegExp][] = [
    ['*1\r\n:5\r\n', /expected '\$', got ':'/],
    ['*x\r\n', /invalid multibulk length/],
    ['*1\r\n$-5\r\n', /invalid bulk length/],
    ['*1\r\n$3\r\nabcXY', /expected CRLF after bulk/],
    ['*1\rX\n', /expected LF after CR/],
  ];
  for (const [input, re] of cases) {
    const p = new RespParser();
    p.feed(bin(input));
    assert.throws(() => p.next(), re, JSON.stringify(input));
  }
});

test('inline disabled (log and stream mode) rejects non-* frames', () => {
  const p = new RespParser({ allowInline: false });
  p.feed(bin('\0\0\0'));
  assert.throws(() => p.next(), /expected '\*'/);
});

// --- Fuzzing ----------------------------------------------------------------------------------

function randomArg(r: () => number): string {
  const kind = r();
  const len = kind < 0.6 ? Math.floor(r() * 12) : kind < 0.95 ? Math.floor(r() * 300) : Math.floor(r() * 70_000);
  let s = '';
  for (let i = 0; i < len; i++) s += String.fromCharCode(Math.floor(r() * 256));
  return s;
}

function randomCommands(r: () => number, n: number): string[][] {
  const cmds: string[][] = [];
  for (let i = 0; i < n; i++) {
    const argc = 1 + Math.floor(r() * 6);
    const argv: string[] = [];
    for (let j = 0; j < argc; j++) argv.push(randomArg(r));
    cmds.push(argv);
  }
  return cmds;
}

test('fuzz INV-1: output is independent of how the bytes are split (500 pipelines)', () => {
  const r = makeRng(0xb1171);
  for (let iter = 0; iter < 500; iter++) {
    const cmds = randomCommands(r, 1 + Math.floor(r() * 8));
    const wire = bin(cmds.map(encodeCommand).join(''));
    // Whole buffer at once.
    const whole = new RespParser();
    whole.feed(wire);
    const expected = parseAll(whole);
    assert.deepEqual(expected, cmds);
    // Random split points, including 1-byte reads.
    const p = new RespParser();
    const got: string[][] = [];
    let i = 0;
    while (i < wire.length) {
      const step = r() < 0.3 ? 1 : 1 + Math.floor(r() * (r() < 0.5 ? 16 : 100_000));
      p.feed(wire.subarray(i, i + step));
      i += step;
      for (let c = p.next(); c !== null; c = p.next()) got.push(c);
    }
    assert.deepEqual(got, expected, `iteration ${iter}`);
    assert.equal(p.consumed, wire.length);
    assert.equal(p.pendingBytes, 0);
  }
});

test('fuzz NFR-4: random bytes never throw anything but ProtocolError (5,000 inputs)', () => {
  const r = makeRng(42);
  const alphabet = ['*', '$', '\r', '\n', '-', '1', '0', '9', ' ', '"', "'", '\\', 'x', 'A', '\0'];
  for (let iter = 0; iter < 5000; iter++) {
    const len = Math.floor(r() * 200);
    let s = '';
    for (let i = 0; i < len; i++) {
      s += r() < 0.7 ? alphabet[Math.floor(r() * alphabet.length)] : String.fromCharCode(Math.floor(r() * 256));
    }
    const p = new RespParser({ maxBulk: 1 << 16, maxInline: 1 << 12 });
    try {
      p.feed(bin(s));
      let guard = 0;
      while (p.next() !== null) if (++guard > 10_000) assert.fail('parser loop did not terminate');
    } catch (e) {
      if (!(e instanceof ProtocolError)) throw e;
    }
  }
});

test('fuzz NFR-4: mutated valid frames either parse, wait for more, or raise ProtocolError', () => {
  const r = makeRng(7);
  for (let iter = 0; iter < 3000; iter++) {
    const cmds = randomCommands(r, 1 + Math.floor(r() * 3)).map((c) => c.map((a) => a.slice(0, 50)));
    const bytes = bin(cmds.map(encodeCommand).join(''));
    const mutations = 1 + Math.floor(r() * 3);
    for (let m = 0; m < mutations; m++) {
      const at = Math.floor(r() * bytes.length);
      const op = r();
      if (op < 0.5) bytes[at] = Math.floor(r() * 256);
      else if (op < 0.75) bytes[at] = [0x2a, 0x24, 0x0d, 0x0a, 0x2d][Math.floor(r() * 5)];
      else bytes[at] = 0x30 + Math.floor(r() * 10);
    }
    const truncated = r() < 0.3 ? bytes.subarray(0, Math.floor(r() * bytes.length)) : bytes;
    const p = new RespParser();
    try {
      p.feed(truncated);
      while (p.next() !== null);
      // If it did not throw, every byte is either consumed or waiting as an incomplete frame.
      assert.ok(p.pendingBytes <= truncated.length);
    } catch (e) {
      if (!(e instanceof ProtocolError)) throw e;
    }
  }
});

test('large bulk arriving in small chunks is parked, not re-concatenated per read', () => {
  const big = 'z'.repeat(5 * 1024 * 1024);
  const wire = bin(encodeCommand(['SET', 'k', big]));
  const p = new RespParser();
  const t0 = performance.now();
  for (let i = 0; i < wire.length; i += 1024) {
    p.feed(wire.subarray(i, i + 1024));
    const c = p.next();
    if (c) assert.equal(c[2].length, big.length);
  }
  // 5,120 reads of 1 KB. Quadratic concatenation would copy ~13 GB and take many seconds.
  assert.ok(performance.now() - t0 < 2000, 'parsing took too long');
  assert.equal(p.consumed, wire.length);
});

// --- Reply encoder and client-side reply parser ------------------------------------------------

test('reply encoder and reply parser agree', () => {
  const wire = [OK, err('ERR boom'), 42, -7, 2n ** 62n, 'bulk\r\n', '', null, NIL_ARRAY, ['a', 1, null, ['nested']]]
    .map((v) => encodeReply(v as never))
    .join('');
  const rp = new ReplyParser();
  const all = bin(wire);
  const out: unknown[] = [];
  for (let i = 0; i < all.length; i++) {
    rp.feed(all.subarray(i, i + 1));
    for (let v = rp.next(); v !== undefined; v = rp.next()) out.push(v);
  }
  assert.deepEqual(out, [
    new RespSimpleValue('OK'),
    new RespErrorValue('ERR boom'),
    42,
    -7,
    2n ** 62n,
    'bulk\r\n',
    '',
    null,
    null,
    ['a', 1, null, ['nested']],
  ]);
});
