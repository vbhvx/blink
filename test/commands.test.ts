// Command semantics against the engine, compared with documented Redis behaviour.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { testEngine, isErr } from './engine-helpers.ts';
import { parseInt64 } from '../src/core/commands.ts';
import { globMatch } from '../src/core/glob.ts';

test('GET/SET basics and SET options NX, XX, GET, KEEPTTL', () => {
  const { run } = testEngine();
  assert.equal(run('GET', 'k'), null);
  assert.equal(run('SET', 'k', 'v1'), 'OK');
  assert.equal(run('GET', 'k'), 'v1');
  assert.equal(run('SET', 'k', 'v2', 'NX'), null);
  assert.equal(run('SET', 'other', 'v', 'XX'), null);
  assert.equal(run('SET', 'k', 'v3', 'XX', 'GET'), 'v1');
  assert.equal(run('GET', 'k'), 'v3');
  assert.equal(run('SET', 'k', 'v4', 'NX', 'GET'), 'v3');
  assert.equal(run('GET', 'k'), 'v3');
  assert.ok(isErr(run('SET', 'k', 'v', 'NX', 'XX'), /syntax/));
  assert.ok(isErr(run('SET', 'k', 'v', 'EX', '10', 'PX', '100'), /syntax/));
  assert.ok(isErr(run('SET', 'k', 'v', 'EX', '0'), /invalid expire time/));
  assert.ok(isErr(run('SET', 'k', 'v', 'EX', 'abc'), /not an integer/));
  run('SET', 'k', 'v', 'EX', '100');
  run('SET', 'k', 'w', 'KEEPTTL');
  assert.equal(run('TTL', 'k'), 100);
  run('SET', 'k', 'x'); // plain SET clears the TTL
  assert.equal(run('TTL', 'k'), -1);
});

test('SET GET on a non-string is WRONGTYPE and changes nothing', () => {
  const { run } = testEngine();
  run('LPUSH', 'l', 'a');
  assert.ok(isErr(run('SET', 'l', 'v', 'GET'), /WRONGTYPE/));
  assert.equal(run('TYPE', 'l'), 'list');
  assert.ok(isErr(run('GET', 'l'), /WRONGTYPE/));
  assert.equal(run('SET', 'l', 'v'), 'OK'); // plain SET overwrites any type
  assert.equal(run('TYPE', 'l'), 'string');
});

test('INCR family: canonical integers, overflow, keeps TTL', () => {
  const { run } = testEngine();
  assert.equal(run('INCR', 'n'), 1);
  assert.equal(run('INCRBY', 'n', '41'), 42);
  assert.equal(run('DECRBY', 'n', '50'), -8);
  assert.equal(run('DECR', 'n'), -9);
  run('SET', 'n', '9223372036854775806');
  assert.equal(run('INCR', 'n'), 9223372036854775807n);
  assert.ok(isErr(run('INCR', 'n'), /overflow/));
  assert.equal(run('GET', 'n'), '9223372036854775807');
  for (const bad of [' 1', '1 ', '01', '+1', '1.0', '', 'abc', '-0', '99999999999999999999']) {
    run('SET', 'b', bad);
    assert.ok(isErr(run('INCR', 'b'), /not an integer/), JSON.stringify(bad));
  }
  run('SET', 't', '5', 'EX', '100');
  run('INCR', 't');
  assert.equal(run('TTL', 't'), 100);
  assert.ok(isErr(run('INCRBY', 'n', 'x'), /not an integer/));
  assert.ok(isErr(run('DECRBY', 'z', '-9223372036854775808'), /overflow/));
});

test('parseInt64 matches string2ll', () => {
  assert.equal(parseInt64('0'), 0);
  assert.equal(parseInt64('-9223372036854775808'), -9223372036854775808n);
  assert.equal(parseInt64('9223372036854775808'), null);
  assert.equal(parseInt64('007'), null);
});

test('MSET/MGET/GETDEL/APPEND/STRLEN/SETNX/SETEX', () => {
  const { run } = testEngine();
  assert.equal(run('MSET', 'a', '1', 'b', '2'), 'OK');
  assert.ok(isErr(run('MSET', 'a', '1', 'b'), /wrong number/));
  run('LPUSH', 'l', 'x');
  assert.deepEqual(run('MGET', 'a', 'b', 'nope', 'l'), ['1', '2', null, null]);
  assert.equal(run('APPEND', 'a', 'xyz'), 4);
  assert.equal(run('STRLEN', 'a'), 4);
  assert.equal(run('GETDEL', 'a'), '1xyz');
  assert.equal(run('EXISTS', 'a'), 0);
  assert.equal(run('SETNX', 'b', 'z'), 0);
  assert.equal(run('SETNX', 'c', 'z'), 1);
  assert.equal(run('SETEX', 'd', '10', 'v'), 'OK');
  assert.equal(run('TTL', 'd'), 10);
  assert.equal(run('PSETEX', 'd', '1500', 'v'), 'OK');
  assert.equal(run('PTTL', 'd'), 1500);
});

test('DEL/EXISTS/TYPE/KEYS/DBSIZE/FLUSHALL', () => {
  const { run } = testEngine();
  run('MSET', 'user:1', 'a', 'user:2', 'b', 'order:1', 'c');
  assert.equal(run('EXISTS', 'user:1', 'user:1', 'nope'), 2);
  assert.deepEqual((run('KEYS', 'user:*') as string[]).sort(), ['user:1', 'user:2']);
  assert.equal(run('DEL', 'user:1', 'nope'), 1);
  assert.equal(run('DBSIZE'), 2);
  assert.equal(run('TYPE', 'nope'), 'none');
  assert.equal(run('FLUSHALL'), 'OK');
  assert.equal(run('DBSIZE'), 0);
});

test('SCAN returns every key present for the whole scan, despite deletes and inserts', () => {
  const { run } = testEngine();
  for (let i = 0; i < 1000; i++) run('SET', 'k' + i, 'v');
  const seen = new Set<string>();
  let cursor = '0';
  let round = 0;
  do {
    const [next, batch] = run('SCAN', cursor, 'COUNT', '37') as [string, string[]];
    for (const k of batch) seen.add(k);
    cursor = next;
    // Churn while scanning: delete some even keys >= 500, add new keys.
    run('DEL', 'k' + (500 + 2 * round));
    run('SET', 'new' + round, 'v');
    round++;
  } while (cursor !== '0');
  for (let i = 0; i < 1000; i++) {
    const stable = i < 500 || i % 2 === 1 || i >= 500 + 2 * round;
    if (stable) assert.ok(seen.has('k' + i), 'missed k' + i);
  }
  const [, onlyHashes] = run('SCAN', '0', 'COUNT', '10000', 'TYPE', 'hash') as [string, string[]];
  assert.deepEqual(onlyHashes, []);
});

test('lists: push, pop with count, range, index, set, trim, empty list deletes key', () => {
  const { run } = testEngine();
  assert.equal(run('RPUSH', 'l', 'a', 'b', 'c'), 3);
  assert.equal(run('LPUSH', 'l', 'z'), 4);
  assert.deepEqual(run('LRANGE', 'l', '0', '-1'), ['z', 'a', 'b', 'c']);
  assert.deepEqual(run('LRANGE', 'l', '-2', '100'), ['b', 'c']);
  assert.deepEqual(run('LRANGE', 'l', '5', '10'), []);
  assert.equal(run('LINDEX', 'l', '-1'), 'c');
  assert.equal(run('LINDEX', 'l', '9'), null);
  assert.equal(run('LSET', 'l', '0', 'Z'), 'OK');
  assert.ok(isErr(run('LSET', 'l', '9', 'x'), /out of range/));
  assert.equal(run('LPOP', 'l'), 'Z');
  assert.deepEqual(run('RPOP', 'l', '2'), ['c', 'b']);
  assert.equal(run('LLEN', 'l'), 1);
  assert.deepEqual(run('LPOP', 'l', '0'), []);
  assert.equal(run('LPOP', 'l'), 'a');
  assert.equal(run('EXISTS', 'l'), 0);
  assert.equal(run('LPOP', 'l'), null);
  assert.equal(run('LPOP', 'l', '3'), null); // *-1 nil array
  run('RPUSH', 't', '1', '2', '3', '4', '5');
  assert.equal(run('LTRIM', 't', '1', '-2'), 'OK');
  assert.deepEqual(run('LRANGE', 't', '0', '-1'), ['2', '3', '4']);
  run('LTRIM', 't', '5', '1');
  assert.equal(run('EXISTS', 't'), 0);
  run('SET', 's', 'v');
  assert.ok(isErr(run('LPUSH', 's', 'x'), /WRONGTYPE/));
  assert.ok(isErr(run('LPOP', 's'), /WRONGTYPE/));
});

test('hashes: set, get, del, incr, getall, empty hash deletes key', () => {
  const { run } = testEngine();
  assert.equal(run('HSET', 'h', 'a', '1', 'b', '2'), 2);
  assert.equal(run('HSET', 'h', 'a', '10', 'c', '3'), 1);
  assert.ok(isErr(run('HSET', 'h', 'a'), /wrong number/));
  assert.equal(run('HGET', 'h', 'a'), '10');
  assert.deepEqual(run('HMGET', 'h', 'a', 'x'), ['10', null]);
  assert.equal(run('HLEN', 'h'), 3);
  assert.equal(run('HEXISTS', 'h', 'b'), 1);
  assert.deepEqual(run('HKEYS', 'h'), ['a', 'b', 'c']);
  assert.deepEqual(run('HVALS', 'h'), ['10', '2', '3']);
  assert.deepEqual(run('HGETALL', 'h'), ['a', '10', 'b', '2', 'c', '3']);
  assert.equal(run('HINCRBY', 'h', 'a', '-11'), -1);
  assert.equal(run('HINCRBY', 'h', 'new', '5'), 5);
  run('HSET', 'h', 'str', 'x');
  assert.ok(isErr(run('HINCRBY', 'h', 'str', '1'), /hash value is not an integer/));
  assert.equal(run('HSETNX', 'h', 'a', 'no'), 0);
  assert.equal(run('HMSET', 'h2', 'f', 'v'), 'OK');
  assert.equal(run('HDEL', 'h2', 'f', 'nope'), 1);
  assert.equal(run('EXISTS', 'h2'), 0);
  run('LPUSH', 'l', 'x');
  assert.ok(isErr(run('HGET', 'l', 'a'), /WRONGTYPE/));
});

test('dispatcher: unknown command, arity, effects are deterministic', () => {
  const { run, effects } = testEngine();
  assert.ok(isErr(run('NOPE', 'x'), /unknown command 'NOPE'/));
  assert.ok(isErr(run('GET'), /wrong number of arguments for 'get'/));
  assert.ok(isErr(run('GET', 'a', 'b'), /wrong number/));
  effects.length = 0;
  run('SET', 'k', 'v', 'EX', '10');
  run('EXPIRE', 'k', '20');
  run('GET', 'k'); // reads produce no effects
  run('INCR', 'n');
  assert.deepEqual(effects, [
    ['SET', 'k', 'v', 'PXAT', String(1_700_000_000_000 + 10_000)],
    ['PEXPIREAT', 'k', String(1_700_000_000_000 + 20_000)],
    ['INCR', 'n'],
  ]);
});

test('glob matching follows Redis rules', () => {
  assert.ok(globMatch('h?llo', 'hello'));
  assert.ok(globMatch('h*llo', 'heeeello'));
  assert.ok(globMatch('h[ae]llo', 'hallo'));
  assert.ok(!globMatch('h[^e]llo', 'hello'));
  assert.ok(globMatch('h[a-b]llo', 'hbllo'));
  assert.ok(globMatch('h\\*llo', 'h*llo'));
  assert.ok(!globMatch('h\\*llo', 'hello'));
  assert.ok(globMatch('*', ''));
});

test('OBJECT and MEMORY USAGE introspection', () => {
  const { run } = testEngine();
  run('SET', 'i', '123');
  run('SET', 's', 'short');
  run('SET', 'r', 'x'.repeat(100));
  assert.equal(run('OBJECT', 'ENCODING', 'i'), 'int');
  assert.equal(run('OBJECT', 'ENCODING', 's'), 'embstr');
  assert.equal(run('OBJECT', 'ENCODING', 'r'), 'raw');
  assert.ok((run('MEMORY', 'USAGE', 'r') as number) > 100);
  assert.ok(isErr(run('OBJECT', 'FREQ', 'i'), /LFU maxmemory policy is not selected/));
});
