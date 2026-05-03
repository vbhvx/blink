// Generate docs/PROTOCOL.md from the live command registry (the same table the server dispatches
// from), so the documented command list cannot drift from the code. Notes are hand-written below.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { BlinkServer } from '../src/server/server.ts';
import { DEFAULTS } from '../src/server/config.ts';
import { F, type Command } from '../src/core/engine.ts';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

export const GROUPS: [string, string[]][] = [
  ['Strings', ['get', 'set', 'setnx', 'setex', 'psetex', 'getdel', 'mget', 'mset', 'append', 'strlen', 'incr', 'decr', 'incrby', 'decrby']],
  ['Lists', ['lpush', 'rpush', 'lpop', 'rpop', 'llen', 'lrange', 'lindex', 'lset', 'ltrim']],
  ['Hashes', ['hset', 'hmset', 'hsetnx', 'hget', 'hmget', 'hdel', 'hgetall', 'hkeys', 'hvals', 'hlen', 'hexists', 'hincrby']],
  ['Keys and expiry', ['del', 'unlink', 'exists', 'type', 'keys', 'scan', 'dbsize', 'flushall', 'flushdb', 'expire', 'pexpire', 'expireat', 'pexpireat', 'ttl', 'pttl', 'persist']],
  ['Persistence', ['bgrewriteaof', 'lastsave', 'bgsave', 'save']],
  ['Replication', ['replicaof', 'slaveof', 'role', 'wait', 'psync', 'sync', 'replconf']],
  ['Server and connection', ['ping', 'echo', 'select', 'time', 'info', 'config', 'client', 'command', 'hello', 'quit', 'shutdown', 'debug', 'object', 'memory']],
];

export const NOTES: Record<string, string> = {
  set: 'EX, PX, EXAT, PXAT, NX, XX, KEEPTTL, GET. Logged and replicated as `SET k v PXAT <absolute ms>`. A deadline already past deletes the key.',
  setex: 'Logged as `SET k v PXAT <abs>`.',
  psetex: 'Logged as `SET k v PXAT <abs>`.',
  incr: 'Signed 64-bit; canonical integers only (no spaces, leading zeros or `+`). Keeps the TTL.',
  incrby: 'As INCR.',
  decrby: 'As INCR.',
  mset: 'Clears TTLs of the keys it sets.',
  lpop: 'Optional count (Redis 6.2 form); a missing key with a count returns a null array.',
  rpop: 'As LPOP.',
  hmset: 'Alias of HSET that replies OK.',
  expire: 'NX, XX, GT, LT. Logged as `PEXPIREAT k <abs>`; a past deadline deletes the key (logged as DEL).',
  pexpire: 'As EXPIRE.',
  expireat: 'As EXPIRE.',
  pexpireat: 'As EXPIRE.',
  ttl: 'Rounded like Redis: (ms + 500) / 1000. -2 missing, -1 no TTL.',
  keys: 'Glob: * ? [abc] [^a] [a-z] and \\ escapes. Walks the whole keyspace, so it blocks like it does in Redis; use SCAN.',
  scan: 'MATCH, COUNT, TYPE. The cursor counts down through an array of keys; every key present for the whole scan is returned at least once.',
  flushall: 'ASYNC and SYNC accepted; both are synchronous.',
  flushdb: 'Same as FLUSHALL (there is only database 0).',
  unlink: 'Same as DEL (deletion is not done in the background).',
  bgrewriteaof: 'Fork-less rewrite: a copy-on-write snapshot written a chunk per event-loop turn.',
  bgsave: 'Returns an error: there is no RDB file. Use BGREWRITEAOF.',
  save: 'Returns an error: there is no RDB file.',
  lastsave: 'Time of the last completed rewrite.',
  replicaof: '`REPLICAOF host port` or `REPLICAOF NO ONE` (promote; a new replication id).',
  slaveof: 'Alias of REPLICAOF.',
  role: 'Primary: offset and replicas with their acknowledged offsets. Replica: link state and offset.',
  wait: 'Sends REPLCONF GETACK and waits for N replicas to acknowledge everything written so far.',
  psync: 'Replica handshake. Offsets mean bytes processed (Redis sends offset + 1). The full-sync payload is Blink commands, not RDB.',
  sync: 'Same as `PSYNC ? -1`.',
  replconf: 'listening-port, capa, ACK, GETACK.',
  select: 'Only database 0.',
  info: 'Sections: server, clients, memory, persistence, stats, replication, keyspace. `redis_version:7.2.0` is reported for clients that gate features on it.',
  config: 'GET (glob), SET for runtime parameters, RESETSTAT. No CONFIG REWRITE.',
  client: 'ID, SETNAME, GETNAME, SETINFO, LIST, INFO, `KILL TYPE master|replica`.',
  command: 'No arguments, COUNT, INFO, DOCS (empty: clients that ask for docs carry on).',
  hello: 'HELLO 2 (with SETNAME) works; HELLO 3 gets -NOPROTO so clients fall back to RESP2. AUTH is refused.',
  shutdown: 'Flushes and fsyncs the log, then exits.',
  debug: 'DIGEST (order-independent hash of the dataset), SLEEP, SET-ACTIVE-EXPIRE 0|1, REPLICA-PAUSE ms (Blink only: drop the replica link and wait).',
  object: 'ENCODING (int, embstr, raw, quicklist, hashtable: names only), FREQ (LFU policies), IDLETIME (other policies), REFCOUNT.',
  memory: 'USAGE: the key\'s estimated bytes (see README, Memory accounting).',
};

function flags(c: Command): string {
  const f: string[] = [];
  if (c.flags & F.WRITE) f.push('write');
  else f.push('read');
  if (c.flags & F.DENYOOM) f.push('denyoom');
  if (c.flags & F.ADMIN) f.push('admin');
  if (c.flags & F.LOADING_OK) f.push('loading');
  return f.join(', ');
}

function arity(n: number): string {
  return n > 0 ? `${n - 1}` : `${-n - 1}+`;
}

export function commandTable(): { group: string; rows: { name: string; args: string; flags: string; note: string }[] }[] {
  const s = new BlinkServer({ ...structuredClone(DEFAULTS), appendonly: false });
  const all = s.engine.commands;
  const listed = new Set(GROUPS.flatMap(([, names]) => names));
  const missing = [...all.keys()].filter((n) => !listed.has(n));
  if (missing.length) throw new Error('commands missing from GROUPS: ' + missing.join(', '));
  return GROUPS.map(([group, names]) => ({
    group,
    rows: names.map((n) => {
      const c = all.get(n);
      if (!c) throw new Error('GROUPS lists unknown command ' + n);
      return { name: n.toUpperCase(), args: arity(c.arity), flags: flags(c), note: NOTES[n] ?? '' };
    }),
  }));
}

if (import.meta.main) {
  const t = commandTable();
  const total = t.reduce((a, g) => a + g.rows.length, 0);
  const md = [
    '# Blink protocol and command reference',
    '',
    '<!-- generated by scripts/gen-docs.ts from the live command registry; edit NOTES there -->',
    '',
    `Blink speaks **RESP2** over TCP: requests are arrays of bulk strings (\`*<n>\\r\\n$<len>\\r\\n...\`) or inline`,
    'commands (`PING\\r\\n`), pipelined freely. Replies are simple strings, errors, integers, bulk strings, null',
    'bulk (`$-1`), arrays and null arrays (`*-1`). There is no RESP3: `HELLO 3` gets `-NOPROTO`, which makes',
    'clients fall back to RESP2.',
    '',
    'Limits: a bulk string up to `proto-max-bulk-len` (64 MB by default), up to 1,048,576 arguments, inline',
    'commands and headers up to 64 KB. A frame over a limit, or a malformed frame, gets `-ERR Protocol error: ...`',
    'and that connection (only that one) is closed.',
    '',
    'Error prefixes follow Redis so clients map them: `ERR`, `WRONGTYPE`, `OOM`, `READONLY`, `LOADING`, `NOPROTO`.',
    '',
    `## Commands (${total})`,
    '',
    'Args = arguments after the command name (`2+` = at least two). Flags: `write` commands are refused on a replica',
    '(`-READONLY`); `denyoom` writes are refused with `-OOM` when memory is over `maxmemory` and nothing can be evicted;',
    '`loading` commands still work while a replica loads a full sync.',
    '',
    ...t.flatMap((g) => [
      `### ${g.group}`,
      '',
      '| Command | Args | Flags | Notes |',
      '|---|---|---|---|',
      ...g.rows.map((r) => `| ${r.name} | ${r.args} | ${r.flags} | ${r.note.replace(/\|/g, '\\|')} |`),
      '',
    ]),
    '## Not supported',
    '',
    'Transactions (MULTI/EXEC/WATCH), pub/sub, Lua (EVAL), streams, sets, sorted sets, bitmaps, HyperLogLog, geo,',
    'cluster commands, AUTH and ACLs, multiple databases, RDB files (SAVE/BGSAVE), CLIENT KILL by address, CONFIG',
    'REWRITE, MONITOR, OBJECT FREQ under LRU policies (as in Redis). An unsupported command gets',
    "`-ERR unknown command '<name>', with args beginning with: ...`.",
    '',
    '## Replication wire contract',
    '',
    'Replica → primary: `PING`, `REPLCONF listening-port <p>`, `REPLCONF capa eof capa psync2`, `PSYNC <replid|?> <offset|-1>`.',
    'Primary → replica: `+CONTINUE <replid>` then the stream from `<offset>`, or `+FULLRESYNC <replid> <offset>`',
    'then `$EOF:<40 chars>\\r\\n`, the snapshot as RESP commands, the same 40 chars, then the stream from `<offset>`.',
    'The replica sends `REPLCONF ACK <offset>` every second and answers `REPLCONF GETACK *`. Offsets count stream',
    'bytes processed. Because the snapshot is not RDB and offsets are not +1, a real Redis replica cannot follow a',
    'Blink primary or the other way round.',
    '',
    '## On-disk format',
    '',
    '`<dir>/appendonly/manifest` (first line `format blink-aof 1`, then `seq`, `base` and `incr` lines), base files',
    'written by a rewrite and incr files with every write since. All are RESP commands with absolute deadlines',
    '(`SET ... PXAT`, `PEXPIREAT`), so `cat` shows them and replaying them later never extends a TTL.',
    '',
  ].join('\n');
  fs.writeFileSync(path.join(root, 'docs/PROTOCOL.md'), md);
  console.log(`docs/PROTOCOL.md: ${total} commands`);
}
