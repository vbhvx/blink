// Data commands: strings, lists, hashes, keys and expiry. Registered on an Engine by
// registerDataCommands(). Each handler returns a reply and calls e.emit() with the effect to log
// and replicate, which must be deterministic (absolute deadlines, explicit DELs).

import { Deque } from './deque.ts';
import {
  Engine,
  Entry,
  F,
  T_HASH,
  T_LIST,
  T_STRING,
  TYPE_NAMES,
  MEM,
  valueSize,
  type Command,
  type Ctx,
  type Handler,
} from './engine.ts';
import { globMatch } from './glob.ts';
import { E, NIL_ARRAY, OK, PONG, Simple, err, wrongArity, type Reply } from './reply.ts';

const INT64_MAX = 9223372036854775807n;
const INT64_MIN = -9223372036854775808n;
/** Deadlines beyond this are rejected (as Redis does when ms arithmetic would overflow). */
const MAX_DEADLINE = 8_640_000_000_000_000;

/** Parse a canonical signed 64-bit integer the way Redis's string2ll does. */
export function parseInt64(s: string): number | bigint | null {
  const n = s.length;
  if (n === 0 || n > 20) return null;
  let i = 0;
  if (s.charCodeAt(0) === 45) {
    if (n === 1) return null;
    i = 1;
  }
  if (s.charCodeAt(i) === 48 && n > i + 1) return null; // leading zero
  if (s === '-0') return null;
  for (let j = i; j < n; j++) {
    const c = s.charCodeAt(j);
    if (c < 48 || c > 57) return null;
  }
  if (n <= 15) return Number(s);
  const b = BigInt(s);
  if (b > INT64_MAX || b < INT64_MIN) return null;
  return Number.isSafeInteger(Number(b)) ? Number(b) : b;
}

function parseNum(s: string): number | null {
  const v = parseInt64(s);
  if (v === null) return null;
  return typeof v === 'bigint' ? Number(v) : v;
}

function addInt64(a: number | bigint, b: number | bigint): number | bigint | null {
  if (typeof a === 'number' && typeof b === 'number') {
    const r = a + b;
    if (Number.isSafeInteger(r)) return r;
  }
  const r = BigInt(a) + BigInt(b);
  if (r > INT64_MAX || r < INT64_MIN) return null;
  return Number.isSafeInteger(Number(r)) ? Number(r) : r;
}

// --- Registration helpers -----------------------------------------------------------------

function cmd(name: string, arity: number, flags: number, fn: Handler, firstKey = 1, lastKey = 1, step = 1): Command {
  return { name, arity, flags, fn, firstKey, lastKey, step };
}

const W = F.WRITE;
const WD = F.WRITE | F.DENYOOM;
const R = F.READONLY;
const RF = F.READONLY | F.FAST;

export function registerDataCommands(engine: Engine): void {
  for (const c of DATA_COMMANDS) engine.register(c);
}

// --- Generic helpers ------------------------------------------------------------------------

function getString(e: Engine, key: string, ctx: Ctx): Entry | null | 'wrongtype' {
  const ent = e.read(key, ctx);
  if (ent === undefined) return null;
  if (ent.type !== T_STRING) return 'wrongtype';
  return ent;
}

/** Store a string at key: in place for existing strings (keeps LFU history), else replace. */
function storeString(e: Engine, key: string, val: string, cur: Entry | undefined, expireAt: number): void {
  if (cur !== undefined && cur.type === T_STRING) {
    e.willWrite(key);
    e.touch(cur);
    e.setStringValue(cur, val);
    if (cur.expireAt !== expireAt) e.setExpire(key, cur, expireAt);
    return;
  }
  if (cur !== undefined) e.delete(key);
  e.add(key, new Entry(T_STRING, val), expireAt);
}

function deadlineFrom(e: Engine, unit: string, n: number): number {
  switch (unit) {
    case 'EX':
      return e.now + n * 1000;
    case 'PX':
      return e.now + n;
    case 'EXAT':
      return n * 1000;
    default:
      return n; // PXAT
  }
}

// --- Strings ----------------------------------------------------------------------------------

const set: Handler = (e, argv, ctx) => {
  const key = argv[1];
  const val = argv[2];
  let nx = false;
  let xx = false;
  let get = false;
  let keepttl = false;
  let hasExp = false;
  let expireAt = 0;
  for (let i = 3; i < argv.length; i++) {
    const o = argv[i].toUpperCase();
    if (o === 'NX' && !xx) nx = true;
    else if (o === 'XX' && !nx) xx = true;
    else if (o === 'GET') get = true;
    else if (o === 'KEEPTTL' && !hasExp) keepttl = true;
    else if ((o === 'EX' || o === 'PX' || o === 'EXAT' || o === 'PXAT') && !keepttl && !hasExp && i + 1 < argv.length) {
      const n = parseNum(argv[++i]);
      if (n === null) return E.notInt;
      if (n <= 0) return err("ERR invalid expire time in 'set' command");
      expireAt = deadlineFrom(e, o, n);
      if (expireAt > MAX_DEADLINE) return err("ERR invalid expire time in 'set' command");
      hasExp = true;
    } else return E.syntax;
  }
  const cur = e.lookup(key, ctx);
  let old: Reply = null;
  if (get && cur !== undefined) {
    if (cur.type !== T_STRING) return E.wrongType;
    old = cur.value as string;
  }
  if ((nx && cur !== undefined) || (xx && cur === undefined)) return get ? old : null;
  // A client asking for a deadline that already passed: the key ends up deleted (Redis 7).
  if (hasExp && expireAt <= e.now && ctx.origin === 'client') {
    if (cur !== undefined) {
      e.delete(key);
      e.emit(['DEL', key]);
    }
    return get ? old : OK;
  }
  storeString(e, key, val, cur, keepttl && cur !== undefined ? cur.expireAt : expireAt);
  // INV-4: the relative form never reaches the log or the replicas.
  if (hasExp) e.emit(['SET', key, val, 'PXAT', String(expireAt)]);
  else if (keepttl) e.emit(['SET', key, val, 'KEEPTTL']);
  else e.emit(['SET', key, val]);
  return get ? old : OK;
};

const setnx: Handler = (e, argv, ctx) => {
  if (e.lookup(argv[1], ctx) !== undefined) return 0;
  e.add(argv[1], new Entry(T_STRING, argv[2]));
  e.emit(['SET', argv[1], argv[2]]);
  return 1;
};

function setexLike(unit: 'EX' | 'PX'): Handler {
  return (e, argv, ctx) => {
    const n = parseNum(argv[2]);
    if (n === null) return E.notInt;
    if (n <= 0) return err(`ERR invalid expire time in '${argv[0].toLowerCase()}' command`);
    const at = deadlineFrom(e, unit, n);
    storeString(e, argv[1], argv[3], e.lookup(argv[1], ctx), at);
    e.emit(['SET', argv[1], argv[3], 'PXAT', String(at)]);
    return OK;
  };
}

const get: Handler = (e, argv, ctx) => {
  const ent = getString(e, argv[1], ctx);
  if (ent === 'wrongtype') return E.wrongType;
  return ent === null ? null : (ent.value as string);
};

const getdel: Handler = (e, argv, ctx) => {
  const ent = getString(e, argv[1], ctx);
  if (ent === 'wrongtype') return E.wrongType;
  if (ent === null) return null;
  e.delete(argv[1]);
  e.emit(['DEL', argv[1]]);
  return ent.value as string;
};

const mget: Handler = (e, argv, ctx) => {
  const out: Reply[] = [];
  for (let i = 1; i < argv.length; i++) {
    const ent = e.read(argv[i], ctx);
    out.push(ent !== undefined && ent.type === T_STRING ? (ent.value as string) : null);
  }
  return out;
};

const mset: Handler = (e, argv, ctx) => {
  if (argv.length % 2 === 0) return wrongArity('mset');
  for (let i = 1; i < argv.length; i += 2) storeString(e, argv[i], argv[i + 1], e.lookup(argv[i], ctx), 0);
  e.emit(argv.slice());
  return OK;
};

const append: Handler = (e, argv, ctx) => {
  const cur = e.write(argv[1], ctx);
  if (cur === undefined) {
    e.add(argv[1], new Entry(T_STRING, argv[2]));
    e.emit(['APPEND', argv[1], argv[2]]);
    return argv[2].length;
  }
  if (cur.type !== T_STRING) return E.wrongType;
  e.setStringValue(cur, (cur.value as string) + argv[2]);
  e.emit(['APPEND', argv[1], argv[2]]);
  return (cur.value as string).length;
};

const strlen: Handler = (e, argv, ctx) => {
  const ent = getString(e, argv[1], ctx);
  if (ent === 'wrongtype') return E.wrongType;
  return ent === null ? 0 : (ent.value as string).length;
};

function incrBy(e: Engine, key: string, delta: number | bigint, ctx: Ctx, argv: string[]): Reply {
  const cur = e.write(key, ctx);
  let base: number | bigint = 0;
  if (cur !== undefined) {
    if (cur.type !== T_STRING) return E.wrongType;
    const v = parseInt64(cur.value as string);
    if (v === null) return E.notInt;
    base = v;
  }
  const next = addInt64(base, delta);
  if (next === null) return E.overflow;
  const s = String(next);
  if (cur === undefined) e.add(key, new Entry(T_STRING, s));
  else e.setStringValue(cur, s); // keeps the TTL, like Redis
  e.emit(argv.slice());
  return next;
}

const incr: Handler = (e, argv, ctx) => incrBy(e, argv[1], 1, ctx, argv);
const decr: Handler = (e, argv, ctx) => incrBy(e, argv[1], -1, ctx, argv);
const incrby: Handler = (e, argv, ctx) => {
  const d = parseInt64(argv[2]);
  return d === null ? E.notInt : incrBy(e, argv[1], d, ctx, argv);
};
const decrby: Handler = (e, argv, ctx) => {
  const d = parseInt64(argv[2]);
  if (d === null) return E.notInt;
  if (d === INT64_MIN) return E.overflow;
  return incrBy(e, argv[1], typeof d === 'bigint' ? -d : -d, ctx, argv);
};

// --- Keys and expiry --------------------------------------------------------------------------

const del: Handler = (e, argv, ctx) => {
  const deleted: string[] = [];
  for (let i = 1; i < argv.length; i++) {
    if (e.lookup(argv[i], ctx) !== undefined) {
      e.delete(argv[i]);
      deleted.push(argv[i]);
    }
  }
  if (deleted.length > 0) e.emit(['DEL', ...deleted]);
  return deleted.length;
};

const exists: Handler = (e, argv, ctx) => {
  let n = 0;
  for (let i = 1; i < argv.length; i++) if (e.lookup(argv[i], ctx) !== undefined) n++;
  return n;
};

const type: Handler = (e, argv, ctx) => {
  const ent = e.lookup(argv[1], ctx);
  return new Simple(ent === undefined ? 'none' : TYPE_NAMES[ent.type]);
};

function expireGeneric(unitMs: number, absolute: boolean): Handler {
  return (e, argv, ctx) => {
    const key = argv[1];
    const n = parseNum(argv[2]);
    if (n === null) return E.notInt;
    let nx = false;
    let xx = false;
    let gt = false;
    let lt = false;
    for (let i = 3; i < argv.length; i++) {
      const o = argv[i].toUpperCase();
      if (o === 'NX') nx = true;
      else if (o === 'XX') xx = true;
      else if (o === 'GT') gt = true;
      else if (o === 'LT') lt = true;
      else return err(`ERR Unsupported option ${argv[i]}`);
    }
    if (nx && (xx || gt || lt)) return err('ERR NX and XX, GT or LT options at the same time are not compatible');
    if (gt && lt) return err('ERR GT and LT options at the same time are not compatible');
    const at = absolute ? n * unitMs : e.now + n * unitMs;
    if (Math.abs(at) > MAX_DEADLINE) return err(`ERR invalid expire time in '${argv[0].toLowerCase()}' command`);
    const ent = e.lookup(key, ctx);
    if (ent === undefined) return 0;
    const cur = ent.expireAt; // 0 = no TTL, which counts as infinite for GT/LT
    if (nx && cur !== 0) return 0;
    if (xx && cur === 0) return 0;
    if (gt && (cur === 0 || at <= cur)) return 0;
    if (lt && cur !== 0 && at >= cur) return 0;
    // A deadline in the past deletes the key, but only on a primary handling a client: replicas
    // and log replay must keep it (hidden) until the primary's DEL arrives (INV-3, INV-10).
    if (at <= e.now && ctx.origin === 'client') {
      e.delete(key);
      e.emit(['DEL', key]);
      return 1;
    }
    e.setExpire(key, ent, at);
    e.emit(['PEXPIREAT', key, String(at)]);
    return 1;
  };
}

function ttlGeneric(ms: boolean): Handler {
  return (e, argv, ctx) => {
    const ent = e.lookup(argv[1], ctx);
    if (ent === undefined) return -2;
    if (ent.expireAt === 0) return -1;
    const left = Math.max(0, ent.expireAt - e.now);
    return ms ? left : Math.floor((left + 500) / 1000);
  };
}

const persist: Handler = (e, argv, ctx) => {
  const ent = e.lookup(argv[1], ctx);
  if (ent === undefined || ent.expireAt === 0) return 0;
  e.setExpire(argv[1], ent, 0);
  e.emit(['PERSIST', argv[1]]);
  return 1;
};

const keys: Handler = (e, argv) => {
  const pattern = argv[1];
  const all = pattern === '*';
  const out: string[] = [];
  for (const [k, ent] of e.dict) {
    if (ent.expireAt !== 0 && ent.expireAt <= e.now) continue;
    if (all || globMatch(pattern, k)) out.push(k);
  }
  return out;
};

/**
 * SCAN walks the sampling array from the end towards index 0. The cursor is "how many slots are
 * still to visit". Removal moves the last element (already visited) into a lower slot, and new
 * keys are appended (also in the visited zone), so every key present for the whole scan is
 * returned at least once; some may repeat, as with Redis.
 */
const scan: Handler = (e, argv) => {
  const c = parseNum(argv[1]);
  if (c === null || c < 0) return err('ERR invalid cursor');
  let count = 10;
  let match: string | null = null;
  let typeFilter: string | null = null;
  for (let i = 2; i < argv.length; i++) {
    const o = argv[i].toUpperCase();
    if (o === 'COUNT' && i + 1 < argv.length) {
      const n = parseNum(argv[++i]);
      if (n === null) return E.notInt;
      if (n < 1) return E.syntax;
      count = n;
    } else if (o === 'MATCH' && i + 1 < argv.length) match = argv[++i];
    else if (o === 'TYPE' && i + 1 < argv.length) typeFilter = argv[++i].toLowerCase();
    else return E.syntax;
  }
  const arr = e.allKeys;
  let pos = c === 0 ? arr.length : Math.min(c, arr.length);
  const out: string[] = [];
  for (let visited = 0; visited < count && pos > 0; visited++) {
    pos--;
    const k = arr[pos];
    const ent = e.dict.get(k)!;
    if (ent.expireAt !== 0 && ent.expireAt <= e.now) continue;
    if (match !== null && !globMatch(match, k)) continue;
    if (typeFilter !== null && TYPE_NAMES[ent.type] !== typeFilter) continue;
    out.push(k);
  }
  return [String(pos), out];
};

const dbsize: Handler = (e) => e.dict.size;

const flushall: Handler = (e, argv) => {
  if (argv.length > 2 || (argv.length === 2 && !/^(a?sync)$/i.test(argv[1]))) return E.syntax;
  e.flushAll();
  e.emit(['FLUSHALL']);
  return OK;
};

// --- Lists ------------------------------------------------------------------------------------

function listForWrite(e: Engine, key: string, ctx: Ctx, create: boolean): Entry | null | 'wrongtype' {
  const ent = e.write(key, ctx);
  if (ent === undefined) {
    if (!create) return null;
    const fresh = new Entry(T_LIST, new Deque());
    e.add(key, fresh);
    return fresh;
  }
  return ent.type === T_LIST ? ent : 'wrongtype';
}

function push(left: boolean): Handler {
  return (e, argv, ctx) => {
    const existing = e.lookup(argv[1], ctx);
    if (existing !== undefined && existing.type !== T_LIST) return E.wrongType;
    const ent = listForWrite(e, argv[1], ctx, true) as Entry;
    const d = ent.value as Deque;
    let grow = 0;
    for (let i = 2; i < argv.length; i++) {
      if (left) d.pushFront(argv[i]);
      else d.pushBack(argv[i]);
      grow += MEM.listElem + argv[i].length;
    }
    e.adjust(ent, grow);
    e.emit(argv.slice());
    return d.length;
  };
}

function pop(left: boolean): Handler {
  return (e, argv, ctx) => {
    let count = -1;
    if (argv.length === 3) {
      const n = parseNum(argv[2]);
      if (n === null || n < 0) return err('ERR value is out of range, must be positive');
      count = n;
    } else if (argv.length > 3) return E.syntax;
    const ent = listForWrite(e, argv[1], ctx, false);
    if (ent === 'wrongtype') return E.wrongType;
    if (ent === null) return count >= 0 ? NIL_ARRAY : null;
    if (count === 0) return [];
    const d = ent.value as Deque;
    const n = count < 0 ? 1 : Math.min(count, d.length);
    const out: string[] = [];
    let shrink = 0;
    for (let i = 0; i < n; i++) {
      const v = (left ? d.popFront() : d.popBack()) as string;
      shrink += MEM.listElem + v.length;
      out.push(v);
    }
    e.adjust(ent, -shrink);
    if (d.length === 0) e.delete(argv[1]);
    e.emit(count < 0 ? [argv[0], argv[1]] : [argv[0], argv[1], String(n)]);
    return count < 0 ? out[0] : out;
  };
}

function readList(e: Engine, key: string, ctx: Ctx): Deque | null | 'wrongtype' {
  const ent = e.read(key, ctx);
  if (ent === undefined) return null;
  return ent.type === T_LIST ? (ent.value as Deque) : 'wrongtype';
}

const llen: Handler = (e, argv, ctx) => {
  const d = readList(e, argv[1], ctx);
  if (d === 'wrongtype') return E.wrongType;
  return d === null ? 0 : d.length;
};

function normRange(start: number, end: number, len: number): [number, number] | null {
  if (start < 0) start += len;
  if (end < 0) end += len;
  if (start < 0) start = 0;
  if (start > end || start >= len) return null;
  if (end >= len) end = len - 1;
  return [start, end];
}

const lrange: Handler = (e, argv, ctx) => {
  const s = parseNum(argv[2]);
  const t = parseNum(argv[3]);
  if (s === null || t === null) return E.notInt;
  const d = readList(e, argv[1], ctx);
  if (d === 'wrongtype') return E.wrongType;
  if (d === null) return [];
  const r = normRange(s, t, d.length);
  return r === null ? [] : d.slice(r[0], r[1] + 1);
};

const lindex: Handler = (e, argv, ctx) => {
  let i = parseNum(argv[2]);
  if (i === null) return E.notInt;
  const d = readList(e, argv[1], ctx);
  if (d === 'wrongtype') return E.wrongType;
  if (d === null) return null;
  if (i < 0) i += d.length;
  return i < 0 || i >= d.length ? null : d.get(i);
};

const lset: Handler = (e, argv, ctx) => {
  let i = parseNum(argv[2]);
  if (i === null) return E.notInt;
  const ent = listForWrite(e, argv[1], ctx, false);
  if (ent === 'wrongtype') return E.wrongType;
  if (ent === null) return E.noKey;
  const d = ent.value as Deque;
  if (i < 0) i += d.length;
  if (i < 0 || i >= d.length) return E.outOfRange;
  e.adjust(ent, argv[3].length - d.get(i).length);
  d.set(i, argv[3]);
  e.emit(['LSET', argv[1], String(i), argv[3]]);
  return OK;
};

const ltrim: Handler = (e, argv, ctx) => {
  const s = parseNum(argv[2]);
  const t = parseNum(argv[3]);
  if (s === null || t === null) return E.notInt;
  const ent = listForWrite(e, argv[1], ctx, false);
  if (ent === 'wrongtype') return E.wrongType;
  if (ent === null) return OK;
  const d = ent.value as Deque;
  const r = normRange(s, t, d.length);
  const kept = r === null ? [] : d.slice(r[0], r[1] + 1);
  if (kept.length === 0) e.delete(argv[1]);
  else {
    const oldSize = valueSize(ent);
    ent.value = Deque.from(kept);
    e.adjust(ent, valueSize(ent) - oldSize);
  }
  e.emit(argv.slice());
  return OK;
};

// --- Hashes -----------------------------------------------------------------------------------

function hashForWrite(e: Engine, key: string, ctx: Ctx, create: boolean): Entry | null | 'wrongtype' {
  const ent = e.write(key, ctx);
  if (ent === undefined) {
    if (!create) return null;
    const fresh = new Entry(T_HASH, new Map<string, string>());
    e.add(key, fresh);
    return fresh;
  }
  return ent.type === T_HASH ? ent : 'wrongtype';
}

function readHash(e: Engine, key: string, ctx: Ctx): Map<string, string> | null | 'wrongtype' {
  const ent = e.read(key, ctx);
  if (ent === undefined) return null;
  return ent.type === T_HASH ? (ent.value as Map<string, string>) : 'wrongtype';
}

const hset: Handler = (e, argv, ctx) => {
  if (argv.length % 2 !== 0) return wrongArity(argv[0]);
  const existing = e.lookup(argv[1], ctx);
  if (existing !== undefined && existing.type !== T_HASH) return E.wrongType;
  const ent = hashForWrite(e, argv[1], ctx, true) as Entry;
  const h = ent.value as Map<string, string>;
  let added = 0;
  let grow = 0;
  for (let i = 2; i < argv.length; i += 2) {
    const f = argv[i];
    const v = argv[i + 1];
    const old = h.get(f);
    if (old === undefined) {
      added++;
      grow += MEM.hashField + f.length + v.length;
    } else grow += v.length - old.length;
    h.set(f, v);
  }
  e.adjust(ent, grow);
  e.emit(['HSET', ...argv.slice(1)]);
  return argv[0].toLowerCase() === 'hmset' ? OK : added;
};

const hsetnx: Handler = (e, argv, ctx) => {
  const existing = e.lookup(argv[1], ctx);
  if (existing !== undefined && existing.type !== T_HASH) return E.wrongType;
  if (existing !== undefined && (existing.value as Map<string, string>).has(argv[2])) return 0;
  const ent = hashForWrite(e, argv[1], ctx, true) as Entry;
  (ent.value as Map<string, string>).set(argv[2], argv[3]);
  e.adjust(ent, MEM.hashField + argv[2].length + argv[3].length);
  e.emit(['HSET', argv[1], argv[2], argv[3]]);
  return 1;
};

const hget: Handler = (e, argv, ctx) => {
  const h = readHash(e, argv[1], ctx);
  if (h === 'wrongtype') return E.wrongType;
  return h === null ? null : (h.get(argv[2]) ?? null);
};

const hmget: Handler = (e, argv, ctx) => {
  const h = readHash(e, argv[1], ctx);
  if (h === 'wrongtype') return E.wrongType;
  const out: Reply[] = [];
  for (let i = 2; i < argv.length; i++) out.push(h === null ? null : (h.get(argv[i]) ?? null));
  return out;
};

const hdel: Handler = (e, argv, ctx) => {
  const ent = hashForWrite(e, argv[1], ctx, false);
  if (ent === 'wrongtype') return E.wrongType;
  if (ent === null) return 0;
  const h = ent.value as Map<string, string>;
  const removed: string[] = [];
  let shrink = 0;
  for (let i = 2; i < argv.length; i++) {
    const old = h.get(argv[i]);
    if (old !== undefined) {
      h.delete(argv[i]);
      removed.push(argv[i]);
      shrink += MEM.hashField + argv[i].length + old.length;
    }
  }
  e.adjust(ent, -shrink);
  if (h.size === 0) e.delete(argv[1]);
  if (removed.length > 0) e.emit(['HDEL', argv[1], ...removed]);
  return removed.length;
};

const hgetall: Handler = (e, argv, ctx) => {
  const h = readHash(e, argv[1], ctx);
  if (h === 'wrongtype') return E.wrongType;
  const out: string[] = [];
  if (h !== null) for (const [f, v] of h) out.push(f, v);
  return out;
};

function hashView(pick: 'keys' | 'vals' | 'len'): Handler {
  return (e, argv, ctx) => {
    const h = readHash(e, argv[1], ctx);
    if (h === 'wrongtype') return E.wrongType;
    if (pick === 'len') return h === null ? 0 : h.size;
    if (h === null) return [];
    return pick === 'keys' ? [...h.keys()] : [...h.values()];
  };
}

const hexists: Handler = (e, argv, ctx) => {
  const h = readHash(e, argv[1], ctx);
  if (h === 'wrongtype') return E.wrongType;
  return h !== null && h.has(argv[2]) ? 1 : 0;
};

const hincrby: Handler = (e, argv, ctx) => {
  const d = parseInt64(argv[3]);
  if (d === null) return E.notInt;
  const existing = e.lookup(argv[1], ctx);
  if (existing !== undefined && existing.type !== T_HASH) return E.wrongType;
  const h0 = existing?.value as Map<string, string> | undefined;
  let base: number | bigint = 0;
  const old = h0?.get(argv[2]);
  if (old !== undefined) {
    const v = parseInt64(old);
    if (v === null) return E.hashNotInt;
    base = v;
  }
  const next = addInt64(base, d);
  if (next === null) return E.overflow;
  const ent = hashForWrite(e, argv[1], ctx, true) as Entry;
  const s = String(next);
  (ent.value as Map<string, string>).set(argv[2], s);
  e.adjust(ent, old === undefined ? MEM.hashField + argv[2].length + s.length : s.length - old.length);
  e.emit(argv.slice());
  return next;
};

// --- Introspection ------------------------------------------------------------------------

const object: Handler = (e, argv, ctx) => {
  const sub = argv[1].toUpperCase();
  if (sub === 'HELP') return ['OBJECT ENCODING <key>', 'OBJECT FREQ <key>', 'OBJECT IDLETIME <key>', 'OBJECT REFCOUNT <key>'];
  if (argv.length !== 3) return wrongArity('object|' + sub.toLowerCase());
  const ent = e.lookup(argv[2], ctx);
  if (ent === undefined) return null;
  switch (sub) {
    case 'ENCODING':
      if (ent.type === T_STRING) {
        const v = ent.value as string;
        return parseInt64(v) !== null ? 'int' : v.length <= 44 ? 'embstr' : 'raw';
      }
      return ent.type === T_LIST ? 'quicklist' : 'hashtable';
    case 'IDLETIME':
      if (e.opts.policy.endsWith('lfu')) {
        return err('ERR An LFU maxmemory policy is selected, idle time not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.');
      }
      return Math.floor((e.now - ent.atime) / 1000);
    case 'FREQ':
      if (!e.opts.policy.endsWith('lfu')) {
        return err('ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between policies at runtime LRU and LFU data will take some time to adjust.');
      }
      return e.lfuDecayed(ent, Math.floor(e.now / 60000));
    case 'REFCOUNT':
      return 1;
    default:
      return err(`ERR unknown subcommand '${argv[1]}'. Try OBJECT HELP.`);
  }
};

const memory: Handler = (e, argv, ctx) => {
  const sub = argv[1].toUpperCase();
  if (sub === 'USAGE' && argv.length >= 3) {
    const ent = e.lookup(argv[2], ctx);
    return ent === undefined ? null : ent.size;
  }
  return err(`ERR unknown subcommand '${argv[1]}'. Try MEMORY USAGE.`);
};

const ping: Handler = (_e, argv) => (argv.length > 1 ? argv[1] : PONG);
const echo: Handler = (_e, argv) => argv[1];
const select: Handler = (_e, argv) => (argv[1] === '0' ? OK : err('ERR DB index is out of range'));
const time: Handler = (e) => {
  const us = Math.floor((e.clock.now() * 1000) % 1_000_000);
  return [String(Math.floor(e.clock.now() / 1000)), String(us)];
};

const DATA_COMMANDS: Command[] = [
  // strings
  cmd('get', 2, RF, get),
  cmd('set', -3, WD, set),
  cmd('setnx', 3, WD | F.FAST, setnx),
  cmd('setex', 4, WD, setexLike('EX')),
  cmd('psetex', 4, WD, setexLike('PX')),
  cmd('getdel', 2, W | F.FAST, getdel),
  cmd('mget', -2, RF, mget, 1, -1),
  cmd('mset', -3, WD, mset, 1, -1, 2),
  cmd('append', 3, WD, append),
  cmd('strlen', 2, RF, strlen),
  cmd('incr', 2, WD | F.FAST, incr),
  cmd('decr', 2, WD | F.FAST, decr),
  cmd('incrby', 3, WD | F.FAST, incrby),
  cmd('decrby', 3, WD | F.FAST, decrby),
  // keys and expiry
  cmd('del', -2, W, del, 1, -1),
  cmd('unlink', -2, W | F.FAST, del, 1, -1),
  cmd('exists', -2, RF, exists, 1, -1),
  cmd('type', 2, RF, type),
  cmd('expire', -3, W | F.FAST, expireGeneric(1000, false)),
  cmd('pexpire', -3, W | F.FAST, expireGeneric(1, false)),
  cmd('expireat', -3, W | F.FAST, expireGeneric(1000, true)),
  cmd('pexpireat', -3, W | F.FAST, expireGeneric(1, true)),
  cmd('ttl', 2, RF, ttlGeneric(false)),
  cmd('pttl', 2, RF, ttlGeneric(true)),
  cmd('persist', 2, W | F.FAST, persist),
  cmd('keys', 2, R, keys, 0, 0, 0),
  cmd('scan', -2, R, scan, 0, 0, 0),
  cmd('dbsize', 1, RF, dbsize, 0, 0, 0),
  cmd('flushall', -1, W, flushall, 0, 0, 0),
  cmd('flushdb', -1, W, flushall, 0, 0, 0),
  // lists
  cmd('lpush', -3, WD | F.FAST, push(true)),
  cmd('rpush', -3, WD | F.FAST, push(false)),
  cmd('lpop', -2, W | F.FAST, pop(true)),
  cmd('rpop', -2, W | F.FAST, pop(false)),
  cmd('llen', 2, RF, llen),
  cmd('lrange', 4, R, lrange),
  cmd('lindex', 3, R, lindex),
  cmd('lset', 4, WD, lset),
  cmd('ltrim', 4, W, ltrim),
  // hashes
  cmd('hset', -4, WD | F.FAST, hset),
  cmd('hmset', -4, WD | F.FAST, hset),
  cmd('hsetnx', 4, WD | F.FAST, hsetnx),
  cmd('hget', 3, RF, hget),
  cmd('hmget', -3, RF, hmget),
  cmd('hdel', -3, W | F.FAST, hdel),
  cmd('hgetall', 2, R, hgetall),
  cmd('hkeys', 2, R, hashView('keys')),
  cmd('hvals', 2, R, hashView('vals')),
  cmd('hlen', 2, RF, hashView('len')),
  cmd('hexists', 3, RF, hexists),
  cmd('hincrby', 4, WD | F.FAST, hincrby),
  // introspection and connection basics
  cmd('object', -2, R, object, 2, 2),
  cmd('memory', -2, R, memory, 0, 0, 0),
  cmd('ping', -1, F.FAST | F.LOADING_OK, ping, 0, 0, 0),
  cmd('echo', 2, F.FAST | F.LOADING_OK, echo, 0, 0, 0),
  cmd('select', 2, F.FAST | F.LOADING_OK, select, 0, 0, 0),
  cmd('time', 1, F.FAST | F.LOADING_OK, time, 0, 0, 0),
];

/** Engine with all data commands registered. */
export function createEngine(...args: ConstructorParameters<typeof Engine>): Engine {
  const e = new Engine(...args);
  registerDataCommands(e);
  return e;
}
