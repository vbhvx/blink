// The Blink engine: keyspace, expiry, memory accounting, eviction and copy-on-write snapshots.
//
// Pure TypeScript with no Node imports, so the browser playground runs this exact code.
// Commands are registered in commands.ts; the server adds connection-level commands on top.
//
// Every command runs to completion before the next starts (one thread), which is the whole
// atomicity story (INV-2). Writes produce *effects*: the commands that are logged and replicated.
// Effects are deterministic: relative TTLs become absolute deadlines, and deletions caused by
// expiry or eviction become explicit DELs (INV-4, INV-7).

import { Deque } from './deque.ts';
import { encodeCommand, E, err, wrongArity, type Reply } from './reply.ts';

export const T_STRING = 0;
export const T_LIST = 1;
export const T_HASH = 2;
export type TypeTag = typeof T_STRING | typeof T_LIST | typeof T_HASH;
export const TYPE_NAMES = ['string', 'list', 'hash'] as const;

export type Origin = 'client' | 'replication' | 'loading';

export interface ClientInfo {
  id: number;
  name: string;
}

export interface Ctx {
  origin: Origin;
  client?: ClientInfo;
}

export const CLIENT_CTX: Ctx = { origin: 'client' };
export const LOADING_CTX: Ctx = { origin: 'loading' };
export const REPLICATION_CTX: Ctx = { origin: 'replication' };

/** Command flags. */
export const F = {
  WRITE: 1,
  DENYOOM: 2,
  ADMIN: 4,
  FAST: 8,
  /** Allowed while a replica is loading a full sync. */
  LOADING_OK: 16,
  /** Read-only command (for COMMAND output). */
  READONLY: 32,
} as const;

export type Handler = (e: Engine, argv: string[], ctx: Ctx) => Reply | Promise<Reply>;

export interface Command {
  name: string;
  /** Redis convention: n > 0 means exactly n args (including the name); n < 0 means at least -n. */
  arity: number;
  flags: number;
  firstKey: number;
  lastKey: number;
  step: number;
  fn: Handler;
}

export type Policy =
  | 'noeviction'
  | 'allkeys-lru'
  | 'volatile-lru'
  | 'allkeys-lfu'
  | 'volatile-lfu'
  | 'allkeys-random'
  | 'volatile-random'
  | 'volatile-ttl';

export const POLICIES: readonly Policy[] = [
  'noeviction',
  'allkeys-lru',
  'volatile-lru',
  'allkeys-lfu',
  'volatile-lfu',
  'allkeys-random',
  'volatile-random',
  'volatile-ttl',
];

export interface EngineOptions {
  maxmemory: number;
  policy: Policy;
  /** Keys sampled per eviction round (Redis maxmemory-samples). */
  samples: number;
  lfuLogFactor: number;
  /** Minutes of idleness per one-step LFU counter decay; 0 = never decay. */
  lfuDecayTime: number;
  /** Keys sampled per active-expiry round (Redis ACTIVE_EXPIRE_CYCLE_KEYS_PER_LOOP). */
  expireSamples: number;
}

export const DEFAULT_ENGINE_OPTIONS: EngineOptions = {
  maxmemory: 0,
  policy: 'noeviction',
  samples: 5,
  lfuLogFactor: 10,
  lfuDecayTime: 1,
  expireSamples: 20,
};

export interface Clock {
  /** Wall-clock milliseconds since the epoch (for TTLs). */
  now(): number;
  /** Monotonic milliseconds, fractional allowed (for time budgets). */
  mono(): number;
}

export const systemClock: Clock = {
  now: () => Date.now(),
  mono: () => performance.now(),
};

/**
 * Estimated bytes per structure. These are calibrated against V8 heap growth by
 * bench/memory-calibration.ts; the README publishes the measured ratio. They are an estimate,
 * not allocator truth: JavaScript exposes no per-object allocation size.
 */
export const MEM = {
  // Calibrated on Node 26 / V8 by bench/memory.ts (see bench/results/memory.md). V8 boxes large
  // doubles such as atime and expireAt into heap numbers, which is most of the per-key overhead.
  entry: 150, // Map slot + Entry object (+ boxed numbers) + slot in the sampling array
  str: 16, // V8 one-byte string header
  list: 80, // Deque object + backing array header
  listElem: 24, // string header + array slot
  hash: 96, // Map object
  hashField: 48, // Map slot + two string headers
  ttl: 40, // slot in the volatile sampling array + boxed deadline
} as const;

export class Entry {
  type: TypeTag;
  value: string | Deque | Map<string, string>;
  /** Absolute deadline in ms since the epoch; 0 = no TTL. */
  expireAt = 0;
  /** Logical access sequence for LRU ordering. */
  aseq = 0;
  /** Wall time of last access (OBJECT IDLETIME). */
  atime = 0;
  /** 8-bit logarithmic access counter (LFU). */
  lfu = LFU_INIT;
  /** Minutes clock when lfu was last decayed. */
  lfuMin = 0;
  /** Estimated bytes, including the key. */
  size = 0;
  /** Index in Engine.allKeys. */
  slot = -1;
  /** Index in Engine.volatileKeys, or -1. */
  vslot = -1;

  constructor(type: TypeTag, value: string | Deque | Map<string, string>) {
    this.type = type;
    this.value = value;
  }
}

const LFU_INIT = 5;
const EVPOOL_SIZE = 16;

export interface Stats {
  commands: number;
  hits: number;
  misses: number;
  expiredKeys: number;
  expiredByActive: number;
  evictedKeys: number;
  activeCycles: number;
  oomRejections: number;
}

export interface Snapshotter {
  beforeWrite(key: string): void;
}

export class Engine {
  readonly dict = new Map<string, Entry>();
  /** All keys, for O(1) random sampling (swap-remove). */
  readonly allKeys: string[] = [];
  /** Keys with a TTL, for O(1) random sampling. */
  readonly volatileKeys: string[] = [];
  readonly commands = new Map<string, Command>();
  readonly opts: EngineOptions;
  readonly clock: Clock;
  rng: () => number;

  usedMemory = 0;
  /** Cached time for the command being executed (one consistent "now" per command). */
  now = 0;
  isReplica = false;
  /** True while a replica loads a full sync; client commands get -LOADING. */
  loading = false;
  stats: Stats = freshStats();

  /** Receives each effect (argv). The server encodes it for the log and the replication stream. */
  onEffect: (argv: string[]) => void = () => {};
  private emitting = true;
  private opSeq = 0;
  private pool: { key: string; score: number; aseq: number }[] = [];
  readonly snapshots = new Set<Snapshotter>();

  constructor(opts: Partial<EngineOptions> = {}, clock: Clock = systemClock, rng: () => number = Math.random) {
    this.opts = { ...DEFAULT_ENGINE_OPTIONS, ...opts };
    this.clock = clock;
    this.rng = rng;
    this.now = clock.now();
  }

  register(cmd: Command): void {
    this.commands.set(cmd.name, cmd);
  }

  // --- Dispatch -------------------------------------------------------------------------------

  dispatch(argv: string[], ctx: Ctx): Reply | Promise<Reply> {
    if (argv.length === 0) return err('ERR empty command');
    const name = argv[0].toLowerCase();
    const cmd = this.commands.get(name);
    if (!cmd) {
      const args = argv
        .slice(1, 6)
        .map((a) => `'${a.slice(0, 64)}'`)
        .join(' ');
      return err(`ERR unknown command '${argv[0].slice(0, 64)}', with args beginning with: ${args}`);
    }
    if ((cmd.arity > 0 && argv.length !== cmd.arity) || argv.length < -cmd.arity) return wrongArity(cmd.name);

    this.now = this.clock.now();
    const prevEmit = this.emitting;
    this.emitting = ctx.origin !== 'loading';
    try {
      if (ctx.origin === 'client') {
        if (this.loading && !(cmd.flags & F.LOADING_OK)) return E.loading;
        if (this.isReplica && cmd.flags & F.WRITE) return E.readonly;
        // Replicas ignore maxmemory: the primary's DELs keep them in bounds (like Redis's
        // replica-ignore-maxmemory yes). Evicting independently would make them diverge.
        if (this.opts.maxmemory > 0 && !this.isReplica) {
          const ok = this.evictIfNeeded();
          if (!ok && cmd.flags & F.DENYOOM) {
            this.stats.oomRejections++;
            return E.oom;
          }
        }
      }
      this.stats.commands++;
      const reply = cmd.fn(this, argv, ctx);
      // Restore the bound straight after a write, so used_memory <= maxmemory holds whenever no
      // command is running (INV-5). Redis only evicts before the next command.
      if (ctx.origin === 'client' && this.opts.maxmemory > 0 && !this.isReplica && cmd.flags & F.WRITE) {
        this.evictIfNeeded();
      }
      return reply;
    } finally {
      this.emitting = prevEmit;
    }
  }

  emit(argv: string[]): void {
    if (this.emitting) this.onEffect(argv);
  }

  // --- Keyspace primitives (every mutation goes through these) --------------------------------

  /** Call before mutating or deleting `key`, so an in-progress snapshot can copy it first. */
  willWrite(key: string): void {
    if (this.snapshots.size > 0) for (const s of this.snapshots) s.beforeWrite(key);
  }

  /**
   * Find a key, applying lazy expiry (INV-3). Client lookups never see an expired key. On a
   * primary the key is deleted and a DEL is propagated; on a replica it is hidden but kept, and
   * the primary's DEL removes it. Replication and loading see keys as they are.
   */
  lookup(key: string, ctx: Ctx): Entry | undefined {
    const e = this.dict.get(key);
    if (e === undefined) return undefined;
    if (ctx.origin === 'client' && e.expireAt !== 0 && e.expireAt <= this.now) {
      if (!this.isReplica) this.deleteExpired(key);
      return undefined;
    }
    return e;
  }

  /** Lookup for reading: records a hit or miss and updates LRU/LFU. */
  read(key: string, ctx: Ctx): Entry | undefined {
    const e = this.lookup(key, ctx);
    if (e === undefined) {
      this.stats.misses++;
      return undefined;
    }
    this.stats.hits++;
    this.touch(e);
    return e;
  }

  /** Lookup for writing: snapshots copy the key first, then the caller may mutate it. */
  write(key: string, ctx: Ctx): Entry | undefined {
    const e = this.lookup(key, ctx);
    if (e === undefined) return undefined;
    this.willWrite(key);
    this.touch(e);
    return e;
  }

  touch(e: Entry): void {
    e.aseq = ++this.opSeq;
    e.atime = this.now;
    if (this.opts.policy.endsWith('lfu')) {
      const minutes = Math.floor(this.now / 60000);
      e.lfu = lfuIncr(this.lfuDecayed(e, minutes), this.opts.lfuLogFactor, this.rng);
      e.lfuMin = minutes;
    }
  }

  /** Add a new key (the caller has checked it does not exist). */
  add(key: string, e: Entry, expireAt = 0): void {
    this.willWrite(key);
    e.size = MEM.entry + key.length + valueSize(e);
    e.slot = this.allKeys.length;
    this.allKeys.push(key);
    this.dict.set(key, e);
    this.usedMemory += e.size;
    e.aseq = ++this.opSeq;
    e.atime = this.now;
    e.lfu = LFU_INIT;
    e.lfuMin = Math.floor(this.now / 60000);
    if (expireAt) this.setExpire(key, e, expireAt);
  }

  delete(key: string): boolean {
    const e = this.dict.get(key);
    if (e === undefined) return false;
    this.willWrite(key);
    swapRemove(this.allKeys, e.slot, this.dict, false);
    if (e.vslot >= 0) swapRemove(this.volatileKeys, e.vslot, this.dict, true);
    this.dict.delete(key);
    this.usedMemory -= e.size;
    return true;
  }

  /** Set (at > 0) or clear (at = 0) a key's deadline. */
  setExpire(key: string, e: Entry, at: number): void {
    this.willWrite(key);
    if (at !== 0 && e.vslot < 0) {
      e.vslot = this.volatileKeys.length;
      this.volatileKeys.push(key);
      this.adjust(e, MEM.ttl);
    } else if (at === 0 && e.vslot >= 0) {
      swapRemove(this.volatileKeys, e.vslot, this.dict, true);
      e.vslot = -1;
      this.adjust(e, -MEM.ttl);
    }
    e.expireAt = at;
  }

  /** Change an entry's accounted size by delta bytes. */
  adjust(e: Entry, delta: number): void {
    e.size += delta;
    this.usedMemory += delta;
  }

  /** Replace a string value in place, keeping TTL and access stats. */
  setStringValue(e: Entry, v: string): void {
    const old = e.value as string;
    e.value = v;
    this.adjust(e, v.length - old.length);
  }

  flushAll(): void {
    // A snapshot in progress must capture everything before it disappears.
    if (this.snapshots.size > 0) for (const key of this.dict.keys()) this.willWrite(key);
    this.dict.clear();
    this.allKeys.length = 0;
    this.volatileKeys.length = 0;
    this.usedMemory = 0;
    this.pool = [];
  }

  private deleteExpired(key: string): void {
    this.delete(key);
    this.stats.expiredKeys++;
    this.emit(['DEL', key]);
  }

  // --- Active expiry ----------------------------------------------------------------------------

  /**
   * Sample keys with a TTL and delete expired ones. Repeats while more than 25% of a sample was
   * expired and the time budget allows (Redis's adaptive cycle). Replicas never run it.
   * Returns the number of keys deleted.
   */
  activeExpireCycle(budgetMs: number): number {
    if (this.isReplica || this.loading) return 0;
    const start = this.clock.mono();
    this.now = this.clock.now();
    this.stats.activeCycles++;
    let total = 0;
    for (let round = 0; ; round++) {
      const n = this.volatileKeys.length;
      if (n === 0) break;
      const sample = Math.min(this.opts.expireSamples, n);
      let expired = 0;
      for (let i = 0; i < sample; i++) {
        const key = this.volatileKeys[Math.floor(this.rng() * this.volatileKeys.length)];
        if (key === undefined) break;
        const e = this.dict.get(key)!;
        if (e.expireAt <= this.now) {
          this.deleteExpired(key);
          this.stats.expiredByActive++;
          expired++;
        }
      }
      total += expired;
      if (expired * 4 <= sample) break; // 25% or fewer expired: stop
      if ((round & 15) === 15 && this.clock.mono() - start > budgetMs) break;
    }
    return total;
  }

  // --- Eviction ---------------------------------------------------------------------------------

  /** Evict until used memory is within maxmemory. Returns false if that was impossible. */
  evictIfNeeded(): boolean {
    const max = this.opts.maxmemory;
    if (max <= 0 || this.usedMemory <= max) return true;
    if (this.opts.policy === 'noeviction') return false;
    while (this.usedMemory > max) {
      const victim = this.pickVictim();
      if (victim === undefined) return false;
      this.delete(victim);
      this.stats.evictedKeys++;
      this.emit(['DEL', victim]);
    }
    return true;
  }

  /**
   * Approximated LRU/LFU/TTL (Redis's algorithm): sample `samples` random keys, merge them into a
   * pool of the 16 best candidates seen so far, and evict the best one still present.
   */
  pickVictim(): string | undefined {
    const policy = this.opts.policy;
    const volatile = policy.startsWith('volatile');
    const src = volatile ? this.volatileKeys : this.allKeys;
    if (src.length === 0) return undefined;
    if (policy.endsWith('random')) return src[Math.floor(this.rng() * src.length)];

    const minutes = Math.floor(this.now / 60000);
    for (let attempt = 0; attempt < 4; attempt++) {
      const samples = Math.min(this.opts.samples, src.length);
      for (let i = 0; i < samples; i++) {
        const key = src[Math.floor(this.rng() * src.length)];
        const e = this.dict.get(key)!;
        this.poolInsert(key, this.score(e, minutes), e.aseq);
      }
      while (this.pool.length > 0) {
        const c = this.pool.pop()!;
        const e = this.dict.get(c.key);
        // Skip candidates that were deleted, lost their TTL, or were accessed after they were
        // sampled: their score is stale. (My first version kept stale scores; see README.)
        if (e !== undefined && e.aseq === c.aseq && (!volatile || e.vslot >= 0)) return c.key;
      }
    }
    return undefined;
  }

  /** Higher score = better eviction candidate. */
  score(e: Entry, minutes: number): number {
    switch (this.opts.policy) {
      case 'allkeys-lru':
      case 'volatile-lru':
        return this.opSeq - e.aseq;
      case 'allkeys-lfu':
      case 'volatile-lfu':
        return 255 - this.lfuDecayed(e, minutes);
      case 'volatile-ttl':
        return Number.MAX_SAFE_INTEGER - e.expireAt;
      default:
        return 0;
    }
  }

  private poolInsert(key: string, score: number, aseq: number): void {
    const pool = this.pool; // ascending by score; best candidate last
    for (let i = 0; i < pool.length; i++) {
      if (pool[i].key === key) {
        pool.splice(i, 1);
        break;
      }
    }
    if (pool.length >= EVPOOL_SIZE && score <= pool[0].score) return;
    let i = 0;
    while (i < pool.length && pool[i].score < score) i++;
    pool.splice(i, 0, { key, score, aseq });
    if (pool.length > EVPOOL_SIZE) pool.shift();
  }

  lfuDecayed(e: Entry, minutes: number): number {
    const decay = this.opts.lfuDecayTime;
    if (decay <= 0) return e.lfu;
    const periods = Math.floor((minutes - e.lfuMin) / decay);
    return periods >= e.lfu ? 0 : e.lfu - periods;
  }

  // --- Introspection ------------------------------------------------------------------------

  /**
   * Order-independent digest of the dataset (keys, types, values and deadlines). Two engines with
   * the same digest hold the same data. Used to prove replica convergence and replay determinism.
   */
  digest(): string {
    let a = 0;
    let b = 0;
    for (const [key, e] of this.dict) {
      const [h1, h2] = entryHash(key, e);
      a = (a + h1) >>> 0;
      b = (b + h2) >>> 0;
    }
    return hex8(a) + hex8(b) + hex8(this.dict.size);
  }

  keysWithTtl(): number {
    return this.volatileKeys.length;
  }
}

function freshStats(): Stats {
  return {
    commands: 0,
    hits: 0,
    misses: 0,
    expiredKeys: 0,
    expiredByActive: 0,
    evictedKeys: 0,
    activeCycles: 0,
    oomRejections: 0,
  };
}

/** Remove arr[i] by moving the last element into its place, and fix that element's slot. */
function swapRemove(arr: string[], i: number, dict: Map<string, Entry>, volatile: boolean): void {
  const last = arr.pop()!;
  if (i < arr.length) {
    arr[i] = last;
    const moved = dict.get(last)!;
    if (volatile) moved.vslot = i;
    else moved.slot = i;
  }
}

export function valueSize(e: Entry): number {
  switch (e.type) {
    case T_STRING:
      return MEM.str + (e.value as string).length;
    case T_LIST: {
      const d = e.value as Deque;
      let n = MEM.list;
      for (let i = 0; i < d.length; i++) n += MEM.listElem + d.get(i).length;
      return n;
    }
    default: {
      let n = MEM.hash;
      for (const [f, v] of e.value as Map<string, string>) n += MEM.hashField + f.length + v.length;
      return n;
    }
  }
}

/** Morris-style logarithmic counter increment (Redis's LFULogIncr). */
export function lfuIncr(counter: number, factor: number, rng: () => number): number {
  if (counter >= 255) return 255;
  const base = Math.max(0, counter - LFU_INIT);
  const p = 1 / (base * factor + 1);
  return rng() < p ? counter + 1 : counter;
}

// --- Hashing for digests ----------------------------------------------------------------------

function fnv(s: string, h: number): number {
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

function mix(h: number): number {
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

function entryHash(key: string, e: Entry): [number, number] {
  let s1 = fnv(key, 0x811c9dc5);
  let s2 = fnv(key, 0x9747b28c);
  const tail = '\0' + e.type + '\0' + e.expireAt + '\0';
  s1 = fnv(tail, s1);
  s2 = fnv(tail, s2);
  if (e.type === T_STRING) {
    s1 = fnv(e.value as string, s1);
    s2 = fnv(e.value as string, s2);
  } else if (e.type === T_LIST) {
    const d = e.value as Deque;
    for (let i = 0; i < d.length; i++) {
      const v = d.get(i) + '\0' + d.get(i).length;
      s1 = fnv(v, s1);
      s2 = fnv(v, s2);
    }
  } else {
    // Field order in a Map is insertion order, which can differ between copies: sum per field.
    let a = 0;
    let b = 0;
    for (const [f, v] of e.value as Map<string, string>) {
      const fv = f + '\0' + f.length + '\0' + v;
      a = (a + mix(fnv(fv, 0x811c9dc5))) >>> 0;
      b = (b + mix(fnv(fv, 0x9747b28c))) >>> 0;
    }
    s1 = fnv(String(a), s1);
    s2 = fnv(String(b), s2);
  }
  return [mix(s1), mix(s2)];
}

function hex8(n: number): string {
  return (n >>> 0).toString(16).padStart(8, '0');
}

// --- Serialisation (snapshots, rewrite base files, full sync) ------------------------------

const CHUNK = 128;

/** Serialise one key as RESP commands that recreate it, with an absolute deadline (INV-4). */
export function serializeEntry(key: string, e: Entry): string {
  let out = '';
  if (e.type === T_STRING) {
    return encodeCommand(e.expireAt ? ['SET', key, e.value as string, 'PXAT', String(e.expireAt)] : ['SET', key, e.value as string]);
  }
  if (e.type === T_LIST) {
    const d = e.value as Deque;
    for (let i = 0; i < d.length; i += CHUNK) out += encodeCommand(['RPUSH', key, ...d.slice(i, Math.min(d.length, i + CHUNK))]);
  } else {
    let args: string[] = ['HSET', key];
    for (const [f, v] of e.value as Map<string, string>) {
      args.push(f, v);
      if (args.length >= 2 + CHUNK * 2) {
        out += encodeCommand(args);
        args = ['HSET', key];
      }
    }
    if (args.length > 2) out += encodeCommand(args);
  }
  if (e.expireAt) out += encodeCommand(['PEXPIREAT', key, String(e.expireAt)]);
  return out;
}

/**
 * A point-in-time snapshot taken without fork(): the keyspace is walked a few keys at a time
 * across event-loop turns, and any key about to change that has not been written yet is
 * serialised first (key-level copy-on-write). Keys created after the start are skipped.
 */
export class Snapshot implements Snapshotter {
  private readonly engine: Engine;
  private readonly done = new Set<string>();
  private readonly it: Iterator<string>;
  private out: string[] = [];
  private outBytes = 0;
  finished = false;
  keys = 0;

  constructor(engine: Engine) {
    this.engine = engine;
    this.it = engine.dict.keys();
    engine.snapshots.add(this);
  }

  beforeWrite(key: string): void {
    if (this.finished || this.done.has(key)) return;
    this.done.add(key);
    const e = this.engine.dict.get(key);
    if (e !== undefined) this.push(serializeEntry(key, e));
  }

  private push(s: string): void {
    this.out.push(s);
    this.outBytes += s.length;
    this.keys++;
  }

  /** Serialise up to maxKeys more keys. Returns true when the walk is complete. */
  step(maxKeys: number): boolean {
    if (this.finished) return true;
    for (let i = 0; i < maxKeys; i++) {
      const r = this.it.next();
      if (r.done) {
        this.finish();
        return true;
      }
      const key = r.value;
      if (this.done.has(key)) continue;
      this.done.add(key);
      this.push(serializeEntry(key, this.engine.dict.get(key)!));
    }
    return false;
  }

  /** Bytes buffered and not yet taken. */
  get buffered(): number {
    return this.outBytes;
  }

  /** Take the serialised bytes produced so far (a binary string). */
  take(): string {
    const s = this.out.join('');
    this.out = [];
    this.outBytes = 0;
    return s;
  }

  private finish(): void {
    this.finished = true;
    this.engine.snapshots.delete(this);
    this.done.clear();
  }

  abort(): void {
    this.finish();
    this.out = [];
    this.outBytes = 0;
  }
}

/** Serialise the whole dataset synchronously (small datasets and tests). */
export function snapshotAll(engine: Engine): string {
  const s = new Snapshot(engine);
  s.step(Infinity);
  return s.take();
}
