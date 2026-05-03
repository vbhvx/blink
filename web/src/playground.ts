// Blink playground: the real engine (src/core) running in the browser.
// What is real: every command, expiry (lazy and active), memory accounting, eviction, the effects
// written to the log, the snapshot used for rewrites and full syncs, and the replica's engine.
// What is simulated: the log lives in memory (no disk, no fsync) and the replica link is a
// function call with a delay (no TCP). The partial/full resync decision follows the server's rule.
import { createEngine } from '../../src/core/commands.ts';
import { CLIENT_CTX, REPLICATION_CTX, F, POLICIES, TYPE_NAMES, T_STRING, T_LIST, type Engine, type Policy } from '../../src/core/engine.ts';
import { snapshotAll } from '../../src/core/engine.ts';
import { Deque } from '../../src/core/deque.ts';
import { encodeCommand, ErrorReply, NIL_ARRAY, Simple, binaryToUtf8, utf8ToBinary, OK, type Reply } from '../../src/core/reply.ts';
import { splitInline } from '../../src/core/inline.ts';

const $ = <T extends HTMLElement>(sel: string) => document.querySelector(sel) as T;

// --- Engines ------------------------------------------------------------------------------------

const primary: Engine = createEngine({ maxmemory: 0, policy: 'allkeys-lru' });
const replica: Engine = createEngine();
replica.isReplica = true;

for (const e of [primary, replica]) {
  e.register({ name: 'debug', arity: -2, flags: F.LOADING_OK, firstKey: 0, lastKey: 0, step: 0, fn: (en, argv) => (argv[1].toUpperCase() === 'DIGEST' ? en.digest() : new ErrorReply('ERR the playground supports DEBUG DIGEST only')) });
  e.register({ name: 'info', arity: -1, flags: F.LOADING_OK, firstKey: 0, lastKey: 0, step: 0, fn: (en) => infoText(en) });
  e.register({
    name: 'config', arity: -3, flags: F.LOADING_OK, firstKey: 0, lastKey: 0, step: 0,
    fn: (en, argv) => {
      const sub = argv[1].toUpperCase();
      const name = argv[2].toLowerCase();
      if (sub === 'GET') {
        if (name === 'maxmemory') return ['maxmemory', String(en.opts.maxmemory)];
        if (name === 'maxmemory-policy') return ['maxmemory-policy', en.opts.policy];
        return [];
      }
      if (sub === 'SET' && argv.length === 4) {
        if (name === 'maxmemory') { const n = Number(argv[3]); if (!Number.isInteger(n) || n < 0) return new ErrorReply('ERR maxmemory must be a whole number of bytes'); setMaxmemory(n); return OK; }
        if (name === 'maxmemory-policy') { if (!POLICIES.includes(argv[3] as Policy)) return new ErrorReply('ERR unknown policy'); setPolicy(argv[3] as Policy); return OK; }
      }
      return new ErrorReply('ERR the playground supports CONFIG GET/SET maxmemory and maxmemory-policy');
    },
  });
}

function infoText(e: Engine): string {
  const s = e.stats;
  return [
    `role:${e.isReplica ? 'replica' : 'master'}`,
    `keys:${e.dict.size}`,
    `keys_with_ttl:${e.volatileKeys.length}`,
    `used_memory:${e.usedMemory}`,
    `maxmemory:${e.opts.maxmemory}`,
    `maxmemory_policy:${e.opts.policy}`,
    `keyspace_hits:${s.hits}`,
    `keyspace_misses:${s.misses}`,
    `expired_keys:${s.expiredKeys}`,
    `expired_keys_active:${s.expiredByActive}`,
    `evicted_keys:${s.evictedKeys}`,
  ].join('\n');
}

// --- The log (simulated file) and the replication stream ---------------------------------------

interface LogEntry { offset: number; argv: string[]; bytes: number; kind: 'base' | 'incr' }
let logEntries: LogEntry[] = [];
let logBytes = 0;
let rewrites = 0;

interface StreamEntry { start: number; argv: string[]; bytes: number }
const BACKLOG_MAX = 4096; // small on purpose: a long cut forces a full resync
let backlog: StreamEntry[] = [];
let backlogBytes = 0;
let masterOffset = 0;
let replicaOffset = 0;
let linkUp = true;
let lastSync = 'full sync at start (empty dataset)';
let fullSyncs = 1;
let partialSyncs = 0;
const inflight: StreamEntry[] = [];
const LINK_DELAY = 250;

primary.onEffect = (argv) => {
  const enc = encodeCommand(argv);
  logEntries.push({ offset: logBytes, argv, bytes: enc.length, kind: 'incr' });
  logBytes += enc.length;
  if (logEntries.length > 400) logEntries = logEntries.slice(-300);
  const entry: StreamEntry = { start: masterOffset, argv, bytes: enc.length };
  masterOffset += enc.length;
  backlog.push(entry);
  backlogBytes += enc.length;
  while (backlogBytes > BACKLOG_MAX && backlog.length > 1) backlogBytes -= backlog.shift()!.bytes;
  if (linkUp) send(entry);
  dirty = true;
};

function send(entry: StreamEntry): void {
  inflight.push(entry);
  setTimeout(() => {
    const i = inflight.indexOf(entry);
    if (i < 0) return; // dropped when the link went down
    inflight.splice(0, i + 1).forEach(apply);
  }, LINK_DELAY);
}

function apply(entry: StreamEntry): void {
  if (entry.start !== replicaOffset) return; // already applied (or a gap: never applied out of order)
  replica.dispatch(entry.argv, REPLICATION_CTX);
  replicaOffset += entry.bytes;
  dirty = true;
}

function setLink(up: boolean): void {
  linkUp = up;
  if (!up) {
    inflight.length = 0;
    lastSync = `link down at replica offset ${replicaOffset}`;
  } else {
    const backlogStart = backlog.length ? backlog[0].start : masterOffset;
    if (replicaOffset >= backlogStart) {
      // Partial resync: send the backlog from the replica's offset (+CONTINUE).
      const missing = backlog.filter((e) => e.start >= replicaOffset);
      partialSyncs++;
      lastSync = `partial resync from offset ${replicaOffset}: ${missing.reduce((a, e) => a + e.bytes, 0)} bytes from the backlog`;
      missing.forEach(send);
    } else {
      // Full resync: snapshot the primary, replace the replica's data, continue from here.
      fullSyncs++;
      const snap = snapshotAll(primary);
      replica.dispatch(['FLUSHALL'], REPLICATION_CTX);
      for (const argv of parseCommands(snap)) replica.dispatch(argv, REPLICATION_CTX);
      lastSync = `full resync: offset ${replicaOffset} was outside the backlog (starts at ${backlogStart}); sent a ${snap.length}-byte snapshot`;
      replicaOffset = masterOffset;
    }
  }
  dirty = true;
}

/** Parse a string of RESP arrays (snapshot or log) into argv lists. */
function parseCommands(s: string): string[][] {
  const out: string[][] = [];
  let i = 0;
  const line = () => {
    const nl = s.indexOf('\r\n', i);
    const v = s.slice(i + 1, nl);
    i = nl + 2;
    return Number(v);
  };
  while (i < s.length) {
    const n = line();
    const argv: string[] = [];
    for (let k = 0; k < n; k++) {
      const len = line();
      argv.push(s.slice(i, i + len));
      i += len + 2;
    }
    out.push(argv);
  }
  return out;
}

function rewriteLog(): string {
  const snap = snapshotAll(primary);
  const cmds = parseCommands(snap);
  logEntries = [];
  let off = 0;
  for (const argv of cmds) {
    const b = encodeCommand(argv).length;
    logEntries.push({ offset: off, argv, bytes: b, kind: 'base' });
    off += b;
  }
  if (logEntries.length > 400) logEntries = logEntries.slice(-300);
  logBytes = snap.length;
  rewrites++;
  dirty = true;
  return snap;
}

// --- Console ----------------------------------------------------------------------------------

const out = $('#out');
const input = $<HTMLInputElement>('#cmd');
const history: string[] = [];
let hpos = 0;

function show(text: string, cls = ''): void {
  const div = document.createElement('div');
  div.className = 'ln ' + cls;
  div.textContent = text;
  out.appendChild(div);
  while (out.childElementCount > 500) out.firstElementChild!.remove();
  out.scrollTop = out.scrollHeight;
}

function quote(s: string): string {
  return JSON.stringify(binaryToUtf8(s));
}

function format(r: Reply, indent = 0): string {
  if (typeof r === 'string') return r.includes('\n') && indent === 0 && !r.includes('"') ? r : quote(r);
  if (typeof r === 'number' || typeof r === 'bigint') return `(integer) ${r}`;
  if (r === null || r === NIL_ARRAY) return '(nil)';
  if (r instanceof Simple) return r.s;
  if (r instanceof ErrorReply) return `(error) ${r.msg}`;
  if (Array.isArray(r)) {
    if (r.length === 0) return '(empty array)';
    const w = String(r.length).length;
    return r.map((x, i) => (i ? ' '.repeat(indent) : '') + `${String(i + 1).padStart(w)}) ` + format(x, indent + w + 2)).join('\n');
  }
  return String(r);
}

function run(line: string, echo = true): Reply | undefined {
  let argv: string[];
  try {
    argv = splitInline(line).map(utf8ToBinary);
  } catch (e) {
    show(`(error) ${(e as Error).message}`, 'err');
    return;
  }
  if (argv.length === 0) return;
  if (echo) show(`blink> ${line}`, 'in');
  const name = argv[0].toLowerCase();
  if (name === 'clear') { out.textContent = ''; return; }
  if (name === 'help') {
    show('Strings: GET SET (EX PX NX XX GET KEEPTTL) INCR DECR APPEND MGET MSET GETDEL\nLists: LPUSH RPUSH LPOP RPOP LRANGE LLEN LINDEX LSET LTRIM\nHashes: HSET HGET HDEL HGETALL HINCRBY HKEYS HVALS HLEN\nKeys: DEL EXISTS TYPE KEYS SCAN DBSIZE FLUSHALL EXPIRE PEXPIRE TTL PTTL PERSIST\nIntrospection: INFO OBJECT FREQ|IDLETIME|ENCODING MEMORY USAGE DEBUG DIGEST CONFIG SET maxmemory|maxmemory-policy', 'dim');
    return;
  }
  const r = primary.dispatch(argv, CLIENT_CTX) as Reply;
  if (echo) show(format(r), r instanceof ErrorReply ? 'err' : '');
  dirty = true;
  return r;
}

input.addEventListener('keydown', (ev) => {
  if (ev.key === 'Enter') {
    const line = input.value;
    input.value = '';
    if (line.trim()) {
      history.push(line);
      hpos = history.length;
      run(line);
    }
  } else if (ev.key === 'ArrowUp' && hpos > 0) {
    input.value = history[--hpos];
    ev.preventDefault();
  } else if (ev.key === 'ArrowDown') {
    hpos = Math.min(history.length, hpos + 1);
    input.value = history[hpos] ?? '';
    ev.preventDefault();
  }
});

// --- Controls ---------------------------------------------------------------------------------

const policySel = $<HTMLSelectElement>('#policy');
const memSel = $<HTMLSelectElement>('#maxmem');
for (const p of POLICIES) policySel.add(new Option(p, p, p === primary.opts.policy, p === primary.opts.policy));

function setPolicy(p: Policy): void {
  primary.opts.policy = p;
  policySel.value = p;
  dirty = true;
}
function setMaxmemory(n: number): void {
  primary.opts.maxmemory = n;
  if (![...memSel.options].some((o) => o.value === String(n))) memSel.add(new Option(n ? `${Math.round(n / 1024)} KB` : 'off', String(n)));
  memSel.value = String(n);
  if (n > 0) {
    primary.now = Date.now();
    primary.evictIfNeeded();
  }
  dirty = true;
}
policySel.addEventListener('change', () => run(`CONFIG SET maxmemory-policy ${policySel.value}`));
memSel.addEventListener('change', () => run(`CONFIG SET maxmemory ${memSel.value}`));
$('#link').addEventListener('click', () => setLink(!linkUp));
$('#rewrite').addEventListener('click', () => {
  const snap = rewriteLog();
  show(`# log rewritten from a snapshot: ${logEntries.length} commands, ${snap.length} bytes`, 'dim');
});

const presets: Record<string, () => void> = {
  basics: () => {
    for (const l of ['SET greeting "hello world"', 'GET greeting', 'INCR visits', 'INCR visits', 'RPUSH queue job:1 job:2 job:3', 'LPOP queue', 'HSET user:7 name Ada lang en', 'HGETALL user:7', 'SET session:9 token EX 8', 'TTL session:9']) run(l);
  },
  expiry: () => {
    let n = 0;
    for (let i = 0; i < 60; i++) primary.dispatch(['SET', `temp:${i}`, `v${i}`, 'PX', String(2000 + i * 100)], CLIENT_CTX), n++;
    show(`# set ${n} keys that expire between 2 and 8 seconds from now; nobody reads them, so the active cycle removes them`, 'dim');
    dirty = true;
  },
  evict: () => {
    run('CONFIG SET maxmemory-policy allkeys-lru');
    run('CONFIG SET maxmemory 32768');
    for (let i = 0; i < 20; i++) primary.dispatch(['SET', `hot:${i}`, 'x'.repeat(40)], CLIENT_CTX);
    for (let i = 0; i < 400; i++) {
      primary.dispatch(['SET', `cold:${i}`, 'y'.repeat(40)], CLIENT_CTX);
      primary.dispatch(['GET', `hot:${i % 20}`], CLIENT_CTX);
    }
    let alive = 0;
    for (let i = 0; i < 20; i++) if (primary.dict.has(`hot:${i}`)) alive++;
    show(`# 32 KB cap, LRU: wrote 400 cold keys while reading 20 hot ones. ${alive} of 20 hot keys survived, ${primary.stats.evictedKeys} keys evicted`, 'dim');
    dirty = true;
  },
  replica: () => {
    setLink(false);
    for (let i = 0; i < 5; i++) primary.dispatch(['INCR', 'orders'], CLIENT_CTX);
    show('# link cut; 5 INCRs went to the primary only. Reconnect to see a partial resync, or write more than 4 KB first to force a full one', 'dim');
    dirty = true;
  },
};
document.querySelectorAll<HTMLButtonElement>('[data-preset]').forEach((b) => b.addEventListener('click', () => presets[b.dataset.preset!]()));

// --- Rendering --------------------------------------------------------------------------------

let dirty = true;

function preview(e: Engine, key: string): string {
  const ent = e.dict.get(key)!;
  if (ent.type === T_STRING) return quote((ent.value as string).slice(0, 40));
  if (ent.type === T_LIST) {
    const d = ent.value as Deque;
    return `[${d.slice(0, Math.min(3, d.length)).map((v) => binaryToUtf8(v)).join(', ')}${d.length > 3 ? ', …' : ''}] (${d.length})`;
  }
  const h = ent.value as Map<string, string>;
  return `{${[...h].slice(0, 2).map(([f, v]) => `${binaryToUtf8(f)}: ${binaryToUtf8(v)}`).join(', ')}${h.size > 2 ? ', …' : ''}} (${h.size})`;
}

function ttlText(at: number, now: number): string {
  if (!at) return '';
  const ms = at - now;
  return ms <= 0 ? 'expired' : ms < 10_000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.round(ms / 1000)} s`;
}

function render(): void {
  const now = Date.now();
  // Keyspace
  const keys = [...primary.dict.keys()].sort().slice(0, 150);
  const rows = keys.map((k) => {
    const ent = primary.dict.get(k)!;
    const t = ttlText(ent.expireAt, now);
    return `<tr><td class="k">${esc(binaryToUtf8(k))}</td><td>${TYPE_NAMES[ent.type]}</td><td class="v">${esc(preview(primary, k))}</td><td class="t${t === 'expired' ? ' x' : ''}">${t}</td><td class="n">${ent.size}</td></tr>`;
  });
  $('#keys').innerHTML = rows.join('') || '<tr><td colspan="5" class="empty">No keys yet. Run a command or press "Try the basics".</td></tr>';
  $('#keycount').textContent = `${primary.dict.size} keys${primary.dict.size > 150 ? ' (first 150 shown)' : ''}`;
  // Memory
  const used = primary.usedMemory;
  const max = primary.opts.maxmemory;
  $('#used').textContent = fmtBytes(used);
  $('#max').textContent = max ? fmtBytes(max) : 'no limit';
  $<HTMLElement>('#bar').style.width = max ? `${Math.min(100, (used / max) * 100)}%` : `${Math.min(100, used / 2048)}%`;
  $('#stats').innerHTML = [
    ['hits', primary.stats.hits],
    ['misses', primary.stats.misses],
    ['expired (on read)', primary.stats.expiredKeys - primary.stats.expiredByActive],
    ['expired (active)', primary.stats.expiredByActive],
    ['evicted', primary.stats.evictedKeys],
  ].map(([k, v]) => `<div><dt>${k}</dt><dd>${v}</dd></div>`).join('');
  // Log
  $('#logsize').textContent = `${fmtBytes(logBytes)}${rewrites ? ` · ${rewrites} rewrite${rewrites > 1 ? 's' : ''}` : ''}`;
  $('#log').innerHTML = logEntries.slice(-60).map((l) => `<div class="ln ${l.kind}"><span class="off">${l.offset}</span>${esc(l.argv.map((a) => (/[\s"]/.test(a) || a === '' ? JSON.stringify(binaryToUtf8(a)) : binaryToUtf8(a))).join(' '))}</div>`).join('');
  const logEl = $('#log');
  logEl.scrollTop = logEl.scrollHeight;
  // Replica
  const pd = primary.digest();
  const rd = replica.digest();
  const lag = masterOffset - replicaOffset;
  $('#link').textContent = linkUp ? 'Cut the link' : 'Reconnect the replica';
  $('#link').setAttribute('aria-pressed', String(!linkUp));
  $('#repl').innerHTML = [
    ['link', linkUp ? '<b class="ok">up</b>' : '<b class="bad">down</b>'],
    ['primary offset', masterOffset],
    ['replica offset', replicaOffset],
    ['lag', `${lag} bytes`],
    ['backlog', `${fmtBytes(backlogBytes)} of ${fmtBytes(BACKLOG_MAX)}`],
    ['syncs', `${fullSyncs} full, ${partialSyncs} partial`],
    ['primary digest', `<code>${pd}</code>`],
    ['replica digest', `<code>${rd}</code> ${pd === rd ? '<b class="ok">same</b>' : '<b class="bad">differs</b>'}`],
  ].map(([k, v]) => `<div><dt>${k}</dt><dd>${v}</dd></div>`).join('');
  $('#lastsync').textContent = lastSync;
}

function fmtBytes(n: number): string {
  return n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1048576).toFixed(2)} MB`;
}
function esc(s: string): string {
  return s.replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]!);
}

// Active expiry at hz = 10, as on the server; TTL columns tick even when nothing else changes.
setInterval(() => {
  const n = primary.activeExpireCycle(25);
  if (n > 0) dirty = true;
  if (primary.volatileKeys.length > 0) dirty = true;
}, 100);
function frame(): void {
  if (dirty) {
    dirty = false;
    render();
  }
  requestAnimationFrame(frame);
}
show('Blink playground. The engine below is the server\'s own code, running in this tab. Type HELP for the commands.', 'dim');
requestAnimationFrame(frame);
(window as unknown as { blink: unknown }).blink = { primary, replica, run };
