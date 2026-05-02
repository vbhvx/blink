// Append-only persistence.
//
// Layout (like Redis 7's multi-part AOF):
//   <dir>/appendonly/manifest            "format blink-aof 1", then "base <file>" and "incr <file>" lines
//   <dir>/appendonly/blink.N.base.aof    snapshot written by the last rewrite (RESP commands)
//   <dir>/appendonly/blink.N.incr.aof    every write since that snapshot (RESP commands)
//
// The manifest is replaced atomically (write tmp, fsync, rename, fsync dir); it is the commit
// point for rewrites, so a crash at any moment recovers from whichever manifest is on disk.
//
// Durability (INV-6): the server calls flush() once per event-loop turn *before* it releases the
// replies produced in that turn. Under `always` flush() is write + fdatasync, so no reply leaves
// before its record is on disk. Under `everysec` flush() is a write (the record is in the OS page
// cache, which survives a process crash) and a timer fdatasyncs once a second.

import fs from 'node:fs';
import path from 'node:path';
import { Snapshot, LOADING_CTX, type Engine } from '../core/engine.ts';
import { ErrorReply } from '../core/reply.ts';
import { RespParser, ProtocolError } from './resp.ts';
import type { Config } from './config.ts';

export const MANIFEST_HEADER = 'format blink-aof 1';

export interface Manifest {
  seq: number;
  base: string | null;
  incrs: string[];
}

export interface LoadReport {
  commands: number;
  files: number;
  bytes: number;
  truncatedBytes: number;
  errors: number;
  ms: number;
}

export class AofCorruption extends Error {
  /** Offset just after the last complete command before the damage (-1 if not about a file). */
  readonly goodOffset: number;
  constructor(message: string, goodOffset = -1) {
    super(message);
    this.goodOffset = goodOffset;
  }
}

type Log = (level: 'info' | 'warning' | 'debug', msg: string) => void;

export class Aof {
  readonly dir: string;
  private readonly cfg: Config;
  private readonly log: Log;
  manifest: Manifest = { seq: 0, base: null, incrs: [] };

  private fd = -1;
  private buf: string[] = [];
  private bufBytes = 0;

  /** Bytes written to the current incr file. */
  incrSize = 0;
  /** Bytes of the current incr file known to be on disk. */
  syncedSize = 0;
  baseSize = 0;
  /** Total size right after the last rewrite (auto-rewrite baseline). */
  private lastRewriteSize = 0;

  private fsyncInFlight = false;
  private fsyncStartedAt = 0;
  private retired: number[] = [];
  lastFsyncAt = Date.now();
  delayedFsyncs = 0;
  fsyncs = 0;
  lastWriteError: string | null = null;

  rewriting = false;
  rewritesDone = 0;
  lastRewriteMs = -1;
  lastRewriteAt = 0;
  private snapshot: Snapshot | null = null;

  constructor(cfg: Config, log: Log) {
    this.cfg = cfg;
    this.log = log;
    this.dir = path.join(cfg.dir, 'appendonly');
  }

  private file(name: string): string {
    return path.join(this.dir, name);
  }

  // --- Startup ----------------------------------------------------------------------------------

  /** Read the manifest (or create a fresh one), load every file into the engine, open the incr file. */
  open(engine: Engine): LoadReport {
    fs.mkdirSync(this.dir, { recursive: true });
    const mpath = this.file('manifest');
    if (fs.existsSync(mpath)) {
      this.manifest = parseManifest(fs.readFileSync(mpath, 'latin1'));
    } else {
      this.manifest = { seq: 1, base: null, incrs: [`blink.1.incr.aof`] };
      fs.writeFileSync(this.file(this.manifest.incrs[0]), '');
      this.writeManifest(this.manifest);
    }
    this.removeOrphans();
    const report = this.load(engine);
    const current = this.manifest.incrs[this.manifest.incrs.length - 1];
    this.fd = fs.openSync(this.file(current), 'a');
    this.incrSize = fs.fstatSync(this.fd).size;
    this.syncedSize = this.incrSize;
    this.baseSize = this.manifest.base ? fs.statSync(this.file(this.manifest.base)).size : 0;
    this.lastRewriteSize = this.baseSize + this.incrSize;
    return report;
  }

  /** Delete files in the directory that the manifest does not reference (a crashed rewrite). */
  private removeOrphans(): void {
    const keep = new Set([...(this.manifest.base ? [this.manifest.base] : []), ...this.manifest.incrs, 'manifest']);
    for (const f of fs.readdirSync(this.dir)) {
      if (!keep.has(f) && /^blink\.\d+\.(base|incr)\.aof(\.tmp)?$|^manifest\.tmp$/.test(f)) {
        this.log('warning', `removing orphan file ${f} left by an interrupted rewrite`);
        fs.unlinkSync(this.file(f));
      }
    }
  }

  private load(engine: Engine): LoadReport {
    const t0 = performance.now();
    const files = [...(this.manifest.base ? [this.manifest.base] : []), ...this.manifest.incrs];
    const report: LoadReport = { commands: 0, files: files.length, bytes: 0, truncatedBytes: 0, errors: 0, ms: 0 };
    files.forEach((name, i) => {
      const last = i === files.length - 1;
      const r = loadFile(this.file(name), engine, last && this.cfg.aofLoadTruncated, last);
      report.commands += r.commands;
      report.bytes += r.bytes;
      report.errors += r.errors;
      if (r.truncatedBytes > 0) {
        report.truncatedBytes = r.truncatedBytes;
        this.log('warning', `${name}: dropped a torn tail of ${r.truncatedBytes} bytes after the last complete command (offset ${r.bytes})`);
      }
    });
    report.ms = performance.now() - t0;
    return report;
  }

  // --- Writing ----------------------------------------------------------------------------------

  append(encoded: string): void {
    this.buf.push(encoded);
    this.bufBytes += encoded.length;
  }

  get pendingBytes(): number {
    return this.bufBytes;
  }

  /**
   * Called once per event-loop turn, before replies are released. Writes the buffer; under
   * `always` also fdatasyncs. Under `everysec`, if a background fsync has been stuck for over
   * 2 s, waits for the disk here so the loss window stays bounded (Redis's postponed-fsync rule).
   */
  flush(): void {
    if (this.bufBytes > 0) {
      const data = Buffer.from(this.buf.length === 1 ? this.buf[0] : this.buf.join(''), 'latin1');
      this.buf = [];
      this.bufBytes = 0;
      writeFully(this.fd, data);
      this.incrSize += data.length;
    }
    if (this.syncedSize === this.incrSize) return;
    const policy = this.cfg.appendfsync;
    if (policy === 'always') {
      fs.fdatasyncSync(this.fd);
      this.markSynced(this.incrSize);
    } else if (policy === 'everysec' && this.fsyncInFlight && Date.now() - this.fsyncStartedAt > 2000) {
      this.delayedFsyncs++;
      fs.fdatasyncSync(this.fd);
      this.markSynced(this.incrSize);
    }
  }

  /** Timer (once a second): background fdatasync for `everysec`. */
  tickEverysec(): void {
    if (this.cfg.appendfsync !== 'everysec' || this.fsyncInFlight || this.syncedSize === this.incrSize) return;
    const fd = this.fd;
    const target = this.incrSize;
    this.fsyncInFlight = true;
    this.fsyncStartedAt = Date.now();
    fs.fdatasync(fd, (e) => {
      this.fsyncInFlight = false;
      if (e) {
        this.lastWriteError = e.message;
        this.log('warning', `background fsync failed: ${e.message}`);
      } else if (fd === this.fd && target > this.syncedSize) {
        this.markSynced(target);
      }
      this.closeRetired();
    });
  }

  private markSynced(size: number): void {
    this.syncedSize = size;
    this.lastFsyncAt = Date.now();
    this.fsyncs++;
    if (this.cfg.aofDebugSyncMarker) {
      const current = this.manifest.incrs[this.manifest.incrs.length - 1];
      fs.writeFileSync(this.file('.synced'), `${current} ${size}\n`);
    }
  }

  private retire(fd: number): void {
    this.retired.push(fd);
    if (!this.fsyncInFlight) this.closeRetired();
  }

  private closeRetired(): void {
    for (const fd of this.retired.splice(0)) fs.closeSync(fd);
  }

  /** Write and fsync everything (shutdown). */
  close(): void {
    this.flush();
    if (this.fd >= 0) {
      fs.fdatasyncSync(this.fd);
      this.markSynced(this.incrSize);
      this.snapshot?.abort();
      fs.closeSync(this.fd);
      this.fd = -1;
    }
  }

  // --- Rewrite (compaction) --------------------------------------------------------------------

  shouldAutoRewrite(): boolean {
    const pct = this.cfg.autoAofRewritePercentage;
    if (this.rewriting || pct <= 0) return false;
    const total = this.baseSize + this.incrSize;
    if (total < this.cfg.autoAofRewriteMinSize) return false;
    const base = Math.max(1, this.lastRewriteSize);
    return ((total - base) * 100) / base >= pct;
  }

  /**
   * Start a background rewrite. In this same event-loop turn: flush and fsync the current incr
   * file, open a new incr file, write a manifest listing old base + old incrs + new incr, and take
   * a copy-on-write snapshot. The snapshot is then serialised a chunk at a time across turns.
   */
  startRewrite(engine: Engine, onDone?: (err: Error | null) => void): boolean {
    if (this.rewriting) return false;
    this.rewriting = true;
    const t0 = performance.now();
    this.flush();
    fs.fdatasyncSync(this.fd);
    this.markSynced(this.incrSize);

    const seq = this.manifest.seq + 1;
    const newIncr = `blink.${seq}.incr.aof`;
    const newBase = `blink.${seq}.base.aof`;
    const oldFiles = [...(this.manifest.base ? [this.manifest.base] : []), ...this.manifest.incrs];
    fs.writeFileSync(this.file(newIncr), '');
    const during: Manifest = { seq, base: this.manifest.base, incrs: [...this.manifest.incrs, newIncr] };
    this.writeManifest(during);
    this.manifest = during;
    this.retire(this.fd);
    this.fd = fs.openSync(this.file(newIncr), 'a');
    this.incrSize = 0;
    this.syncedSize = 0;
    this.markSynced(0);

    const snap = new Snapshot(engine);
    this.snapshot = snap;
    const tmp = this.file(newBase + '.tmp');
    const tfd = fs.openSync(tmp, 'w');
    let baseBytes = 0;

    const fail = (e: Error) => {
      snap.abort();
      this.snapshot = null;
      this.rewriting = false;
      try {
        fs.closeSync(tfd);
        fs.unlinkSync(tmp);
      } catch {
        /* ignore */
      }
      this.log('warning', `AOF rewrite failed: ${e.message}`);
      onDone?.(e);
    };

    const step = () => {
      if (this.snapshot !== snap) return; // aborted
      try {
        const doneWalking = snap.step(2000);
        const chunk = snap.take();
        if (chunk.length > 0) {
          const b = Buffer.from(chunk, 'latin1');
          writeFully(tfd, b);
          baseBytes += b.length;
        }
        if (!doneWalking) {
          setImmediate(step);
          return;
        }
        fs.fdatasync(tfd, (e) => {
          if (e) return fail(e);
          try {
            fs.closeSync(tfd);
            fs.renameSync(tmp, this.file(newBase));
            const after: Manifest = { seq, base: newBase, incrs: [this.manifest.incrs[this.manifest.incrs.length - 1]] };
            this.writeManifest(after); // commit point
            this.manifest = after;
            for (const f of oldFiles) fs.rmSync(this.file(f), { force: true });
            this.baseSize = baseBytes;
            this.lastRewriteSize = baseBytes + this.incrSize;
            this.rewriting = false;
            this.snapshot = null;
            this.rewritesDone++;
            this.lastRewriteMs = Math.round(performance.now() - t0);
            this.lastRewriteAt = Date.now();
            this.log('info', `AOF rewrite done: ${snap.keys} keys, base ${baseBytes} bytes, ${this.lastRewriteMs} ms`);
            onDone?.(null);
          } catch (err) {
            fail(err as Error);
          }
        });
      } catch (err) {
        fail(err as Error);
      }
    };
    setImmediate(step);
    this.log('info', `AOF rewrite started (seq ${seq})`);
    return true;
  }

  private writeManifest(m: Manifest): void {
    const lines = [MANIFEST_HEADER, `seq ${m.seq}`];
    if (m.base) lines.push(`base ${m.base}`);
    for (const f of m.incrs) lines.push(`incr ${f}`);
    const tmp = this.file('manifest.tmp');
    const fd = fs.openSync(tmp, 'w');
    writeFully(fd, Buffer.from(lines.join('\n') + '\n', 'latin1'));
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fs.renameSync(tmp, this.file('manifest'));
    fsyncDir(this.dir);
  }

  info(): Record<string, string | number> {
    return {
      aof_enabled: 1,
      aof_fsync: this.cfg.appendfsync,
      aof_rewrite_in_progress: this.rewriting ? 1 : 0,
      aof_rewrites: this.rewritesDone,
      aof_last_rewrite_time_ms: this.lastRewriteMs,
      aof_current_size: this.baseSize + this.incrSize,
      aof_base_size: this.baseSize,
      aof_incr_size: this.incrSize,
      aof_unsynced_bytes: this.incrSize - this.syncedSize,
      aof_buffer_length: this.bufBytes,
      aof_last_fsync_age_ms: Date.now() - this.lastFsyncAt,
      aof_fsyncs: this.fsyncs,
      aof_delayed_fsync: this.delayedFsyncs,
      aof_last_write_status: this.lastWriteError ? 'err' : 'ok',
      aof_manifest_seq: this.manifest.seq,
    };
  }
}

export function parseManifest(text: string): Manifest {
  const lines = text.split('\n').filter((l) => l.trim() !== '');
  if (lines[0] !== MANIFEST_HEADER) throw new AofCorruption(`unknown manifest format: '${lines[0] ?? ''}'`);
  const m: Manifest = { seq: 0, base: null, incrs: [] };
  for (const line of lines.slice(1)) {
    const [kind, value] = line.split(' ');
    if (kind === 'seq') m.seq = Number(value);
    else if (kind === 'base') m.base = value;
    else if (kind === 'incr') m.incrs.push(value);
    else throw new AofCorruption(`bad manifest line: '${line}'`);
  }
  if (m.incrs.length === 0) throw new AofCorruption('manifest lists no incr file');
  return m;
}

function writeFully(fd: number, data: Buffer): void {
  let off = 0;
  while (off < data.length) off += fs.writeSync(fd, data, off, data.length - off);
}

function fsyncDir(dir: string): void {
  try {
    const fd = fs.openSync(dir, 'r');
    fs.fsyncSync(fd);
    fs.closeSync(fd);
  } catch {
    /* some platforms cannot fsync a directory */
  }
}

export interface FileLoad {
  commands: number;
  /** Offset just after the last complete command. */
  bytes: number;
  truncatedBytes: number;
  errors: number;
}

/**
 * Stream a log file through the RESP parser into the engine. A torn tail (the file ends inside a
 * command, or ends in zero bytes left by a crash) is cut off when `truncateTail` is set; any other
 * damage throws AofCorruption (INV-8: replay a prefix, never skip or guess).
 */
export function loadFile(file: string, engine: Engine | null, truncateTail: boolean, isLast: boolean): FileLoad {
  const fd = fs.openSync(file, 'r');
  const size = fs.fstatSync(fd).size;
  const parser = new RespParser({ allowInline: false, maxBulk: 512 * 1024 * 1024 });
  const chunk = Buffer.allocUnsafe(1024 * 1024);
  let pos = 0;
  let commands = 0;
  let errors = 0;
  try {
    for (;;) {
      const n = fs.readSync(fd, chunk, 0, chunk.length, pos);
      if (n === 0) break;
      pos += n;
      parser.feed(Buffer.from(chunk.subarray(0, n)));
      for (;;) {
        let argv: string[] | null;
        try {
          argv = parser.next();
        } catch (e) {
          if (!(e instanceof ProtocolError)) throw e;
          const good = parser.consumed;
          if (isLast && truncateTail && isTornTail(fd, good, size)) return finishTruncate(file, good, size, commands, errors);
          throw new AofCorruption(`${path.basename(file)}: ${e.message} at offset ${good}. Run blink-check-aof --fix to truncate the log at this point.`, good);
        }
        if (argv === null) break;
        if (engine) {
          const r = engine.dispatch(argv, LOADING_CTX);
          if (r instanceof ErrorReply) {
            if (r.msg.startsWith('ERR unknown command')) {
              throw new AofCorruption(`${path.basename(file)}: ${r.msg} at offset ${parser.consumed - parser.lastLength}`, parser.consumed - parser.lastLength);
            }
            errors++;
          }
        }
        commands++;
      }
    }
    if (parser.pendingBytes > 0) {
      const good = parser.consumed;
      if (isLast && truncateTail) return finishTruncate(file, good, size, commands, errors);
      throw new AofCorruption(
        `${path.basename(file)} ends inside a command at offset ${good} (${size - good} bytes)` +
          (isLast ? '. Set aof-load-truncated yes or run blink-check-aof --fix.' : ' and it is not the last file.'),
        good,
      );
    }
    return { commands, bytes: size, truncatedBytes: 0, errors };
  } finally {
    fs.closeSync(fd);
  }
}

function finishTruncate(file: string, good: number, size: number, commands: number, errors: number): FileLoad {
  fs.truncateSync(file, good);
  return { commands, bytes: good, truncatedBytes: size - good, errors };
}

/**
 * A crash can leave the end of a file as part of a command followed by zero bytes (the size was
 * extended before the data reached disk). That is a torn tail, not corruption, if the bytes
 * before the zeros are a valid but incomplete prefix of a command.
 */
function isTornTail(fd: number, from: number, to: number): boolean {
  if (to - from > 64 * 1024 * 1024) return false;
  const b = Buffer.alloc(to - from);
  fs.readSync(fd, b, 0, b.length, from);
  let z = b.length;
  while (z > 0 && b[z - 1] === 0) z--;
  if (z === b.length) return false; // no zero tail: real damage
  const p = new RespParser({ allowInline: false, maxBulk: 512 * 1024 * 1024 });
  p.feed(b.subarray(0, z));
  try {
    return p.next() === null;
  } catch {
    return false;
  }
}
