// Asynchronous primary → replica replication, PSYNC-shaped.
//
// The primary has a replication id (random per process) and a byte offset: the number of stream
// bytes it has ever produced. The stream is the same RESP effects that go to the log. A ring
// backlog keeps the most recent bytes so a replica that reconnects can continue from its offset
// (+CONTINUE). Otherwise the primary sends a full snapshot (+FULLRESYNC) and then the stream.
//
// Offsets in Blink mean "bytes processed": a replica that has applied N bytes sends PSYNC <id> N
// and receives bytes from N on. (Redis sends N+1; the snapshot format is not RDB either, so a real
// Redis replica cannot follow a Blink primary. That is documented.)

import net from 'node:net';
import { randomBytes } from 'node:crypto';
import { Snapshot, REPLICATION_CTX, type Engine } from '../core/engine.ts';
import { encodeCommand, ErrorReply } from '../core/reply.ts';
import { RespParser, ReplyParser, RespSimpleValue, RespErrorValue } from './resp.ts';
import type { Config } from './config.ts';

type Log = (level: 'info' | 'warning' | 'debug', msg: string) => void;

export function newReplId(): string {
  return randomBytes(20).toString('hex');
}

/** Ring buffer of the most recent stream bytes. */
export class Backlog {
  private readonly buf: Buffer;
  private idx = 0; // next write position
  histlen = 0;
  /** Stream offset just after the newest byte. */
  endOffset = 0;

  constructor(size: number, startOffset = 0) {
    this.buf = Buffer.alloc(Math.max(16, size));
    this.endOffset = startOffset;
  }

  get size(): number {
    return this.buf.length;
  }

  get startOffset(): number {
    return this.endOffset - this.histlen;
  }

  append(data: Buffer): void {
    let src = data;
    if (src.length > this.buf.length) src = src.subarray(src.length - this.buf.length);
    const first = Math.min(src.length, this.buf.length - this.idx);
    src.copy(this.buf, this.idx, 0, first);
    if (first < src.length) src.copy(this.buf, 0, first);
    this.idx = (this.idx + src.length) % this.buf.length;
    this.histlen = Math.min(this.buf.length, this.histlen + src.length);
    this.endOffset += data.length;
  }

  has(offset: number): boolean {
    return offset >= this.startOffset && offset <= this.endOffset;
  }

  /** Bytes from `offset` to the end. Caller checks has(offset). */
  from(offset: number): Buffer {
    const n = this.endOffset - offset;
    const out = Buffer.alloc(n);
    const start = (this.idx - n + this.buf.length) % this.buf.length;
    const first = Math.min(n, this.buf.length - start);
    this.buf.copy(out, 0, start, start + first);
    if (first < n) this.buf.copy(out, first, 0, n - first);
    return out;
  }
}

// --- Primary side ---------------------------------------------------------------------------------

export interface ReplicaPeer {
  id: number;
  sock: net.Socket;
  addr: string;
  listeningPort: number;
  state: 'wait_bgsave' | 'send_bulk' | 'online';
  pending: Buffer[];
  pendingBytes: number;
  ackOffset: number;
  ackTime: number;
  fullSyncs: number;
}

export class ReplicationPrimary {
  replid = newReplId();
  backlog: Backlog;
  readonly peers = new Set<ReplicaPeer>();
  private readonly engine: Engine;
  private readonly cfg: Config;
  private readonly log: Log;
  private waiters: { target: number; need: number; resolve: (n: number) => void; timer: NodeJS.Timeout | null }[] = [];
  fullSyncs = 0;
  partialSyncsOk = 0;
  partialSyncsErr = 0;

  constructor(engine: Engine, cfg: Config, log: Log) {
    this.engine = engine;
    this.cfg = cfg;
    this.log = log;
    this.backlog = new Backlog(cfg.replBacklogSize);
  }

  get offset(): number {
    return this.backlog.endOffset;
  }

  /** Start a new history (e.g. this node was a replica and is promoted). */
  reset(offset: number): void {
    this.replid = newReplId();
    this.backlog = new Backlog(this.cfg.replBacklogSize, offset);
  }

  /** Append an encoded effect to the stream. */
  feed(encoded: string): void {
    const data = Buffer.from(encoded, 'latin1');
    this.backlog.append(data);
    for (const p of this.peers) this.send(p, data);
  }

  private send(p: ReplicaPeer, data: Buffer): void {
    if (p.state === 'online') {
      p.sock.write(data);
      if (p.sock.writableLength > this.cfg.replOutputLimit) this.drop(p, 'output buffer over repl-output-limit');
    } else {
      p.pending.push(data);
      p.pendingBytes += data.length;
      if (p.pendingBytes > this.cfg.replOutputLimit) this.drop(p, 'buffered stream during full sync over repl-output-limit');
    }
  }

  drop(p: ReplicaPeer, why: string): void {
    this.log('warning', `dropping replica ${p.addr}: ${why}`);
    this.peers.delete(p);
    p.sock.destroy();
  }

  /** Handle PSYNC from a connection that becomes a replica. Writes directly to the socket. */
  psync(peer: ReplicaPeer, replid: string, offset: number): void {
    this.peers.add(peer);
    if (replid === this.replid && this.backlog.has(offset)) {
      this.partialSyncsOk++;
      peer.sock.write(`+CONTINUE ${this.replid}\r\n`);
      const tail = this.backlog.from(offset);
      peer.state = 'online';
      peer.ackOffset = offset;
      if (tail.length > 0) peer.sock.write(tail);
      this.log('info', `partial resync with ${peer.addr} from offset ${offset} (${tail.length} bytes from the backlog)`);
      return;
    }
    if (replid !== '?') this.partialSyncsErr++;
    this.fullSync(peer, replid === '?' ? 'first sync' : replid !== this.replid ? 'replication id mismatch' : `offset ${offset} outside backlog [${this.backlog.startOffset}, ${this.offset}]`);
  }

  /**
   * Full sync without fork(): a copy-on-write Snapshot is streamed to the socket a chunk at a time,
   * framed as "$EOF:<40 random chars>\r\n" + payload + the same 40 chars (Redis's diskless format).
   * The stream produced meanwhile is buffered for this replica and sent after the payload.
   */
  private fullSync(peer: ReplicaPeer, reason: string): void {
    this.fullSyncs++;
    peer.fullSyncs++;
    const startOffset = this.offset;
    peer.state = 'send_bulk';
    peer.pending = [];
    peer.pendingBytes = 0;
    peer.sock.write(`+FULLRESYNC ${this.replid} ${startOffset}\r\n`);
    const mark = randomBytes(20).toString('hex');
    peer.sock.write(`$EOF:${mark}\r\n`);
    const snap = new Snapshot(this.engine);
    const t0 = performance.now();
    let bytes = 0;
    this.log('info', `full sync to ${peer.addr} (${reason}) at offset ${startOffset}`);
    const step = () => {
      if (!this.peers.has(peer) || peer.sock.destroyed) {
        snap.abort();
        return;
      }
      const done = snap.step(2000);
      const chunk = snap.take();
      if (chunk.length > 0) {
        bytes += chunk.length;
        peer.sock.write(Buffer.from(chunk, 'latin1'));
      }
      if (!done) {
        if (peer.sock.writableLength > 4 * 1024 * 1024) peer.sock.once('drain', step);
        else setImmediate(step);
        return;
      }
      peer.sock.write(mark);
      for (const b of peer.pending) peer.sock.write(b);
      peer.pending = [];
      peer.pendingBytes = 0;
      peer.state = 'online';
      peer.ackOffset = startOffset;
      this.log('info', `full sync to ${peer.addr} sent: ${snap.keys} keys, ${bytes} bytes, ${Math.round(performance.now() - t0)} ms`);
    };
    setImmediate(step);
  }

  ack(peer: ReplicaPeer, offset: number): void {
    if (offset > peer.ackOffset) peer.ackOffset = offset;
    peer.ackTime = Date.now();
    this.checkWaiters();
  }

  removePeer(peer: ReplicaPeer): void {
    if (this.peers.delete(peer)) this.log('info', `replica ${peer.addr} disconnected`);
    this.checkWaiters();
  }

  countAcked(target: number): number {
    let n = 0;
    for (const p of this.peers) if (p.state === 'online' && p.ackOffset >= target) n++;
    return n;
  }

  /** WAIT: resolve when `need` replicas have acknowledged everything written so far, or on timeout. */
  wait(need: number, timeoutMs: number): Promise<number> {
    const target = this.offset;
    const now = this.countAcked(target);
    if (now >= need || this.peers.size === 0) return Promise.resolve(now);
    this.feed(encodeCommand(['REPLCONF', 'GETACK', '*']));
    return new Promise((resolve) => {
      const w = { target, need, resolve, timer: null as NodeJS.Timeout | null };
      if (timeoutMs > 0) {
        w.timer = setTimeout(() => {
          this.waiters = this.waiters.filter((x) => x !== w);
          resolve(this.countAcked(target));
        }, timeoutMs);
      }
      this.waiters.push(w);
    });
  }

  private checkWaiters(): void {
    this.waiters = this.waiters.filter((w) => {
      const n = this.countAcked(w.target);
      if (n < w.need) return true;
      if (w.timer) clearTimeout(w.timer);
      w.resolve(n);
      return false;
    });
  }

  ping(): void {
    if (this.peers.size > 0) this.feed(encodeCommand(['PING']));
  }
}

// --- Replica side ---------------------------------------------------------------------------------

export type LinkState = 'connect' | 'connecting' | 'handshake' | 'sync' | 'connected' | 'stopped';

/**
 * The replica's link to its primary: handshake, full or partial sync, stream application, ACKs,
 * timeouts and reconnect with backoff. Keeps (replid, offset) across disconnects so a reconnect can
 * continue from the backlog.
 */
export class ReplicaLink {
  readonly host: string;
  readonly port: number;
  state: LinkState = 'connect';
  masterReplid = '?';
  /** Stream bytes applied. -1 = nothing usable (full sync needed). */
  offset = -1;
  private sock: net.Socket | null = null;
  private replies = new ReplyParser();
  private stream: RespParser | null = null;
  private payload: RespParser | null = null;
  private mark = '';
  private tail: Buffer = Buffer.alloc(0);
  private pendingFull: { replid: string; offset: number } | null = null;
  private step = 0;
  private attempts = 0;
  private reconnectTimer: NodeJS.Timeout | null = null;
  private pausedUntil = 0;
  lastIo = Date.now();
  syncStartedAt = 0;
  fullSyncs = 0;
  partialSyncs = 0;
  private readonly engine: Engine;
  private readonly cfg: Config;
  private readonly log: Log;
  private readonly myPort: number;
  /** Called after a full sync replaced the dataset (the server may rewrite its AOF). */
  onFullSyncDone: () => void = () => {};

  constructor(engine: Engine, cfg: Config, log: Log, host: string, port: number, myPort: number, resume?: { replid: string; offset: number }) {
    this.engine = engine;
    this.cfg = cfg;
    this.log = log;
    this.host = host;
    this.port = port;
    this.myPort = myPort;
    if (resume) {
      // A promoted-then-demoted node can try to continue its own history.
      this.masterReplid = resume.replid;
      this.offset = resume.offset;
    }
  }

  start(): void {
    this.connect();
  }

  stop(): void {
    this.state = 'stopped';
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.sock?.destroy();
    this.sock = null;
    if (this.engine.loading) {
      // A half-loaded dataset is still what we have; stop refusing clients.
      this.engine.loading = false;
    }
  }

  /** Drop the link; it reconnects by itself (CLIENT KILL TYPE master). */
  disconnect(): boolean {
    if (!this.sock) return false;
    this.sock.destroy();
    return true;
  }

  /** Drop the link and stay disconnected for `ms` (DEBUG REPLICA-PAUSE, for tests and drills). */
  pause(ms: number): void {
    this.pausedUntil = Date.now() + ms;
    if (!this.disconnect() && this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = setTimeout(() => this.connect(), ms);
    }
  }

  private connect(): void {
    if (this.state === 'stopped') return;
    this.state = 'connecting';
    this.replies = new ReplyParser();
    this.stream = null;
    this.payload = null;
    this.step = 0;
    const sock = net.connect({ host: this.host, port: this.port });
    this.sock = sock;
    sock.setNoDelay(true);
    sock.on('connect', () => {
      this.state = 'handshake';
      this.lastIo = Date.now();
      sock.write(encodeCommand(['PING']));
    });
    sock.on('data', (d) => this.onData(d));
    sock.on('error', (e) => this.log('debug', `link to primary ${this.host}:${this.port}: ${e.message}`));
    sock.on('close', () => this.onClose(sock));
  }

  private onClose(sock: net.Socket): void {
    if (sock !== this.sock) return;
    this.sock = null;
    if (this.state === 'stopped') return;
    if (this.state === 'sync') {
      // The dataset is half loaded: our offset means nothing now.
      this.masterReplid = '?';
      this.offset = -1;
      this.log('warning', 'link lost during full sync; the dataset is incomplete until the next sync');
    } else if (this.state === 'connected') {
      this.log('warning', `lost link to primary at offset ${this.offset}; will try to continue`);
    }
    this.state = 'connect';
    const delay = Math.max(Math.min(5000, 100 * 2 ** Math.min(this.attempts++, 6)), this.pausedUntil - Date.now());
    this.reconnectTimer = setTimeout(() => this.connect(), delay);
  }

  private send(argv: string[]): void {
    this.sock?.write(encodeCommand(argv));
  }

  /** Once a second: ACK our offset, and drop a link that has been silent for repl-timeout. */
  cron(): void {
    if (this.state === 'connected') this.send(['REPLCONF', 'ACK', String(this.offset)]);
    if (this.sock && (this.state === 'connected' || this.state === 'sync' || this.state === 'handshake')) {
      if (Date.now() - this.lastIo > this.cfg.replTimeout * 1000) {
        this.log('warning', `primary silent for over ${this.cfg.replTimeout}s; reconnecting`);
        this.sock.destroy();
      }
    }
  }

  private onData(d: Buffer): void {
    this.lastIo = Date.now();
    if (this.state === 'handshake') {
      this.replies.feed(d);
      this.handshake();
      return;
    }
    if (this.state === 'sync') return this.onPayload(d);
    if (this.state === 'connected') this.onStream(d);
  }

  private fail(msg: string): void {
    this.log('warning', `replication handshake failed: ${msg}`);
    this.sock?.destroy();
  }

  private handshake(): void {
    for (;;) {
      const r = this.replies.next();
      if (r === undefined) return;
      if (r instanceof RespErrorValue) return this.fail(r.message);
      const text = r instanceof RespSimpleValue ? r.value : String(r);
      switch (this.step++) {
        case 0:
          this.send(['REPLCONF', 'listening-port', String(this.myPort)]);
          break;
        case 1:
          this.send(['REPLCONF', 'capa', 'eof', 'capa', 'psync2']);
          break;
        case 2:
          this.send(['PSYNC', this.masterReplid, String(this.offset)]);
          break;
        case 3: {
          const [kind, id, off] = text.split(' ');
          if (kind === 'FULLRESYNC') {
            this.pendingFull = { replid: id, offset: Number(off) };
            this.beginFullSync();
            const rest = this.replies.takeRest();
            if (rest.length > 0) this.onPayload(rest);
          } else if (kind === 'CONTINUE') {
            if (id) this.masterReplid = id;
            this.partialSyncs++;
            this.attempts = 0;
            this.state = 'connected';
            this.stream = new RespParser({ allowInline: false, maxBulk: 512 * 1024 * 1024 });
            this.log('info', `partial resync accepted at offset ${this.offset}`);
            const rest = this.replies.takeRest();
            if (rest.length > 0) this.onStream(rest);
          } else {
            this.fail(`unexpected PSYNC reply '${text}'`);
          }
          return;
        }
      }
    }
  }

  private beginFullSync(): void {
    this.state = 'sync';
    this.syncStartedAt = Date.now();
    this.mark = '';
    this.tail = Buffer.alloc(0);
    this.payload = new RespParser({ allowInline: false, maxBulk: 512 * 1024 * 1024 });
    // Clients get -LOADING until the new dataset is complete. FLUSHALL goes to our own log first,
    // so the replica's AOF stays a faithful history.
    this.engine.loading = true;
    this.engine.dispatch(['FLUSHALL'], REPLICATION_CTX);
  }

  private onPayload(d: Buffer): void {
    let data = this.tail.length ? Buffer.concat([this.tail, d]) : d;
    if (this.mark === '') {
      const nl = data.indexOf('\r\n');
      if (nl < 0) {
        this.tail = data;
        return;
      }
      const header = data.toString('latin1', 0, nl);
      if (!header.startsWith('$EOF:') || header.length !== 45) return this.fail(`bad sync payload header '${header.slice(0, 50)}'`);
      this.mark = header.slice(5);
      data = data.subarray(nl + 2);
    }
    const at = data.indexOf(this.mark, 0, 'latin1');
    if (at >= 0) {
      this.applyPayload(data.subarray(0, at));
      const rest = data.subarray(at + this.mark.length);
      this.finishFullSync();
      if (rest.length > 0) this.onStream(rest);
      return;
    }
    // Keep the last 40 bytes back: they may be the start of the end mark.
    const keep = Math.min(data.length, this.mark.length);
    this.applyPayload(data.subarray(0, data.length - keep));
    this.tail = Buffer.from(data.subarray(data.length - keep));
  }

  private applyPayload(b: Buffer): void {
    if (b.length === 0) return;
    const p = this.payload!;
    p.feed(b);
    for (let argv = p.next(); argv !== null; argv = p.next()) this.engine.dispatch(argv, REPLICATION_CTX);
  }

  private finishFullSync(): void {
    const full = this.pendingFull!;
    if (this.payload!.pendingBytes > 0) return this.fail('sync payload ended inside a command');
    this.masterReplid = full.replid;
    this.offset = full.offset;
    this.state = 'connected';
    this.attempts = 0;
    this.fullSyncs++;
    this.engine.loading = false;
    this.stream = new RespParser({ allowInline: false, maxBulk: 512 * 1024 * 1024 });
    this.tail = Buffer.alloc(0);
    this.log('info', `full sync done: ${this.engine.dict.size} keys in ${Date.now() - this.syncStartedAt} ms, offset ${this.offset}`);
    this.send(['REPLCONF', 'ACK', String(this.offset)]);
    this.onFullSyncDone();
  }

  private onStream(d: Buffer): void {
    const p = this.stream!;
    p.feed(d);
    for (;;) {
      let argv: string[] | null;
      try {
        argv = p.next();
      } catch (e) {
        return this.fail(`bad replication stream: ${(e as Error).message}`);
      }
      if (argv === null) return;
      const name = argv[0].toLowerCase();
      this.offset += p.lastLength;
      if (name === 'ping') continue;
      if (name === 'replconf') {
        if (argv[1]?.toLowerCase() === 'getack') this.send(['REPLCONF', 'ACK', String(this.offset)]);
        continue;
      }
      const r = this.engine.dispatch(argv, REPLICATION_CTX);
      if (r instanceof ErrorReply) this.log('warning', `replicated command '${name}' failed: ${r.msg}`);
    }
  }
}
