// The TCP server: connections, the end-of-tick flush (group commit), server-level commands, INFO
// and the periodic cron (active expiry, fsync, replication pings/ACKs, auto-rewrite).
//
// Reply release rule (INV-6): commands only *queue* replies. Once per event-loop turn, flush()
// writes the log (and fsyncs under `always`) and only then writes the queued replies to sockets.

import net from 'node:net';
import { createEngine } from '../core/commands.ts';
import { F, type Command, type Ctx, type Engine, type Handler, type ClientInfo } from '../core/engine.ts';
import { encodeCommand, encodeReply, err, NO_REPLY, OK, Simple, type Reply } from '../core/reply.ts';
import { globMatch } from '../core/glob.ts';
import { Aof } from './aof.ts';
import { PARAMS, setParam, type Config } from './config.ts';
import { RespParser, ProtocolError } from './resp.ts';
import { ReplicaLink, ReplicationPrimary, type ReplicaPeer } from './replication.ts';

export const VERSION = '0.1.0';
const HIGH_WATER = 8 * 1024 * 1024; // pause reading from a client whose replies are not being read

let nextClientId = 1;

export class Conn implements ClientInfo {
  readonly id = nextClientId++;
  name = '';
  readonly sock: net.Socket;
  readonly parser: RespParser;
  readonly ctx: Ctx;
  readonly addr: string;
  readonly createdAt = Date.now();
  out = '';
  blocked = false;
  closing = false;
  paused = false;
  lastCmd = '';
  /** Set when this connection issued PSYNC and became a replica of ours. */
  peer: ReplicaPeer | null = null;
  listeningPort = 0;

  constructor(sock: net.Socket, maxBulk: number) {
    this.sock = sock;
    this.parser = new RespParser({ maxBulk });
    this.ctx = { origin: 'client', client: this };
    this.addr = `${sock.remoteAddress}:${sock.remotePort}`;
  }
}

export type LogLevel = 'debug' | 'info' | 'warning';

export class BlinkServer {
  readonly cfg: Config;
  readonly engine: Engine;
  aof: Aof | null = null;
  readonly primary: ReplicationPrimary;
  link: ReplicaLink | null = null;
  private server: net.Server | null = null;
  readonly conns = new Set<Conn>();
  private readonly dirty = new Set<Conn>();
  private flushScheduled = false;
  private timers: NodeJS.Timeout[] = [];
  readonly startedAt = Date.now();
  private stopping = false;
  stats = { connections: 0, rejected: 0, protocolErrors: 0, netInput: 0, netOutput: 0, opsPerSec: 0 };
  private opsSample = { at: performance.now(), commands: 0 };
  private lastPing = Date.now();
  peakMemory = 0;
  lastSaveAt = Math.floor(Date.now() / 1000);

  constructor(cfg: Config) {
    this.cfg = cfg;
    this.engine = createEngine({
      maxmemory: cfg.maxmemory,
      policy: cfg.maxmemoryPolicy,
      samples: cfg.maxmemorySamples,
      lfuLogFactor: cfg.lfuLogFactor,
      lfuDecayTime: cfg.lfuDecayTime,
    });
    this.primary = new ReplicationPrimary(this.engine, cfg, this.log);
    for (const c of serverCommands(this)) this.engine.register(c);
  }

  log = (level: LogLevel, msg: string): void => {
    const order = { debug: 0, info: 1, warning: 2 };
    if (order[level] < order[this.cfg.loglevel]) return;
    const role = this.engine?.isReplica ? 'S' : 'M';
    const mark = level === 'warning' ? '#' : level === 'info' ? '*' : '.';
    process.stdout.write(`${process.pid}:${role} ${new Date().toISOString()} ${mark} ${msg}\n`);
  };

  // --- Lifecycle --------------------------------------------------------------------------------

  async start(): Promise<void> {
    if (this.cfg.appendonly) {
      this.aof = new Aof(this.cfg, this.log);
      const r = this.aof.open(this.engine);
      this.log(
        'info',
        `loaded ${r.commands} commands from ${r.files} file(s), ${r.bytes} bytes in ${r.ms.toFixed(0)} ms: ${this.engine.dict.size} keys` +
          (r.truncatedBytes ? ` (torn tail of ${r.truncatedBytes} bytes removed)` : '') +
          (r.errors ? ` (${r.errors} commands returned errors)` : ''),
      );
    }
    this.engine.onEffect = (argv) => this.propagate(argv);
    await new Promise<void>((resolve, reject) => {
      const srv = net.createServer((sock) => this.accept(sock));
      srv.once('error', reject);
      srv.listen(this.cfg.port, this.cfg.bind, () => {
        srv.off('error', reject);
        resolve();
      });
      this.server = srv;
    });
    this.log('info', `Blink ${VERSION} ready on ${this.cfg.bind}:${this.cfg.port} (pid ${process.pid}, appendonly ${this.cfg.appendonly ? this.cfg.appendfsync : 'off'})`);
    if (this.cfg.replicaof) this.becomeReplica(this.cfg.replicaof.host, this.cfg.replicaof.port);
    this.timers.push(setInterval(() => this.cron(), Math.max(1, Math.round(1000 / this.cfg.hz))));
    this.timers.push(setInterval(() => this.cronSecond(), 1000));
  }

  /** Graceful stop: flush and fsync the log, close sockets. */
  async stop(): Promise<void> {
    if (this.stopping) return;
    this.stopping = true;
    for (const t of this.timers) clearInterval(t);
    this.link?.stop();
    this.flush();
    this.aof?.close();
    for (const c of this.conns) c.sock.destroy();
    await new Promise<void>((r) => (this.server ? this.server.close(() => r()) : r()));
  }

  // --- Connections ------------------------------------------------------------------------------

  private accept(sock: net.Socket): void {
    if (this.conns.size >= this.cfg.maxclients) {
      this.stats.rejected++;
      sock.end('-ERR max number of clients reached\r\n');
      return;
    }
    sock.setNoDelay(true);
    const c = new Conn(sock, this.cfg.protoMaxBulkLen);
    this.conns.add(c);
    this.stats.connections++;
    sock.on('data', (chunk) => {
      this.stats.netInput += chunk.length;
      c.parser.feed(chunk);
      this.processInput(c);
    });
    sock.on('drain', () => {
      if (c.paused) {
        c.paused = false;
        sock.resume();
        this.processInput(c);
      }
    });
    sock.on('error', () => {});
    sock.on('close', () => {
      this.conns.delete(c);
      this.dirty.delete(c);
      if (c.peer) this.primary.removePeer(c.peer);
    });
  }

  processInput(c: Conn): void {
    while (!c.blocked && !c.closing && !c.paused) {
      let argv: string[] | null;
      try {
        argv = c.parser.next();
      } catch (e) {
        if (!(e instanceof ProtocolError)) throw e;
        this.stats.protocolErrors++;
        this.log('debug', `protocol error from ${c.addr}: ${e.message}`);
        this.queue(c, err('ERR ' + e.message));
        c.closing = true;
        break;
      }
      if (argv === null) break;
      this.execute(c, argv);
      // Count replies still queued for this turn as well as bytes the socket has not sent:
      // replies only reach the socket at the end-of-turn flush. (Checking only the socket was
      // my first version; a single pipelined burst could buffer hundreds of MB. See README.)
      if (c.out.length + c.sock.writableLength > HIGH_WATER) {
        c.paused = true;
        c.sock.pause();
      }
    }
  }

  private execute(c: Conn, argv: string[]): void {
    c.lastCmd = argv[0].toLowerCase();
    let r: Reply | Promise<Reply>;
    try {
      r = this.engine.dispatch(argv, c.ctx);
    } catch (e) {
      this.log('warning', `command ${argv[0]} threw: ${(e as Error).stack}`);
      r = err('ERR internal error: ' + (e as Error).message);
    }
    if (r instanceof Promise) {
      c.blocked = true;
      r.then(
        (v) => this.unblock(c, v),
        (e: Error) => this.unblock(c, err('ERR ' + e.message)),
      );
      return;
    }
    this.queue(c, r);
  }

  private unblock(c: Conn, r: Reply): void {
    c.blocked = false;
    this.queue(c, r);
    this.processInput(c);
  }

  queue(c: Conn, r: Reply): void {
    if (r === NO_REPLY) return;
    c.out += encodeReply(r);
    this.dirty.add(c);
    this.scheduleFlush();
  }

  scheduleFlush(): void {
    if (this.flushScheduled) return;
    this.flushScheduled = true;
    setImmediate(() => this.flush());
  }

  /** Once per event-loop turn: log first (write, maybe fsync), then release the replies. */
  flush(): void {
    this.flushScheduled = false;
    if (this.aof) {
      try {
        this.aof.flush();
      } catch (e) {
        // If the log cannot be written we must not acknowledge anything: stop. (Redis does the
        // same under appendfsync always.)
        this.log('warning', `FATAL: cannot write the append-only file: ${(e as Error).message}`);
        process.exit(1);
      }
    }
    for (const c of this.dirty) {
      if (c.out.length > 0) {
        this.stats.netOutput += c.out.length;
        c.sock.write(c.out, 'latin1');
        c.out = '';
      }
      if (c.closing) c.sock.end();
      else if (c.paused && c.sock.writableLength <= HIGH_WATER) {
        // Paused on queued replies, but the socket took them: carry on next turn.
        c.paused = false;
        c.sock.resume();
        setImmediate(() => this.processInput(c));
      }
    }
    this.dirty.clear();
  }

  // --- Effects: log + replication ---------------------------------------------------------------

  private propagate(argv: string[]): void {
    const enc = encodeCommand(argv);
    if (this.aof) this.aof.append(enc);
    if (!this.engine.isReplica) this.primary.feed(enc);
    this.scheduleFlush();
  }

  // --- Cron -------------------------------------------------------------------------------------

  private cron(): void {
    if (this.cfg.activeExpire) {
      // 25% of each period, like Redis's slow cycle.
      this.engine.activeExpireCycle(250 / this.cfg.hz);
    }
    if (this.engine.usedMemory > this.peakMemory) this.peakMemory = this.engine.usedMemory;
    if (this.aof?.shouldAutoRewrite()) this.aof.startRewrite(this.engine);
    const now = performance.now();
    if (now - this.opsSample.at >= 1000) {
      this.stats.opsPerSec = Math.round(((this.engine.stats.commands - this.opsSample.commands) * 1000) / (now - this.opsSample.at));
      this.opsSample = { at: now, commands: this.engine.stats.commands };
    }
  }

  private cronSecond(): void {
    this.aof?.tickEverysec();
    this.link?.cron();
    if (!this.engine.isReplica && Date.now() - this.lastPing >= this.cfg.replPingPeriod * 1000) {
      this.lastPing = Date.now();
      this.primary.ping();
      this.scheduleFlush();
    }
  }

  // --- Replication role changes -------------------------------------------------------------

  becomeReplica(host: string, port: number): void {
    if (this.link) this.link.stop();
    for (const p of [...this.primary.peers]) this.primary.drop(p, 'this node became a replica');
    this.engine.isReplica = true;
    this.cfg.replicaof = { host, port };
    this.link = new ReplicaLink(this.engine, this.cfg, this.log, host, port, this.cfg.port);
    this.link.onFullSyncDone = () => {
      // The log now holds FLUSHALL + the whole payload; compact it in the background.
      if (this.aof && !this.aof.rewriting) this.aof.startRewrite(this.engine);
    };
    this.link.start();
    this.log('info', `replicating from ${host}:${port}`);
  }

  becomePrimary(): void {
    if (!this.link) return;
    const offset = Math.max(0, this.link.offset);
    this.link.stop();
    this.link = null;
    this.engine.isReplica = false;
    this.cfg.replicaof = null;
    this.primary.reset(offset);
    this.log('info', `promoted to primary with new replication id ${this.primary.replid}`);
  }

  // --- INFO -------------------------------------------------------------------------------------

  info(section: string): string {
    const e = this.engine;
    const s = section.toLowerCase();
    const sections: [string, Record<string, string | number>][] = [];
    const want = (name: string) => s === '' || s === 'all' || s === 'default' || s === 'everything' || s === name;
    const mem = process.memoryUsage();
    if (want('server')) {
      sections.push([
        'Server',
        {
          blink_version: VERSION,
          redis_version: '7.2.0', // reported for clients that gate features on it; see docs/PROTOCOL.md
          redis_mode: 'standalone',
          os: `${process.platform} ${process.arch}`,
          runtime: `node ${process.versions.node}`,
          process_id: process.pid,
          tcp_port: this.cfg.port,
          uptime_in_seconds: Math.floor((Date.now() - this.startedAt) / 1000),
          hz: this.cfg.hz,
        },
      ]);
    }
    if (want('clients')) {
      let blocked = 0;
      for (const c of this.conns) if (c.blocked) blocked++;
      sections.push(['Clients', { connected_clients: this.conns.size - this.primary.peers.size, blocked_clients: blocked, maxclients: this.cfg.maxclients }]);
    }
    if (want('memory')) {
      sections.push([
        'Memory',
        {
          used_memory: e.usedMemory,
          used_memory_human: human(e.usedMemory),
          used_memory_peak: this.peakMemory,
          used_memory_peak_human: human(this.peakMemory),
          maxmemory: e.opts.maxmemory,
          maxmemory_human: human(e.opts.maxmemory),
          maxmemory_policy: e.opts.policy,
          maxmemory_samples: e.opts.samples,
          used_memory_note: 'logical estimate (keys + values + per-entry overhead), see README',
          process_heap_used: mem.heapUsed,
          process_heap_used_human: human(mem.heapUsed),
          process_rss: mem.rss,
          process_rss_human: human(mem.rss),
        },
      ]);
    }
    if (want('persistence')) {
      sections.push([
        'Persistence',
        {
          loading: e.loading ? 1 : 0,
          ...(this.aof ? this.aof.info() : { aof_enabled: 0 }),
          rdb_note: 'no RDB; snapshots are AOF base files',
        },
      ]);
    }
    if (want('stats')) {
      sections.push([
        'Stats',
        {
          total_connections_received: this.stats.connections,
          rejected_connections: this.stats.rejected,
          total_commands_processed: e.stats.commands,
          instantaneous_ops_per_sec: this.stats.opsPerSec,
          total_net_input_bytes: this.stats.netInput,
          total_net_output_bytes: this.stats.netOutput,
          keyspace_hits: e.stats.hits,
          keyspace_misses: e.stats.misses,
          expired_keys: e.stats.expiredKeys,
          expired_keys_active: e.stats.expiredByActive,
          evicted_keys: e.stats.evictedKeys,
          oom_rejections: e.stats.oomRejections,
          protocol_errors: this.stats.protocolErrors,
          sync_full: this.primary.fullSyncs,
          sync_partial_ok: this.primary.partialSyncsOk,
          sync_partial_err: this.primary.partialSyncsErr,
        },
      ]);
    }
    if (want('replication')) {
      const r: Record<string, string | number> = {};
      if (e.isReplica && this.link) {
        const l = this.link;
        Object.assign(r, {
          role: 'slave',
          master_host: l.host,
          master_port: l.port,
          master_link_status: l.state === 'connected' ? 'up' : 'down',
          master_link_state: l.state,
          master_last_io_seconds_ago: Math.floor((Date.now() - l.lastIo) / 1000),
          master_sync_in_progress: l.state === 'sync' ? 1 : 0,
          slave_repl_offset: l.offset,
          slave_read_only: 1,
          master_replid: l.masterReplid,
          master_repl_offset: l.offset,
          full_syncs: l.fullSyncs,
          partial_syncs: l.partialSyncs,
        });
      } else {
        r.role = 'master';
        r.connected_slaves = this.primary.peers.size;
        let i = 0;
        for (const p of this.primary.peers) {
          const ip = p.addr.replace(/:\d+$/, '').replace(/^::ffff:/, '');
          r[`slave${i++}`] = `ip=${ip},port=${p.listeningPort},state=${p.state},offset=${p.ackOffset},lag=${Math.floor((Date.now() - p.ackTime) / 1000)}`;
        }
        Object.assign(r, {
          master_replid: this.primary.replid,
          master_repl_offset: this.primary.offset,
          repl_backlog_active: 1,
          repl_backlog_size: this.primary.backlog.size,
          repl_backlog_first_byte_offset: this.primary.backlog.startOffset,
          repl_backlog_histlen: this.primary.backlog.histlen,
        });
      }
      sections.push(['Replication', r]);
    }
    if (want('keyspace')) {
      sections.push(['Keyspace', e.dict.size > 0 ? { db0: `keys=${e.dict.size},expires=${e.keysWithTtl()},avg_ttl=0` } : {}]);
    }
    return sections.map(([name, kv]) => `# ${name}\r\n` + Object.entries(kv).map(([k, v]) => `${k}:${v}\r\n`).join('')).join('\r\n');
  }
}

function human(n: number): string {
  if (n < 1024) return `${n}B`;
  const units = ['K', 'M', 'G', 'T'];
  let v = n;
  let u = -1;
  while (v >= 1024 && u < units.length - 1) {
    v /= 1024;
    u++;
  }
  return `${v.toFixed(2)}${units[u]}`;
}

// --- Server-level commands ------------------------------------------------------------------------

function connOf(ctx: Ctx): Conn | null {
  return ctx.client instanceof Conn ? ctx.client : null;
}

function serverCommands(s: BlinkServer): Command[] {
  const c = (name: string, arity: number, flags: number, fn: Handler): Command => ({ name, arity, flags, fn, firstKey: 0, lastKey: 0, step: 0 });
  const A = F.ADMIN | F.LOADING_OK;
  return [
    c('info', -1, F.LOADING_OK, (_e, argv) => s.info(argv[1] ?? '')),
    c('quit', -1, F.LOADING_OK, (_e, _argv, ctx) => {
      const conn = connOf(ctx);
      if (conn) conn.closing = true;
      return OK;
    }),
    c('hello', -1, F.LOADING_OK, (_e, argv, ctx) => {
      if (argv.length > 1 && argv[1] !== '2') return err('NOPROTO sorry, this protocol version is not supported');
      const conn = connOf(ctx);
      for (let i = 2; i < argv.length; i++) {
        if (argv[i].toUpperCase() === 'SETNAME' && conn && i + 1 < argv.length) conn.name = argv[++i];
        else if (argv[i].toUpperCase() === 'AUTH') return err('ERR AUTH is not supported by Blink');
      }
      return ['server', 'blink', 'version', VERSION, 'proto', 2, 'id', conn?.id ?? 0, 'mode', 'standalone', 'role', s.engine.isReplica ? 'replica' : 'master', 'modules', []];
    }),
    c('client', -2, F.LOADING_OK, (_e, argv, ctx) => {
      const conn = connOf(ctx);
      switch (argv[1].toUpperCase()) {
        case 'ID':
          return conn?.id ?? 0;
        case 'SETNAME':
          if (argv.length !== 3) return err("ERR wrong number of arguments for 'client|setname' command");
          if (/\s/.test(argv[2])) return err('ERR Client names cannot contain spaces, newlines or special characters.');
          if (conn) conn.name = argv[2];
          return OK;
        case 'GETNAME':
          return conn?.name ? conn.name : null;
        case 'SETINFO':
          return OK;
        case 'KILL': {
          // Only the TYPE form: CLIENT KILL TYPE master | replica | slave
          if (argv.length !== 4 || argv[2].toUpperCase() !== 'TYPE') return err('ERR Blink supports only CLIENT KILL TYPE master|replica');
          const t = argv[3].toLowerCase();
          if (t === 'master') return s.link?.disconnect() ? 1 : 0;
          if (t === 'replica' || t === 'slave') {
            const peers = [...s.primary.peers];
            for (const p of peers) s.primary.drop(p, 'CLIENT KILL');
            return peers.length;
          }
          return err(`ERR Unknown client type '${argv[3]}'`);
        }
        case 'LIST':
        case 'INFO': {
          const list = argv[1].toUpperCase() === 'INFO' && conn ? [conn] : [...s.conns];
          return list.map((x) => `id=${x.id} addr=${x.addr} name=${x.name} age=${Math.floor((Date.now() - x.createdAt) / 1000)} flags=${x.peer ? 'S' : 'N'} cmd=${x.lastCmd}\n`).join('');
        }
        default:
          return err(`ERR unknown subcommand '${argv[1]}'. Try CLIENT HELP.`);
      }
    }),
    c('command', -1, F.LOADING_OK, (e, argv) => {
      const info = (cmd: Command): Reply => [
        cmd.name,
        cmd.arity,
        [
          ...(cmd.flags & F.WRITE ? [new Simple('write')] : [new Simple('readonly')]),
          ...(cmd.flags & F.DENYOOM ? [new Simple('denyoom')] : []),
          ...(cmd.flags & F.FAST ? [new Simple('fast')] : []),
          ...(cmd.flags & F.ADMIN ? [new Simple('admin')] : []),
          ...(cmd.flags & F.LOADING_OK ? [new Simple('loading')] : []),
        ],
        cmd.firstKey,
        cmd.lastKey,
        cmd.step,
      ];
      const sub = (argv[1] ?? '').toUpperCase();
      if (sub === '') return [...e.commands.values()].map(info);
      if (sub === 'COUNT') return e.commands.size;
      if (sub === 'DOCS') return [];
      if (sub === 'INFO') return argv.slice(2).map((n) => (e.commands.has(n.toLowerCase()) ? info(e.commands.get(n.toLowerCase())!) : null));
      return err(`ERR unknown subcommand '${argv[1]}'. Try COMMAND HELP.`);
    }),
    c('config', -2, A, (e, argv) => {
      const sub = argv[1].toUpperCase();
      if (sub === 'GET') {
        if (argv.length < 3) return err("ERR wrong number of arguments for 'config|get' command");
        const out: string[] = [];
        for (const [name, p] of PARAMS) {
          if (argv.slice(2).some((pat) => globMatch(pat.toLowerCase(), name))) out.push(name, p.show(s.cfg));
        }
        return out;
      }
      if (sub === 'SET') {
        if (argv.length < 4 || argv.length % 2 !== 0) return err("ERR wrong number of arguments for 'config|set' command");
        try {
          for (let i = 2; i < argv.length; i += 2) setParam(s.cfg, argv[i], argv[i + 1], true);
        } catch (x) {
          return err('ERR ' + (x as Error).message);
        }
        e.opts.maxmemory = s.cfg.maxmemory;
        e.opts.policy = s.cfg.maxmemoryPolicy;
        e.opts.samples = s.cfg.maxmemorySamples;
        e.opts.lfuLogFactor = s.cfg.lfuLogFactor;
        e.opts.lfuDecayTime = s.cfg.lfuDecayTime;
        if (e.opts.maxmemory > 0 && !e.isReplica) e.evictIfNeeded();
        return OK;
      }
      if (sub === 'RESETSTAT') {
        for (const k of Object.keys(e.stats) as (keyof typeof e.stats)[]) e.stats[k] = 0;
        return OK;
      }
      return err(`ERR unknown subcommand '${argv[1]}'. Try CONFIG GET, CONFIG SET or CONFIG RESETSTAT.`);
    }),
    c('debug', -2, A, (e, argv) => {
      switch (argv[1].toUpperCase()) {
        case 'DIGEST':
          return e.digest();
        case 'SLEEP': {
          const ms = Number(argv[2] ?? 0) * 1000;
          Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
          return OK;
        }
        case 'REPLICA-PAUSE':
          if (!s.link) return err('ERR not a replica');
          s.link.pause(Number(argv[2] ?? 1000));
          return OK;
        case 'SET-ACTIVE-EXPIRE':
          s.cfg.activeExpire = argv[2] === '1';
          return OK;
        default:
          return err(`ERR unknown subcommand '${argv[1]}'. Try DEBUG DIGEST, DEBUG SLEEP or DEBUG SET-ACTIVE-EXPIRE.`);
      }
    }),
    c('bgrewriteaof', 1, A, (e) => {
      if (!s.aof) return err('ERR appendonly is off');
      if (!s.aof.startRewrite(e, (x) => (x ? undefined : (s.lastSaveAt = Math.floor(Date.now() / 1000))))) {
        return err('ERR Background append only file rewriting already in progress');
      }
      return new Simple('Background append only file rewriting started');
    }),
    c('bgsave', -1, A, () => err('ERR Blink has no RDB snapshots; use BGREWRITEAOF')),
    c('save', 1, A, () => err('ERR Blink has no RDB snapshots; use BGREWRITEAOF')),
    c('lastsave', 1, F.LOADING_OK, () => s.lastSaveAt),
    c('shutdown', -1, A, () => {
      s.log('info', 'SHUTDOWN requested: flushing the log and exiting');
      void s.stop().then(() => process.exit(0));
      return NO_REPLY;
    }),
    c('replicaof', 3, A, (_e, argv) => replicaof(s, argv)),
    c('slaveof', 3, A, (_e, argv) => replicaof(s, argv)),
    c('role', 1, F.LOADING_OK, (e) => {
      if (e.isReplica && s.link) {
        return ['slave', s.link.host, s.link.port, s.link.state === 'connecting' ? 'connecting' : s.link.state, s.link.offset];
      }
      return [
        'master',
        s.primary.offset,
        [...s.primary.peers].map((p) => [p.addr.replace(/:\d+$/, '').replace(/^::ffff:/, ''), String(p.listeningPort), String(p.ackOffset)]),
      ];
    }),
    c('replconf', -2, A, (_e, argv, ctx) => {
      const conn = connOf(ctx);
      const sub = argv[1].toLowerCase();
      if (sub === 'ack') {
        if (conn?.peer) s.primary.ack(conn.peer, Number(argv[2]));
        return NO_REPLY;
      }
      if (sub === 'listening-port' && conn) conn.listeningPort = Number(argv[2]);
      return OK;
    }),
    c('psync', 3, A, (e, argv, ctx) => psync(s, e, ctx, argv[1], Number(argv[2]))),
    c('sync', 1, A, (e, _argv, ctx) => psync(s, e, ctx, '?', -1)),
    c('wait', 3, F.LOADING_OK, (e, argv) => {
      if (e.isReplica) return err('ERR WAIT cannot be used with replica instances.');
      const n = Number(argv[1]);
      const t = Number(argv[2]);
      if (!Number.isInteger(n) || !Number.isInteger(t) || t < 0) return err('ERR value is not an integer or out of range');
      return s.primary.wait(n, t);
    }),
  ];
}

function replicaof(s: BlinkServer, argv: string[]): Reply {
  if (argv[1].toLowerCase() === 'no' && argv[2].toLowerCase() === 'one') {
    if (s.engine.isReplica) s.becomePrimary();
    return OK;
  }
  const port = Number(argv[2]);
  if (!Number.isInteger(port) || port < 1 || port > 65535) return err('ERR Invalid master port');
  if (s.link && s.link.host === argv[1] && s.link.port === port) return new Simple('OK Already connected to specified master');
  s.becomeReplica(argv[1], port);
  return OK;
}

function psync(s: BlinkServer, e: Engine, ctx: Ctx, replid: string, offset: number): Reply {
  const conn = connOf(ctx);
  if (!conn) return err('ERR PSYNC needs a connection');
  if (e.isReplica) return err('ERR Blink replicas do not accept replicas of their own (no chained replication)');
  if (!Number.isInteger(offset)) return err('ERR value is not an integer or out of range');
  // Anything already queued for this connection (e.g. +OK to REPLCONF) must go out first.
  s.flush();
  conn.peer = {
    id: conn.id,
    sock: conn.sock,
    addr: conn.addr,
    listeningPort: conn.listeningPort,
    state: 'wait_bgsave',
    pending: [],
    pendingBytes: 0,
    ackOffset: 0,
    ackTime: Date.now(),
    fullSyncs: 0,
  };
  s.primary.psync(conn.peer, replid, offset);
  return NO_REPLY;
}
