// Server configuration: defaults, command-line flags, a redis.conf-style file, and CONFIG GET/SET.
import { readFileSync } from 'node:fs';
import { POLICIES, type Policy } from '../core/engine.ts';

export type FsyncPolicy = 'always' | 'everysec' | 'no';

export interface Config {
  port: number;
  bind: string;
  dir: string;
  appendonly: boolean;
  appendfsync: FsyncPolicy;
  autoAofRewritePercentage: number;
  autoAofRewriteMinSize: number;
  aofLoadTruncated: boolean;
  /** Test/drill aid: record the last fsynced offset in appendonly/.synced (simulated power loss). */
  aofDebugSyncMarker: boolean;
  maxmemory: number;
  maxmemoryPolicy: Policy;
  maxmemorySamples: number;
  lfuLogFactor: number;
  lfuDecayTime: number;
  hz: number;
  activeExpire: boolean;
  replicaof: { host: string; port: number } | null;
  replBacklogSize: number;
  /** Disconnect a replica whose unsent output exceeds this (Redis: client-output-buffer-limit replica). */
  replOutputLimit: number;
  replTimeout: number; // seconds
  replPingPeriod: number; // seconds
  protoMaxBulkLen: number;
  maxclients: number;
  loglevel: 'debug' | 'info' | 'warning';
}

export const DEFAULTS: Config = {
  port: 6400,
  bind: '127.0.0.1',
  dir: './data',
  appendonly: true,
  appendfsync: 'everysec',
  autoAofRewritePercentage: 100,
  autoAofRewriteMinSize: 64 * 1024 * 1024,
  aofLoadTruncated: true,
  aofDebugSyncMarker: false,
  maxmemory: 0,
  maxmemoryPolicy: 'noeviction',
  maxmemorySamples: 5,
  lfuLogFactor: 10,
  lfuDecayTime: 1,
  hz: 10,
  activeExpire: true,
  replicaof: null,
  replBacklogSize: 1024 * 1024,
  replOutputLimit: 256 * 1024 * 1024,
  replTimeout: 60,
  replPingPeriod: 10,
  protoMaxBulkLen: 64 * 1024 * 1024,
  maxclients: 10000,
  loglevel: 'info',
};

/** "64mb" → 67108864. Like Redis: k = 1000, kb = 1024, m = 1e6, mb = 2^20, g = 1e9, gb = 2^30. */
export function parseSize(s: string): number {
  const m = /^(\d+)(k|kb|m|mb|g|gb)?$/i.exec(s.trim());
  if (!m) throw new Error(`invalid size '${s}'`);
  const n = Number(m[1]);
  const unit = (m[2] ?? '').toLowerCase();
  const mult: Record<string, number> = { '': 1, k: 1e3, kb: 1024, m: 1e6, mb: 1024 ** 2, g: 1e9, gb: 1024 ** 3 };
  return n * mult[unit];
}

function yesno(s: string): boolean {
  const v = s.toLowerCase();
  if (v === 'yes') return true;
  if (v === 'no') return false;
  throw new Error(`argument must be 'yes' or 'no'`);
}

function int(min: number, max = Number.MAX_SAFE_INTEGER) {
  return (s: string) => {
    const n = Number(s);
    if (!Number.isInteger(n) || n < min || n > max) throw new Error(`argument must be an integer between ${min} and ${max}`);
    return n;
  };
}

function oneOf<T extends string>(values: readonly T[]) {
  return (s: string): T => {
    const v = s.toLowerCase() as T;
    if (!values.includes(v)) throw new Error(`argument must be one of ${values.join(', ')}`);
    return v;
  };
}

interface Param {
  key: keyof Config;
  parse: (s: string) => unknown;
  show: (c: Config) => string;
  /** Can be changed with CONFIG SET at runtime. */
  mutable: boolean;
}

const size = (s: string) => parseSize(s);
const str = (s: string) => s;

function p(name: string, key: keyof Config, parse: (s: string) => unknown, mutable = true, show?: (c: Config) => string): [string, Param] {
  const display = show ?? ((c: Config) => {
    const v = c[key];
    return typeof v === 'boolean' ? (v ? 'yes' : 'no') : String(v);
  });
  return [name, { key, parse, show: display, mutable }];
}

export const PARAMS = new Map<string, Param>([
  p('port', 'port', int(0, 65535), false),
  p('bind', 'bind', str, false),
  p('dir', 'dir', str, false),
  p('appendonly', 'appendonly', yesno, false),
  p('appendfsync', 'appendfsync', oneOf(['always', 'everysec', 'no'] as const)),
  p('auto-aof-rewrite-percentage', 'autoAofRewritePercentage', int(0)),
  p('auto-aof-rewrite-min-size', 'autoAofRewriteMinSize', size),
  p('aof-load-truncated', 'aofLoadTruncated', yesno),
  p('aof-debug-sync-marker', 'aofDebugSyncMarker', yesno, false),
  p('maxmemory', 'maxmemory', size),
  p('maxmemory-policy', 'maxmemoryPolicy', oneOf(POLICIES)),
  p('maxmemory-samples', 'maxmemorySamples', int(1, 64)),
  p('lfu-log-factor', 'lfuLogFactor', int(0)),
  p('lfu-decay-time', 'lfuDecayTime', int(0)),
  p('hz', 'hz', int(1, 500)),
  p('active-expire', 'activeExpire', yesno),
  p(
    'replicaof',
    'replicaof',
    (s: string) => {
      const parts = s.trim().split(/\s+/);
      if (parts.length === 2 && parts[0].toLowerCase() === 'no' && parts[1].toLowerCase() === 'one') return null;
      if (parts.length !== 2) throw new Error('replicaof needs <host> <port>');
      return { host: parts[0], port: int(1, 65535)(parts[1]) };
    },
    false,
    (c) => (c.replicaof ? `${c.replicaof.host} ${c.replicaof.port}` : ''),
  ),
  p('repl-backlog-size', 'replBacklogSize', size, false),
  p('repl-output-limit', 'replOutputLimit', size),
  p('repl-timeout', 'replTimeout', int(1)),
  p('repl-ping-replica-period', 'replPingPeriod', int(1)),
  p('proto-max-bulk-len', 'protoMaxBulkLen', size, false),
  p('maxclients', 'maxclients', int(1)),
  p('loglevel', 'loglevel', oneOf(['debug', 'info', 'warning'] as const)),
]);

export function setParam(cfg: Config, name: string, value: string, runtime: boolean): void {
  const param = PARAMS.get(name.toLowerCase());
  if (!param) throw new Error(`Unknown option or number of arguments for CONFIG SET - '${name}'`);
  if (runtime && !param.mutable) throw new Error(`can't set immutable config '${name}'`);
  try {
    (cfg as unknown as Record<string, unknown>)[param.key] = param.parse(value);
  } catch (e) {
    throw new Error(`Invalid argument '${value}' for CONFIG SET '${name}' - ${(e as Error).message}`);
  }
}

/** Parse a redis.conf-style file: "name value..." per line, # comments. */
export function parseConfigFile(text: string, cfg: Config): void {
  for (const raw of text.split('\n')) {
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    const sp = line.search(/\s/);
    if (sp < 0) throw new Error(`config line needs a value: ${line}`);
    setParam(cfg, line.slice(0, sp), line.slice(sp + 1).trim().replace(/^"(.*)"$/, '$1'), false);
  }
}

/** argv: [configFile] [--name value...] (multi-word values such as --replicaof host port allowed). */
export function parseArgs(argv: string[]): Config {
  const cfg: Config = structuredClone(DEFAULTS);
  let i = 0;
  if (argv[0] && !argv[0].startsWith('--')) {
    parseConfigFile(readFileSync(argv[0], 'utf8'), cfg);
    i = 1;
  }
  for (; i < argv.length; i++) {
    const a = argv[i];
    if (!a.startsWith('--')) throw new Error(`unexpected argument '${a}'`);
    const name = a.slice(2);
    const values: string[] = [];
    while (i + 1 < argv.length && !argv[i + 1].startsWith('--')) values.push(argv[++i]);
    if (values.length === 0) throw new Error(`--${name} needs a value`);
    setParam(cfg, name, values.join(' '), false);
  }
  return cfg;
}
