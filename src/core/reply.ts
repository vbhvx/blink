// Reply values returned by commands, and their RESP2 encoding.
//
// All strings in Blink are "binary strings": one JS char per byte (latin1). That keeps keys and
// values binary-safe, lets V8 store them as one-byte strings, and means `s.length` is the byte
// length on the wire. This module has no Node imports so the browser playground can use it.

export class Simple {
  readonly s: string;
  constructor(s: string) {
    this.s = s;
  }
}

export class ErrorReply {
  readonly msg: string;
  constructor(msg: string) {
    this.msg = msg;
  }
}

/** `*-1`: a null array (e.g. LPOP key count on a missing key). */
export const NIL_ARRAY: unique symbol = Symbol('nil-array');
/** Reply that the server must not send (e.g. commands from a primary on the replication link). */
export const NO_REPLY: unique symbol = Symbol('no-reply');

export type Reply =
  | string
  | number
  | bigint
  | null
  | Simple
  | ErrorReply
  | typeof NIL_ARRAY
  | typeof NO_REPLY
  | Reply[];

export const OK = new Simple('OK');
export const PONG = new Simple('PONG');

export const err = (msg: string): ErrorReply => new ErrorReply(msg);

export const E = {
  syntax: err('ERR syntax error'),
  notInt: err('ERR value is not an integer or out of range'),
  wrongType: err('WRONGTYPE Operation against a key holding the wrong kind of value'),
  overflow: err('ERR increment or decrement would overflow'),
  oom: err("OOM command not allowed when used memory > 'maxmemory'."),
  readonly: err("READONLY You can't write against a read only replica."),
  loading: err('LOADING Blink is loading the dataset in memory'),
  noKey: err('ERR no such key'),
  outOfRange: err('ERR index out of range'),
  hashNotInt: err('ERR hash value is not an integer'),
} as const;

export function wrongArity(name: string): ErrorReply {
  return err(`ERR wrong number of arguments for '${name.toLowerCase()}' command`);
}

/** Encode one reply as a RESP2 binary string. */
export function encodeReply(r: Reply): string {
  if (typeof r === 'string') return '$' + r.length + '\r\n' + r + '\r\n';
  if (typeof r === 'number') return ':' + r + '\r\n';
  if (r === null) return '$-1\r\n';
  if (r instanceof Simple) return '+' + r.s + '\r\n';
  if (r instanceof ErrorReply) return '-' + r.msg + '\r\n';
  if (Array.isArray(r)) {
    let out = '*' + r.length + '\r\n';
    for (let i = 0; i < r.length; i++) out += encodeReply(r[i]);
    return out;
  }
  if (typeof r === 'bigint') return ':' + r.toString() + '\r\n';
  if (r === NIL_ARRAY) return '*-1\r\n';
  if (r === NO_REPLY) return '';
  throw new Error('unencodable reply');
}

/** Encode a command (array of bulk strings) as RESP. Used for the log and replication stream. */
export function encodeCommand(argv: readonly string[]): string {
  let out = '*' + argv.length + '\r\n';
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    out += '$' + a.length + '\r\n' + a + '\r\n';
  }
  return out;
}

/** Convert a JS (UTF-16) string to a binary string of its UTF-8 bytes. */
export function utf8ToBinary(s: string): string {
  // Fast path: pure ASCII is already its own UTF-8.
  let ascii = true;
  for (let i = 0; i < s.length; i++) {
    if (s.charCodeAt(i) > 0x7f) {
      ascii = false;
      break;
    }
  }
  if (ascii) return s;
  const bytes = new TextEncoder().encode(s);
  let out = '';
  for (let i = 0; i < bytes.length; i++) out += String.fromCharCode(bytes[i]);
  return out;
}

/** Convert a binary string holding UTF-8 bytes back to a JS string (lossy for invalid UTF-8). */
export function binaryToUtf8(s: string): string {
  let ascii = true;
  for (let i = 0; i < s.length; i++) {
    if (s.charCodeAt(i) > 0x7f) {
      ascii = false;
      break;
    }
  }
  if (ascii) return s;
  const bytes = new Uint8Array(s.length);
  for (let i = 0; i < s.length; i++) bytes[i] = s.charCodeAt(i) & 0xff;
  return new TextDecoder().decode(bytes);
}
