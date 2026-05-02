// Incremental RESP request parser (client → server) and reply parser (server → client).
//
// The request parser is resumable: it keeps its position inside a multibulk (how many arguments
// are left, the arguments read so far, and the length of the bulk it is waiting for), so a frame
// split across many TCP reads is parsed in time linear in its size, not rescanned per read.
// Limits are checked on the header, before anything is allocated (INV-13).

import { ProtocolError, splitInline } from '../core/inline.ts';

export { ProtocolError, splitInline };

export interface ParserLimits {
  /** Largest bulk string accepted ($<len>). Redis's proto-max-bulk-len defaults to 512 MB; ours to 64 MB. */
  maxBulk: number;
  /** Largest multibulk count accepted (*<n>). Same as Redis: 1024 * 1024. */
  maxArgs: number;
  /** Longest inline command or header line without a CRLF. Same as Redis: 64 KB. */
  maxInline: number;
  /** Accept inline commands ("PING\r\n"). Off for logs and replication streams. */
  allowInline: boolean;
}

export const DEFAULT_LIMITS: ParserLimits = {
  maxBulk: 64 * 1024 * 1024,
  maxArgs: 1024 * 1024,
  maxInline: 64 * 1024,
  allowInline: true,
};

const EMPTY = Buffer.alloc(0);
const CR = 13;
const LF = 10;

export class RespParser {
  private buf: Buffer = EMPTY;
  private pos = 0;
  /** Absolute stream offset of buf[0]. */
  private base = 0;
  /** Big bulk payload being collected without concatenating on every read. */
  private parked: Buffer[] = [];
  private parkedLen = 0;

  // Multibulk state.
  private argc = -1; // arguments still to read; -1 = between commands
  private args: string[] = [];
  private bulkLen = -1; // -1 = waiting for a $ header
  private readonly limits: ParserLimits;

  /** Absolute offset just after the last complete command returned by next(). */
  consumed = 0;
  /** Byte length of the last complete command returned by next(). */
  lastLength = 0;
  private cmdStart = 0;

  constructor(limits: Partial<ParserLimits> = {}) {
    this.limits = { ...DEFAULT_LIMITS, ...limits };
  }

  /**
   * Bytes received but not yet part of a complete command, including bytes already parsed into a
   * half-built command. (My first version counted only unscanned bytes, so a log torn right after
   * a header looked complete. See README, "What I got wrong".)
   */
  get pendingBytes(): number {
    return this.base + this.buf.length + this.parkedLen - this.consumed;
  }

  feed(chunk: Buffer): void {
    if (chunk.length === 0) return;
    // While waiting for a large bulk body, park chunks and concatenate once when it is complete.
    if (this.argc > 0 && this.bulkLen >= 0) {
      const have = this.buf.length - this.pos + this.parkedLen;
      if (have + chunk.length < this.bulkLen + 2 && this.bulkLen > 64 * 1024) {
        this.parked.push(chunk);
        this.parkedLen += chunk.length;
        return;
      }
    }
    if (this.parkedLen > 0) {
      this.parked.unshift(this.buf.subarray(this.pos));
      this.parked.push(chunk);
      this.rebase(Buffer.concat(this.parked));
      this.parked = [];
      this.parkedLen = 0;
    } else if (this.pos >= this.buf.length) {
      this.base += this.buf.length;
      this.buf = chunk;
      this.pos = 0;
    } else {
      this.rebase(Buffer.concat([this.buf.subarray(this.pos), chunk]));
    }
  }

  private rebase(next: Buffer): void {
    this.base += this.pos;
    this.buf = next;
    this.pos = 0;
  }

  /**
   * Return the next complete command as an argv of binary strings, or null if more bytes are
   * needed. Throws ProtocolError on malformed input; the caller must then close the connection,
   * because a byte stream cannot be resynchronised safely.
   */
  next(): string[] | null {
    for (;;) {
      if (this.argc < 0) {
        if (this.pos >= this.buf.length) return null;
        this.cmdStart = this.base + this.pos;
        const first = this.buf[this.pos];
        if (first !== 0x2a /* '*' */) {
          if (!this.limits.allowInline) {
            throw new ProtocolError(`Protocol error: expected '*', got '${printable(first)}'`);
          }
          const inline = this.parseInline();
          if (inline === null) return null;
          if (inline.length === 0) continue; // empty line, like Redis
          return this.complete(inline);
        }
        const n = this.readHeaderInt(1);
        if (n === null) return null;
        if (n > this.limits.maxArgs) throw new ProtocolError('Protocol error: invalid multibulk length');
        if (n <= 0) {
          // *0 and *-1 are empty commands; Redis skips them.
          this.markConsumed();
          continue;
        }
        this.argc = n;
        this.args = [];
        this.bulkLen = -1;
      }
      while (this.argc > 0) {
        if (this.bulkLen < 0) {
          if (this.pos >= this.buf.length) return null;
          const c = this.buf[this.pos];
          if (c !== 0x24 /* '$' */) {
            throw new ProtocolError(`Protocol error: expected '$', got '${printable(c)}'`);
          }
          const len = this.readHeaderInt(1);
          if (len === null) return null;
          if (len < 0 || len > this.limits.maxBulk) throw new ProtocolError('Protocol error: invalid bulk length');
          this.bulkLen = len;
        }
        if (this.buf.length - this.pos < this.bulkLen + 2) return null;
        const end = this.pos + this.bulkLen;
        if (this.buf[end] !== CR || this.buf[end + 1] !== LF) {
          throw new ProtocolError('Protocol error: expected CRLF after bulk string');
        }
        this.args.push(this.buf.toString('latin1', this.pos, end));
        this.pos = end + 2;
        this.bulkLen = -1;
        this.argc--;
      }
      const argv = this.args;
      this.args = [];
      this.argc = -1;
      return this.complete(argv);
    }
  }

  private complete(argv: string[]): string[] {
    this.markConsumed();
    return argv;
  }

  private markConsumed(): void {
    const now = this.base + this.pos;
    this.lastLength = now - this.cmdStart;
    this.consumed = now;
    // Release the buffer once fully consumed, so a long-lived connection does not pin a big chunk.
    if (this.pos >= this.buf.length) {
      this.base += this.buf.length;
      this.buf = EMPTY;
      this.pos = 0;
    }
  }

  /** Parse "<prefix><int>\r\n" at pos. Returns null if the line is incomplete. */
  private readHeaderInt(skip: number): number | null {
    const start = this.pos + skip;
    const nl = this.findCRLF(start);
    if (nl < 0) {
      if (this.buf.length - start > this.limits.maxInline) {
        throw new ProtocolError('Protocol error: too big mbulk count string');
      }
      return null;
    }
    const n = parseStrictInt(this.buf, start, nl);
    if (n === null) {
      throw new ProtocolError(
        this.buf[this.pos] === 0x2a ? 'Protocol error: invalid multibulk length' : 'Protocol error: invalid bulk length',
      );
    }
    this.pos = nl + 2;
    return n;
  }

  /** Index of the CR of the next CRLF at or after `from`, or -1. A lone CR or LF is an error. */
  private findCRLF(from: number): number {
    const i = this.buf.indexOf(CR, from);
    if (i < 0 || i + 1 >= this.buf.length) {
      return -1;
    }
    if (this.buf[i + 1] !== LF) throw new ProtocolError('Protocol error: expected LF after CR');
    return i;
  }

  private parseInline(): string[] | null {
    const nl = this.buf.indexOf(LF, this.pos);
    if (nl < 0) {
      if (this.buf.length - this.pos > this.limits.maxInline) {
        throw new ProtocolError('Protocol error: too big inline request');
      }
      return null;
    }
    let end = nl;
    if (end > this.pos && this.buf[end - 1] === CR) end--;
    const line = this.buf.toString('latin1', this.pos, end);
    this.pos = nl + 1;
    return splitInline(line);
  }
}

function printable(c: number): string {
  return c >= 0x20 && c < 0x7f ? String.fromCharCode(c) : '\\x' + c.toString(16).padStart(2, '0');
}

/** Parse a signed decimal integer from buf[start, end). Only digits with an optional leading '-'. */
function parseStrictInt(buf: Buffer, start: number, end: number): number | null {
  if (end <= start || end - start > 18) return null;
  let i = start;
  let neg = false;
  if (buf[i] === 0x2d) {
    neg = true;
    i++;
    if (i === end) return null;
  }
  let n = 0;
  for (; i < end; i++) {
    const d = buf[i] - 48;
    if (d < 0 || d > 9) return null;
    n = n * 10 + d;
  }
  return neg ? -n : n;
}

// ---------------------------------------------------------------------------------------------
// Reply parser (used by blink-cli, blink-bench, the replica link and the tests).

export class RespErrorValue {
  readonly message: string;
  constructor(message: string) {
    this.message = message;
  }
}
export class RespSimpleValue {
  readonly value: string;
  constructor(value: string) {
    this.value = value;
  }
}
export type RespValue = string | number | bigint | null | RespErrorValue | RespSimpleValue | RespValue[];

const NEED_MORE = Symbol('need-more');

export class ReplyParser {
  private buf: Buffer = EMPTY;
  private pos = 0;

  feed(chunk: Buffer): void {
    if (this.pos >= this.buf.length) {
      this.buf = chunk;
      this.pos = 0;
    } else {
      this.buf = Buffer.concat([this.buf.subarray(this.pos), chunk]);
      this.pos = 0;
    }
  }

  /** Remaining unparsed bytes (e.g. the start of a snapshot payload after +FULLRESYNC). */
  takeRest(): Buffer {
    const rest = this.buf.subarray(this.pos);
    this.buf = EMPTY;
    this.pos = 0;
    return rest;
  }

  /** Next reply, or undefined if incomplete. */
  next(): RespValue | undefined {
    const save = this.pos;
    const v = this.parse();
    if (v === NEED_MORE) {
      this.pos = save;
      return undefined;
    }
    return v;
  }

  private parse(): RespValue | typeof NEED_MORE {
    if (this.pos >= this.buf.length) return NEED_MORE;
    const type = this.buf[this.pos];
    const nl = this.buf.indexOf('\r\n', this.pos);
    if (nl < 0) return NEED_MORE;
    const line = this.buf.toString('latin1', this.pos + 1, nl);
    this.pos = nl + 2;
    switch (type) {
      case 0x2b: // +
        return new RespSimpleValue(line);
      case 0x2d: // -
        return new RespErrorValue(line);
      case 0x3a: {
        // :
        const n = Number(line);
        return Number.isSafeInteger(n) ? n : BigInt(line);
      }
      case 0x24: {
        // $
        const len = Number(line);
        if (len < 0) return null;
        if (this.buf.length - this.pos < len + 2) return NEED_MORE;
        const s = this.buf.toString('latin1', this.pos, this.pos + len);
        this.pos += len + 2;
        return s;
      }
      case 0x2a: {
        // *
        const n = Number(line);
        if (n < 0) return null;
        const arr: RespValue[] = [];
        for (let i = 0; i < n; i++) {
          const v = this.parse();
          if (v === NEED_MORE) return NEED_MORE;
          arr.push(v);
        }
        return arr;
      }
      default:
        throw new ProtocolError(`Protocol error: unexpected reply type '${printable(type)}'`);
    }
  }
}
