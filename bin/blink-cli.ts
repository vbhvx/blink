#!/usr/bin/env node
// blink-cli: a small redis-cli-style client.
//   blink-cli [-h host] [-p port] [--raw] [cmd args...]
// With no command it starts a REPL. With stdin piped and no command, each line is one command.
import net from 'node:net';
import readline from 'node:readline';
import { ReplyParser, RespErrorValue, RespSimpleValue, splitInline, type RespValue } from '../src/server/resp.ts';
import { encodeCommand, utf8ToBinary } from '../src/core/reply.ts';

let host = '127.0.0.1';
let port = 6400;
let raw = !process.stdout.isTTY;
const rest: string[] = [];
const argv = process.argv.slice(2);
for (let i = 0; i < argv.length; i++) {
  const a = argv[i];
  if (a === '-h' && i + 1 < argv.length) host = argv[++i];
  else if (a === '-p' && i + 1 < argv.length) port = Number(argv[++i]);
  else if (a === '--raw') raw = true;
  else if (a === '--no-raw') raw = false;
  else if (a === '--help') {
    process.stdout.write('Usage: blink-cli [-h host] [-p port] [--raw|--no-raw] [command [arg ...]]\n');
    process.exit(0);
  } else {
    rest.push(...argv.slice(i));
    break;
  }
}

/** Quote a binary string the way redis-cli does: printable ASCII as is, the rest escaped. */
export function quote(s: string): string {
  let out = '"';
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i);
    const ch = s[i];
    if (ch === '\\' || ch === '"') out += '\\' + ch;
    else if (ch === '\n') out += '\\n';
    else if (ch === '\r') out += '\\r';
    else if (ch === '\t') out += '\\t';
    else if (c >= 0x20 && c < 0x7f) out += ch;
    else out += '\\x' + c.toString(16).padStart(2, '0');
  }
  return out + '"';
}

export function format(v: RespValue, indent = 0): string {
  if (v instanceof RespSimpleValue) return v.value;
  if (v instanceof RespErrorValue) return `(error) ${v.message}`;
  if (typeof v === 'number' || typeof v === 'bigint') return `(integer) ${v}`;
  if (v === null) return '(nil)';
  if (typeof v === 'string') return quote(v);
  if (v.length === 0) return '(empty array)';
  const width = String(v.length).length;
  return v
    .map((item, i) => {
      const label = `${String(i + 1).padStart(width)}) `;
      const body = format(item, indent + label.length);
      return (i === 0 ? '' : ' '.repeat(indent)) + label + body;
    })
    .join('\n');
}

function formatRaw(v: RespValue): string {
  if (v instanceof RespSimpleValue) return v.value;
  if (v instanceof RespErrorValue) return `(error) ${v.message}`;
  if (v === null) return '';
  if (Array.isArray(v)) return v.map(formatRaw).join('\n');
  return String(v);
}

class Connection {
  private sock!: net.Socket;
  private parser = new ReplyParser();
  private waiting: { resolve: (v: RespValue) => void; reject: (e: Error) => void }[] = [];

  connect(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.sock = net.connect({ host, port }, () => resolve());
      this.sock.setNoDelay(true);
      this.sock.once('error', reject);
      this.sock.on('data', (d) => {
        this.parser.feed(d);
        for (let v = this.parser.next(); v !== undefined; v = this.parser.next()) this.waiting.shift()?.resolve(v);
      });
      this.sock.on('close', () => {
        for (const w of this.waiting.splice(0)) w.reject(new Error('Server closed the connection'));
      });
    });
  }

  send(args: string[]): Promise<RespValue> {
    return new Promise((resolve, reject) => {
      if (this.sock.destroyed) return reject(new Error('connection closed'));
      this.waiting.push({ resolve, reject });
      this.sock.write(Buffer.from(encodeCommand(args.map(utf8ToBinary)), 'latin1'));
    });
  }

  close(): void {
    this.sock.end();
  }
}

const HELP = `blink-cli: type commands as you would in redis-cli, e.g.
  SET greeting "hello world" EX 60
  GET greeting
  INFO replication
Local commands: HELP, CLEAR, EXIT/QUIT. Supported server commands: COMMAND, or docs/PROTOCOL.md.`;

async function main(): Promise<void> {
  const conn = new Connection();
  try {
    await conn.connect();
  } catch (e) {
    process.stderr.write(`Could not connect to Blink at ${host}:${port}: ${(e as Error).message}\n`);
    process.exit(1);
  }
  const show = (v: RespValue) => process.stdout.write((raw ? formatRaw(v) : format(v)) + '\n');

  if (rest.length > 0) {
    const v = await conn.send(rest);
    show(v);
    conn.close();
    process.exit(v instanceof RespErrorValue ? 1 : 0);
  }

  if (!process.stdin.isTTY) {
    const rl = readline.createInterface({ input: process.stdin });
    for await (const line of rl) {
      const args = splitInline(line);
      if (args.length > 0) show(await conn.send(args));
    }
    conn.close();
    return;
  }

  const prompt = `${host}:${port}> `;
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout, prompt, historySize: 1000 });
  rl.prompt();
  for await (const line of rl) {
    let args: string[];
    try {
      args = splitInline(line);
    } catch (e) {
      process.stdout.write(`Invalid argument(s): ${(e as Error).message}\n`);
      rl.prompt();
      continue;
    }
    if (args.length > 0) {
      const name = args[0].toLowerCase();
      if (name === 'exit' || name === 'quit') break;
      if (name === 'help') process.stdout.write(HELP + '\n');
      else if (name === 'clear') process.stdout.write('\x1b[2J\x1b[H');
      else {
        try {
          show(await conn.send(args));
        } catch (e) {
          process.stdout.write(`${(e as Error).message}\n`);
          break;
        }
      }
    }
    rl.prompt();
  }
  conn.close();
  rl.close();
}

if (import.meta.main) await main();
