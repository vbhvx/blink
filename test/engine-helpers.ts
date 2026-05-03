// Helpers for driving the engine directly (no sockets) with a controllable clock.
import { createEngine } from '../src/core/commands.ts';
import { CLIENT_CTX, type Ctx, type Engine, type EngineOptions } from '../src/core/engine.ts';
import { ErrorReply, NIL_ARRAY, Simple, type Reply } from '../src/core/reply.ts';
import { rng } from './helpers.ts';

export class FakeClock {
  t: number;
  m = 0;
  constructor(t = 1_700_000_000_000) {
    this.t = t;
  }
  now = (): number => this.t;
  mono = (): number => this.m;
  advance(ms: number): void {
    this.t += ms;
    this.m += ms;
  }
}

export interface TestEngine {
  e: Engine;
  clock: FakeClock;
  effects: string[][];
  run: (...argv: (string | number)[]) => unknown;
  runAs: (ctx: Ctx, ...argv: (string | number)[]) => unknown;
}

export function toPlain(r: Reply): unknown {
  if (r instanceof Simple) return r.s;
  if (r instanceof ErrorReply) return new Error(r.msg);
  if (r === NIL_ARRAY) return null;
  if (Array.isArray(r)) return r.map(toPlain);
  return r;
}

export function testEngine(opts: Partial<EngineOptions> = {}, seed = 1): TestEngine {
  const clock = new FakeClock();
  const e = createEngine(opts, clock, rng(seed));
  const effects: string[][] = [];
  e.onEffect = (argv) => effects.push(argv);
  const runAs = (ctx: Ctx, ...argv: (string | number)[]) => {
    const r = e.dispatch(argv.map(String), ctx);
    if (r instanceof Promise) throw new Error('unexpected async reply');
    return toPlain(r);
  };
  return { e, clock, effects, run: (...argv) => runAs(CLIENT_CTX, ...argv), runAs };
}

export function isErr(v: unknown, re?: RegExp): boolean {
  return v instanceof Error && (re === undefined || re.test(v.message));
}
