// Crash drill: writers hammer the server, the process is killed with SIGKILL at a random moment,
// and the restarted server is checked for every acknowledged write.
//
//   process crash   kill -9, restart. The OS page cache survives, so under `always` and `everysec`
//                   nothing acknowledged may be lost.
//   power loss      kill -9, then cut the incr file back to the last offset the server had
//                   fsynced (it records it in appendonly/.synced when aof-debug-sync-marker is on),
//                   then restart. This simulates losing the page cache. Under `always` nothing
//                   acknowledged may be lost; under `everysec` only writes acknowledged in the
//                   last ~1-2 s may be.
//
// Usage: node scripts/crash-drill.ts [--rounds 5] [--writers 8] [--ms 1500]
// Writes bench/results/crash-drill.json.
import fs from 'node:fs';
import path from 'node:path';
import { Client, ROOT, spawnServer, tempDir, rng } from '../test/helpers.ts';

export interface DrillResult {
  policy: 'always' | 'everysec';
  mode: 'process-crash' | 'power-loss';
  round: number;
  acked: number;
  lostAcked: number;
  /** Age at kill time of the oldest lost acknowledged write (ms); 0 if none lost. */
  lossWindowMs: number;
  wrongValues: number;
  truncatedBytes: number;
  rewritesBeforeKill: number;
  writesPerSec: number;
}

export async function runDrill(opts: {
  policy: 'always' | 'everysec';
  mode: 'process-crash' | 'power-loss';
  writers: number;
  ms: number;
  round: number;
  seed: number;
}): Promise<DrillResult> {
  const dir = tempDir('blink-drill-');
  const args = ['--appendfsync', opts.policy, '--aof-debug-sync-marker', 'yes'];
  // Process-crash rounds rewrite often, so some kills land in the middle of a rewrite. Power-loss
  // rounds keep the default rewrite threshold: each rewrite starts with an fsync, which would hide
  // the real once-a-second fsync cadence and understate the loss window. (It did, in my first run.)
  if (opts.mode === 'process-crash') args.push('--auto-aof-rewrite-min-size', '256kb', '--auto-aof-rewrite-percentage', '50');
  const srv = await spawnServer(args, { dir });
  const r = rng(opts.seed);
  // Per writer: the highest index acknowledged, and when each was acknowledged.
  const acked: number[] = new Array(opts.writers).fill(-1);
  const ackTimes: number[][] = Array.from({ length: opts.writers }, () => []);
  let stop = false;
  const clients = await Promise.all(Array.from({ length: opts.writers }, () => Client.connect(srv.port)));
  const t0 = Date.now();
  const loops = clients.map(async (c, w) => {
    for (let i = 0; !stop; i++) {
      try {
        // A value larger than a cache line so torn writes are plausible.
        const v = `${i}:` + 'x'.repeat(64 + (i % 200));
        await c.call('SET', `w${w}:${i}`, v);
        acked[w] = i;
        ackTimes[w][i] = Date.now();
      } catch {
        return; // connection died with the server
      }
    }
  });
  const killAfter = opts.ms * (0.5 + r() * 0.5);
  await new Promise((res) => setTimeout(res, killAfter));
  let rewrites = 0;
  try {
    const probe = await Client.connect(srv.port);
    rewrites = Number(/aof_rewrites:(\d+)/.exec((await probe.call('INFO', 'persistence')) as string)?.[1] ?? 0);
    probe.close();
  } catch {
    /* ignore */
  }
  const killAt = Date.now();
  srv.proc.kill('SIGKILL');
  stop = true;
  await srv.stop('SIGKILL');
  await Promise.allSettled(loops);
  for (const c of clients) c.close();

  let truncatedBytes = 0;
  if (opts.mode === 'power-loss') {
    const aofDir = path.join(dir, 'appendonly');
    const marker = path.join(aofDir, '.synced');
    const manifest = fs.readFileSync(path.join(aofDir, 'manifest'), 'latin1');
    const lastIncr = [...manifest.matchAll(/^incr (\S+)$/gm)].pop()![1];
    if (fs.existsSync(marker)) {
      const [file, sizeStr] = fs.readFileSync(marker, 'latin1').trim().split(' ');
      const synced = Number(sizeStr);
      if (file === lastIncr) {
        const f = path.join(aofDir, file);
        const size = fs.statSync(f).size;
        if (size > synced) {
          fs.truncateSync(f, synced);
          truncatedBytes = size - synced;
        }
      }
    }
  }

  const again = await spawnServer(args, { dir });
  const c = await Client.connect(again.port);
  let lost = 0;
  let wrong = 0;
  let oldestLostAck = Infinity;
  let total = 0;
  for (let w = 0; w < opts.writers; w++) {
    for (let i = 0; i <= acked[w]; i += 500) {
      const batch: string[] = [];
      for (let j = i; j <= Math.min(acked[w], i + 499); j++) batch.push(`w${w}:${j}`);
      const vals = (await c.call('MGET', ...batch)) as (string | null)[];
      vals.forEach((v, k) => {
        const idx = i + k;
        total++;
        if (v === null) {
          lost++;
          oldestLostAck = Math.min(oldestLostAck, ackTimes[w][idx]);
        } else if (!v.startsWith(`${idx}:`)) wrong++;
      });
    }
  }
  c.close();
  await again.stop();
  fs.rmSync(dir, { recursive: true, force: true });
  return {
    policy: opts.policy,
    mode: opts.mode,
    round: opts.round,
    acked: total,
    lostAcked: lost,
    lossWindowMs: lost > 0 ? killAt - oldestLostAck : 0,
    wrongValues: wrong,
    truncatedBytes,
    rewritesBeforeKill: rewrites,
    writesPerSec: Math.round((total * 1000) / (killAt - t0)),
  };
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const arg = (name: string, d: number) => {
    const i = argv.indexOf('--' + name);
    return i >= 0 ? Number(argv[i + 1]) : d;
  };
  const rounds = arg('rounds', 5);
  const writers = arg('writers', 8);
  const ms = arg('ms', 1500);
  const results: DrillResult[] = [];
  for (const policy of ['always', 'everysec'] as const) {
    for (const mode of ['process-crash', 'power-loss'] as const) {
      for (let round = 0; round < rounds; round++) {
        const res = await runDrill({ policy, mode, writers, ms, round, seed: 1000 + round });
        results.push(res);
        process.stdout.write(
          `${policy.padEnd(8)} ${mode.padEnd(13)} round ${round}: acked ${res.acked}, lost ${res.lostAcked}` +
            (res.lostAcked ? ` (oldest lost ack ${res.lossWindowMs} ms before kill)` : '') +
            `, wrong ${res.wrongValues}, cut ${res.truncatedBytes} B, rewrites ${res.rewritesBeforeKill}, ${res.writesPerSec} acked writes/s\n`,
        );
      }
    }
  }
  const out = path.join(ROOT, 'bench/results/crash-drill.json');
  fs.mkdirSync(path.dirname(out), { recursive: true });
  fs.writeFileSync(
    out,
    JSON.stringify({ date: new Date().toISOString(), node: process.versions.node, platform: `${process.platform} ${process.arch}`, writers, ms, results }, null, 2) + '\n',
  );
  process.stdout.write(`wrote ${path.relative(ROOT, out)}\n`);
}

if (import.meta.main) await main();
