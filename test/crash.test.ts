// Crash recovery with real processes and SIGKILL (INV-6, INV-8, NFR-1).
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { runDrill } from '../scripts/crash-drill.ts';

test('fsync=always, kill -9 under load: no acknowledged write is lost', async () => {
  for (let round = 0; round < 2; round++) {
    const r = await runDrill({ policy: 'always', mode: 'process-crash', writers: 6, ms: 1200, round, seed: round + 1 });
    // Only checks that the drill ran. Throughput depends on how busy the machine is.
    assert.ok(r.acked > 100, `drill made progress (${r.acked} acked)`);
    assert.equal(r.lostAcked, 0);
    assert.equal(r.wrongValues, 0);
  }
});

test('fsync=always, simulated power loss (cut to last fsync): no acknowledged write is lost', async () => {
  for (let round = 0; round < 2; round++) {
    const r = await runDrill({ policy: 'always', mode: 'power-loss', writers: 6, ms: 1200, round, seed: round + 11 });
    assert.equal(r.lostAcked, 0, JSON.stringify(r));
    assert.equal(r.wrongValues, 0);
  }
});

test('fsync=everysec, kill -9: the page cache survives a process crash, so nothing acknowledged is lost', async () => {
  const r = await runDrill({ policy: 'everysec', mode: 'process-crash', writers: 6, ms: 1200, round: 0, seed: 21 });
  assert.equal(r.lostAcked, 0);
  assert.equal(r.wrongValues, 0);
});

test('fsync=everysec, simulated power loss: only writes acknowledged in the last ~2 s are lost', async () => {
  let sawLoss = false;
  for (let round = 0; round < 3; round++) {
    const r = await runDrill({ policy: 'everysec', mode: 'power-loss', writers: 6, ms: 2500, round, seed: round + 31 });
    assert.equal(r.wrongValues, 0);
    if (r.lostAcked > 0) sawLoss = true;
    assert.ok(r.lossWindowMs <= 2500, `loss window ${r.lossWindowMs} ms exceeds the documented bound`);
  }
  assert.ok(sawLoss, 'the simulation should lose something under everysec, or it is not simulating anything');
});
