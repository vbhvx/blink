# Blink

**An in-memory key-value cache server, written from scratch in TypeScript:** a RESP wire protocol that
existing clients speak, key expiry, a memory cap with LRU and LFU eviction, an append-only log that
survives `kill -9`, and replicas that resync after a cut link. Zero runtime dependencies.

> **Status: learning project, module 25 of programme P7 (Systems from scratch).** It binds to
> 127.0.0.1, has no AUTH or TLS, and is not for production data. Every guarantee below has a test;
> anything without one is listed under [Known limits](#known-limits).
>
> **Inspiration:** Blink is modelled on [Redis](https://redis.io): its protocol (RESP2), command
> semantics, sampled LRU/LFU, AOF fsync policies, multi-part AOF manifest and PSYNC replication. It
> shares no code with Redis and is not affiliated with it.

The question it answers: *what does a cache server actually guarantee, and how do you prove it?* Each
mechanism here (lazy plus active expiry, group commit, a fork-less snapshot, a replication backlog)
exists to make one invariant true, and each invariant has a test or a drill that tries to break it.
The [blueprint](docs/BLUEPRINT.md) (stages 1 to 9, written before any code) has the design; the
section [What I got wrong](#what-i-got-wrong) is the log of where it did not survive contact.

## Quick start

Requirements: Node 23.6 or later (runs TypeScript directly; tested on Node 26.12). No database, no
build step for the server.

```bash
npm install                    # dev only: typescript, esbuild, and ioredis + redis for client tests
npm start -- --port 6400       # blink-server; data in ./data/appendonly, fsync everysec
npm run cli -- -p 6400         # blink-cli REPL (any RESP client works too)
```

```text
127.0.0.1:6400> SET session:9 token EX 60
OK
127.0.0.1:6400> INCR visits
(integer) 1
127.0.0.1:6400> CONFIG SET maxmemory 64mb
OK
127.0.0.1:6400> CONFIG SET maxmemory-policy allkeys-lfu
OK
```

A replica on another port: `npm start -- --port 6401 --dir ./data2 --replicaof 127.0.0.1 6400`.

| Command | What it does |
|---|---|
| `npm test` | all 78 tests (unit, property, fuzz, integration over TCP, kill -9, third-party clients) in about 15 s |
| `npm run typecheck` | `tsc --noEmit`, strict |
| `npm run drill:crash` | the crash drill: 20 runs, writes `bench/results/crash-drill.json` |
| `npm run drill:replication` | the replication drill, writes `bench/results/replication-drill.json` |
| `npm run bench` | GET/SET throughput and latency matrix, writes `bench/results/throughput.*` |
| `npm run bench:eviction` | LRU/LFU hit rates against exact policies and the optimum |
| `npm run bench:memory` | `used_memory` estimate against real V8 heap growth |
| `npm run web` | builds the playground and serves the site on http://127.0.0.1:6480 |
| `node bin/blink-check-aof.ts [--fix] <dir>` | checks (and truncates a damaged tail of) the log |
| `node bin/blink-bench.ts -c 50 -n 100000 -t set,get` | redis-benchmark-style load generator |

## What is in the box

| Part | Where | Notes |
|---|---|---|
| Engine | `src/core/` | Keyspace, strings, lists (ring-buffer deque), hashes, expiry, memory accounting, eviction, copy-on-write snapshots, digest. No Node imports: the browser playground runs this exact code. |
| Protocol | `src/server/resp.ts` | Resumable RESP2 parser with header-checked limits; reply parser for clients. |
| Server | `src/server/server.ts` | TCP server, end-of-turn group commit, backpressure, INFO, CONFIG, CLIENT, admin commands. |
| Persistence | `src/server/aof.ts` | Manifest + base + incr files, `always / everysec / no`, torn-tail recovery, fork-less rewrite. |
| Replication | `src/server/replication.ts` | Backlog, streamed full sync, partial resync, ACK/GETACK, WAIT, reconnect with backoff. |
| CLI tools | `bin/` | `blink-server`, `blink-cli`, `blink-bench`, `blink-check-aof`. |
| Site | `web/` | Landing page, playground, generated docs and benchmark pages (`npm run web`). |
| Commands | [docs/PROTOCOL.md](docs/PROTOCOL.md) | All 76 commands, generated from the live registry, plus what is not supported. |

## Why TypeScript on Node

The brief allowed Go, Rust or TypeScript on Node. Only Node was installed (`go` and `cargo` were not
found), and the environment rules ruled out installing toolchains system-wide. That made the choice,
but it turned out to be a good one for showing the systems ideas, not just a fallback:

- **Node's event loop is Redis's execution model.** One thread runs every command, so atomicity
  (INV-2) comes from the architecture, not from locks, and every design decision has to respect "never
  block the loop", which is the constraint Redis lives under too.
- **No `fork()`.** Redis takes snapshots by forking and letting the OS copy pages on write. Node
  cannot, so Blink had to build the same guarantee by hand: a key-level copy-on-write snapshot that
  walks the keyspace across event-loop turns. That is more interesting to show than a fork call.
- **Group commit falls out of the loop.** Commands queue replies; once per turn the log is written
  (and fsynced under `always`) before any reply is released.
- **The costs are measured, not hidden:** V8 object overhead (the memory estimate is calibrated
  against the real heap), GC, and a single-threaded ceiling of about 195k ops/s on this machine.

Type stripping (Node 23.6+) runs the `.ts` files directly, so the server has no build step and zero
runtime dependencies. `tsc` (strict, `erasableSyntaxOnly`) type-checks everything.

## How it works

**Commands and effects.** A command returns its reply and emits *effects*: the commands written to
the log and the replication stream. Effects are deterministic: `SET k v EX 10` becomes
`SET k v PXAT <absolute ms>`, `EXPIRE` becomes `PEXPIREAT`, and a key removed by expiry or eviction
becomes an explicit `DEL`. Replaying the log tomorrow, or on another machine, therefore never extends
a key's life (INV-4) and replicas never need their own clocks to agree.

**Expiry.** Lazy: every client lookup checks the deadline, and a primary deletes and propagates `DEL`.
Active: ten times a second, sample 20 keys from an array of keys with TTLs (O(1) random pick via
swap-remove), delete the expired ones, and repeat while more than 25% of a sample was expired, within
25% of the cycle's time. Replicas never expire keys themselves: they hide a key past its deadline and
wait for the primary's `DEL`, which keeps them identical to the primary (INV-3, INV-10).

**Eviction.** Before a `denyoom` write, and again straight after any write, while `used_memory` is over
`maxmemory`: sample `maxmemory-samples` keys (default 5), merge them into a 16-entry candidate pool
scored by idle time (LRU), by an 8-bit logarithmic access counter with minute-based decay (LFU), or by
time to expiry (volatile-ttl), and evict the best candidate whose access stamp has not changed since
it was sampled. Policies: `noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`,
`allkeys-random`, `volatile-random`, `volatile-ttl`. Evicting after the write too (Redis only evicts
before the next command) makes `used_memory <= maxmemory` hold whenever no command is running (INV-5).

**Memory accounting.** JavaScript exposes no per-object allocation size, so `used_memory` is a logical
estimate kept incrementally: key and value bytes plus per-structure overheads calibrated against V8
heap growth by `bench/memory.ts`. It lands within 0.89 to 1.07 of the real heap growth for every shape
measured (table below). `INFO memory` also reports the process heap and RSS so the gap is visible.

**Durability: group commit.** Commands never write to sockets. They queue replies on their connection;
once per event-loop turn the server writes the log buffer, fsyncs it under `appendfsync always`, and
only then releases every queued reply (INV-6). Under `everysec` the write happens before the reply (so a
process crash loses nothing: the OS page cache survives it) and a thread-pool `fdatasync` runs once a
second; if one is stuck for over 2 s, the next flush waits for the disk so the loss window stays
bounded. On macOS a plain `fsync` only hands data to the drive; measured here, Node's `fdatasyncSync`
takes 3.5 ms per call, the same as `fcntl(F_FULLFSYNC)` from C (3.6 ms) and a hundred times plain `fsync`
(0.034 ms), so Node (libuv) is issuing the full flush that durability needs.

**The log and its rewrite.** `appendonly/manifest` lists a base file and incremental files, and is
replaced atomically (write, fsync, rename, fsync the directory). A rewrite, in one event-loop turn,
fsyncs the current incr file, opens a new one, writes a manifest listing old base + old incrs + new
incr, and starts a snapshot. The snapshot walks the keyspace 2,000 keys per turn; any key about to be
written, deleted, expired or evicted that it has not reached yet is serialised first (key-level copy
on write), and keys created after the start are skipped. When the walk ends, the base is fsynced and
renamed, and a manifest naming only the new base and new incr is the commit point (INV-9). A crash at
any moment recovers from whichever manifest is on disk; orphans are deleted on start.

**Recovery.** Files are streamed through the same RESP parser in 1 MB chunks. A last file that ends
inside a command (or ends in zero bytes after a partial command, as a crash that extended the file can
leave) is truncated to the last complete command and the server starts, logging how many bytes it
dropped. Damage anywhere else stops startup with the offset and a pointer to `blink-check-aof --fix`
(INV-8): recovery replays a prefix, never skips or guesses.

**Replication.** PSYNC-shaped. The primary has a random 40-hex replication id and an offset (bytes
ever streamed) and keeps a 1 MB ring backlog. A replica connects, handshakes (`PING`, `REPLCONF`,
`PSYNC <id> <offset>`), and gets either `+CONTINUE` plus the backlog from its offset, or `+FULLRESYNC`
plus a snapshot streamed with Redis's diskless framing (`$EOF:<mark>` ... `<mark>`) made by the same
copy-on-write walker, while the stream produced meanwhile is buffered for that replica. The replica
applies the stream, counts the bytes, sends `REPLCONF ACK` every second, keeps its id and offset
across disconnects, and reconnects with backoff from 100 ms to 5 s. A replica whose buffered output
passes `repl-output-limit` is dropped and resyncs. Replicas are read-only to clients (INV-12) and
ignore `maxmemory` (the primary's `DEL`s keep them in bounds). `WAIT n ms` sends `GETACK` and returns
how many replicas have acknowledged everything written so far.

## Invariants and the tests that prove them

| Invariant | Test (file: test name) |
|---|---|
| INV-1 Parser output is independent of read boundaries | `resp.test.ts`: fuzz INV-1, 500 random pipelines split at random points down to 1-byte reads; offsets tracked |
| INV-2 Every command is atomic | `concurrency.test.ts`: 50 clients x 200 INCR = 10,000; 20 pipelining clients with INCRBY/HINCRBY; SET NX lock with 100 racers has one winner |
| INV-3 An expired key is never returned | `expiry.test.ts`: property test, 20,000 random ops against a model with a moving clock; replica hides without deleting; `replication.test.ts`: expiry on a replica |
| INV-4 Logged and replicated TTLs are absolute | `expiry.test.ts`: INV-4 effect stream; `aof.test.ts`: a 600 ms TTL set before a restart is gone after it |
| INV-5 used_memory <= maxmemory after every write | `eviction.test.ts`: all 7 evicting policies, 5,000 random writes each, checked after every op; `noeviction` gives -OOM; volatile policies never touch persistent keys |
| INV-6 Under fsync always, no ack before fsync | `crash.test.ts` + `scripts/crash-drill.ts`: kill -9 and simulated power loss, 0 acknowledged writes lost |
| INV-7 Replaying the log reproduces the dataset | `aof.test.ts`: 5,000 random ops, restart, equal digest |
| INV-8 Recovery replays a prefix; torn tails cut, other damage refused | `aof.test.ts`: log cut at every byte; partial command + zero tail; mid-file damage refuses to start, `blink-check-aof --fix` cuts there |
| INV-9 Rewrite keeps exactly the live state | `aof.test.ts`: 30,000 keys, at least 1,000 writes landing mid-rewrite (fails if copy-on-write is disabled); crash before the manifest swap |
| INV-10 Replicas converge | `replication.test.ts`: full sync then stream, partial resync, backlog overrun, primary restart, 4 writers while the link is cut 6 times (both sync paths asserted) |
| INV-11 Offsets are byte-exact | `replication.test.ts`: primary `master_repl_offset` equals replica `slave_repl_offset` after a partial resync |
| INV-12 Replicas are read-only | `replication.test.ts`: `-READONLY` and no change |
| INV-13 Oversized frames are rejected before allocation | `resp.test.ts` limits; `server.test.ts` 2 MB bulk header refused with a 1 MB limit |
| NFR-4 Hostile input never crashes the server | `resp.test.ts`: 5,000 random and 3,000 mutated frames; `server.test.ts`: 200 connections sending garbage, server still answers; a protocol error closes only that connection |
| FR-1 Existing clients work unchanged | `clients.test.ts`: ioredis 5 and node-redis 4 connect, handshake (INFO ready check, CLIENT SETNAME, SETINFO), and run strings, TTLs, lists, hashes, pipelines, MSET/MGET, SCAN iteration, binary values and WRONGTYPE mapping |
| Backpressure | `server.test.ts`: a client requesting 200 MB of replies without reading grows the server by under 80 MB and others are still served |
| Eviction quality | `eviction.test.ts`: cache-aside hot set, LRU 99.5% / LFU 99.8% / random 87.2% hot hit rate; LFU keeps favourites through a burst where LRU does not; LFU counter is logarithmic and decays |

**Test results** (Node 26.12.1, Apple M5): `npm test` runs **78 tests, 78 pass, 0 fail** in about 15 s
(10 files run in parallel; the crash and replication tests spawn real server processes on ports
6400-6499). `npm run typecheck` is clean.

## Results

### Crash drill (`npm run drill:crash`)

Eight writer connections each `SET` unique keys one at a time and record every acknowledgement. The
server is killed with `SIGKILL` at a random moment, restarted on the same directory, and every
acknowledged key is checked. "Power loss" additionally cuts the incr file back to the last offset the
server had fsynced (it records that offset in `appendonly/.synced` when `aof-debug-sync-marker` is on),
which simulates losing the OS page cache. Process-crash runs rewrite the log every ~0.4 s so some
kills land mid-rewrite (33 rewrites happened across them).

| fsync | Failure | Runs | Writes acknowledged | Acknowledged writes lost | Values wrong |
|---|---|---:|---:|---:|---:|
| always | kill -9 | 5 | 7,768 | **0** | 0 |
| always | kill -9 + power loss | 5 | 7,984 | **0** | 0 |
| everysec | kill -9 | 5 | 1,061,124 | **0** | 0 |
| everysec | kill -9 + power loss | 5 | 1,113,074 | 358,846 | 0 |

Under `everysec` with power loss, every lost write had been acknowledged at most **810 ms** before the
kill (per run: 262, 434, 810, 680, 499 ms), inside the documented bound of about one second plus fsync
time (two seconds worst case, enforced by the postponed-fsync rule). It is a large number of writes
because the writers ran at about 127,000 acknowledged writes a second: `everysec` trades exactly this
for 139 times the throughput of `always` with these 8 one-at-a-time writers (908 a second). The simulation's limit: it models losing the
page cache, not a disk that lies about flushing, and the marker can lag a completed fsync by one
event-loop turn (which can only overstate loss).

### Replication drill (`npm run drill:replication`)

A primary with 50,000 seeded keys under 4 writers (about 114,000 writes a second, mixed SET, SET PX,
HINCRBY, RPUSH and DEL), and a replica whose link is cut for longer and longer (`DEBUG REPLICA-PAUSE`):

| Cut | Stream written during the cut | Sync path | Back online after the cut |
|---|---:|---|---:|
| 50 ms | 405 KB | partial (+CONTINUE from the 1 MB backlog) | 66 ms |
| 200 ms | 1.7 MB | full resync (backlog overrun) | 69 ms |
| 500 ms | 4.0 MB | full resync | 79 ms |
| 1 s | 7.8 MB | full resync | 101 ms |
| 2 s | 15.8 MB | full resync | 97 ms |

While streaming normally, replica lag sampled every 50 ms had a median of 0 bytes and a maximum of 233
bytes. After the writers stopped, the replica's `DEBUG DIGEST` equalled the primary's (68,940 keys)
within **59 ms**. The full sync includes moving the whole ~69k-key dataset.

### Throughput and latency (`npm run bench`)

Server and load generator on one machine (Apple M5, 10 cores, 16 GB, macOS, Node 26.12.1) over
loopback TCP. Generator: `blink-bench` in up to 4 worker threads; each connection sends a request (or
a pipeline batch) and waits for its reply; 32-byte values, 100,000-key keyspace pre-filled; median of
3 runs per row; every latency recorded, so percentiles are exact. The server was at ~98% of one core
and more generator threads did not raise throughput, so these are server-bound. Load average 2.2 when
the run started (the machine was shared with other work). Full table: `bench/results/throughput.md`.

| Command | Clients | Pipeline | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| GET | 1 | 1 | 57,198 | 0.017 | 0.026 |
| GET | 10 | 1 | 177,670 | 0.048 | 0.106 |
| GET | 50 | 1 | 196,504 | 0.265 | 0.413 |
| GET | 100 | 1 | 184,580 | 0.447 | 0.963 |
| GET | 200 | 1 | 180,855 | 0.958 | 2.043 |
| GET | 50 | 16 | 1,487,506 | 0.572 | 0.799 |
| SET | 1 | 1 | 54,960 | 0.017 | 0.032 |
| SET | 10 | 1 | 186,826 | 0.046 | 0.107 |
| SET | 50 | 1 | 194,132 | 0.272 | 0.414 |
| SET | 100 | 1 | 180,353 | 0.461 | 0.994 |
| SET | 200 | 1 | 173,200 | 0.982 | 2.133 |
| SET | 50 | 16 | 1,099,266 | 0.751 | 1.152 |
| SET, fsync everysec | 1 | 1 | 36,570 | 0.023 | 0.082 |
| SET, fsync everysec | 50 | 1 | 177,743 | 0.296 | 0.520 |
| SET, fsync always | 1 | 1 | 250 | 3.995 | 4.970 |
| SET, fsync always | 50 | 1 | 6,432 | 7.902 | 10.331 |

`fsync always` with one client is one fsync per write (about 4 ms each here); with 50 clients, group
commit shares each fsync among everything that arrived in that turn, which is 26 times faster.

**No comparison with Redis.** Neither `redis-server` nor `redis-benchmark` is installed, Docker's daemon
was not running, and the environment rules ruled out installing or downloading them. So there is no
side-by-side number, and none is implied. Anyone with Redis installed can run
`redis-benchmark -p 6400 -t set,get -c 50 -n 100000 -d 32` against Blink, and `blink-bench` against
Redis, for a like-for-like check on their own machine.

### Eviction quality (`npm run bench:eviction`)

Cache-aside simulation (a miss writes the key back), 1,000,000 requests over 100,000 keys, `maxmemory`
2.5 MB (about 10,300 keys), the engine in-process with a fake clock. Exact LRU, exact LFU (perfect
counts, no decay) and Belady's optimum (which knows the future) run at the same key capacity.

| Workload | LRU s=1 | LRU s=3 | **LRU s=5** | LRU s=10 | exact LRU | **LFU s=5** | exact LFU | random | optimal |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Zipf 0.9 | 56.77 | 60.38 | **60.62** | 60.76 | 60.81 | **65.84** | 68.83 | 56.77 | 76.84 |
| Zipf 0.9 + scans | 41.49 | 44.58 | **44.84** | 44.93 | 44.98 | **51.55** | 54.64 | 41.49 | 61.31 |
| Shifting hotspot | 55.18 | 58.92 | **59.21** | 59.34 | 59.39 | **54.48** | 51.61 | 55.18 | 73.78 |

Hit rate in %. Sampled LRU with the default 5 samples is within 0.2 points of exact LRU everywhere; one
sample is exactly random (the pool never holds more than the one key). Blink's LFU is 3 points behind
exact LFU on static Zipf, resists scans far better than LRU, and on the shifting hotspot beats exact LFU.
That last result is **not** decay: the trace spans 50 simulated seconds and the decay period is a
minute. It comes from new keys starting at counter 5 and the logarithmic counter saturating, so stale
favourites do not hold on forever as linear counts do.

### Memory accounting (`node --expose-gc bench/memory.ts`)

Values built the way the server builds them (decoded from bytes), with a warm-up pass first.

| Data | used_memory (estimate) | V8 heap growth | ratio |
|---|---:|---:|---:|
| 200k strings, 16 B key, 8 B value | 36.2 MB | 32.1 MB | 0.89 |
| 200k strings, 16 B key, 64 B value | 46.9 MB | 50.2 MB | 1.07 |
| 50k strings, 16 B key, 1 KB value | 57.5 MB | 58.2 MB | 1.01 |
| 100k strings with TTL, 64 B value | 27.3 MB | 27.4 MB | 1.00 |
| 2k lists x 100 elements of 16 B | 8.1 MB | 8.7 MB | 1.07 |
| 2k hashes x 100 fields (8 B / 16 B) | 14.2 MB | 13.5 MB | 0.95 |

So `maxmemory 1gb` means about 0.9 to 1.07 GB of V8 heap for these shapes, plus the process's own
baseline (about 89 MB of RSS for an empty server) and whatever buffers clients hold.

## Known limits

- **No security:** no AUTH, ACLs or TLS. It binds to 127.0.0.1; do not expose it.
- **Not wire-compatible for replication or files:** the full-sync payload and the log are Blink's
  RESP-command format, not RDB, and PSYNC offsets are "bytes processed" rather than Redis's +1. A real
  Redis replica cannot follow Blink, or the other way round. Client compatibility is for the commands
  in `docs/PROTOCOL.md` only.
- **Missing features:** transactions, pub/sub, Lua, sets, sorted sets, streams, cluster, multiple
  databases, chained replication (replicas of replicas), Sentinel-style failover, persisting the
  replication id (so a restarted primary forces a full resync), `CONFIG REWRITE`.
- **One snapshot per full-sync replica:** two replicas syncing at once take two snapshots (Redis shares
  one).
- **Blocking commands are blocking:** `KEYS`, `FLUSHALL` and `HGETALL` on huge values run to completion
  on the one thread, as in Redis. There is no slow log.
- **The log has no checksums.** Truncation and malformed frames are detected; a bit flip that still
  parses as valid RESP is not.
- **`used_memory` is an estimate** (see above), and V8's garbage collector adds pauses that a C server
  does not have; p99.9 latencies in `bench/results/throughput.md` include them.
- **Crash drills simulate power loss** by truncating to the last fsynced offset; they were not run on a
  machine that actually lost power.
- **The playground simulates** the log (in memory) and the replica link (a function call with a delay).
  Its commands, expiry, eviction and snapshots are the real engine.
- **The web gate left one finding open:** the design kit's heading check does not accept the card title
  "Append-only log, written before each reply" as naming a product part.

## What I got wrong

Written as I went, in the order it happened. Each entry says what I believed, what showed me it
was wrong, and what changed.

1. **I blamed the eviction code for a bad test.** My first LRU test wrote 100 hot keys, streamed
   20,000 cold keys past them and counted how many hot keys were still there: 53%. I assumed the
   sampled-LRU pool was at fault (it kept the score a key had when sampled, so a hot key caught
   during a short idle gap could sit at the top of the pool after being read again). Fixing that
   moved the number from 53% to 54%. The real problem was the test: a hot key that is evicted once
   was never written back, and with ~320 cold slots and a hot key read about every 50 inserts, an
   idle gap longer than 320 inserts happens somewhere in 20,000 inserts even under exact LRU.
   Caches are used cache-aside, so the test now writes a key back on a miss and measures the hot
   hit rate: 99.5% for LRU, 99.8% for LFU, 87.2% for random. I kept the stale-score fix because it is
   still correct; `bench/eviction.ts` measures what it is worth against exact LRU.

2. **Backpressure that never engaged.** I paused reading from a client when its socket's write
   buffer passed 8 MB. But replies are queued in a per-connection string and only reach the socket
   at the end-of-turn flush (that is what makes group commit work), so inside one pipelined burst
   the socket buffer was always empty and the check never fired. The first slow-consumer test only
   asserted "RSS below 600 MB", which passed. When I changed it to measure growth, one client
   asking for 200 MB of replies without reading them grew the server by 383 MB. The check now
   counts queued replies plus unsent socket bytes, and a paused client is resumed after the flush
   if the socket accepted the data. Growth is now under the test's 80 MB bound.

3. **A torn log that looked whole.** The loader decides "the file ends inside a command" by asking
   the parser how many bytes are pending. My parser counted only bytes it had not scanned yet; once
   it had parsed a header (`*3\r\n`) or a whole argument into a half-built command, those bytes no
   longer counted. A log torn at such a point loaded "cleanly", was not truncated, and the next
   append would have been glued onto the half command, corrupting the log for the following
   restart. The cut-at-every-byte test found it at byte 4. `pendingBytes` is now "fed minus
   consumed by complete commands". The same test also showed my in-process persistence tests were
   fsyncing after every command (64 s for one test) for no reason; durability is tested by the
   crash drills, not there.

4. **A rewrite test that did not test the hard part.** My first "rewrite under concurrent writes"
   test used ~350 keys, so the snapshot finished in one step and almost no writes happened during
   it. It now preloads 30,000 keys (about 15 steps), aims writes at keys the snapshot has not
   reached, asserts that at least 1,000 writes landed mid-rewrite, and I checked that it fails when
   the copy-on-write hook is disabled.

5. **A drill that flattered `everysec`.** My first power-loss drill also triggered an AOF rewrite
   every ~0.4 s (to land kills mid-rewrite). Every rewrite begins with an fsync, so the largest
   loss window it reported was 365 ms, which says more about the drill than about `everysec`.
   Power-loss rounds now use the default rewrite threshold, and the window rose to 810 ms, which
   matches a once-a-second fsync. Process-crash rounds still rewrite often.

6. **Guessed memory constants, then a calibration that fooled itself.** `used_memory` is an
   estimate (JavaScript exposes no per-object allocation size), and I first set its per-entry
   constants by guessing. The first calibration run said lists were under-counted 3.2x and 1 KB
   values over-counted (0.57x). Both were artefacts: test values built as `'v'.repeat(1020) + i`
   are V8 ropes that share the repeated part, and whichever case ran first was charged for
   one-time allocations. With values decoded from bytes (as the server does) and a warm-up pass,
   the real error was smaller and systematic: about 20-70 bytes per key under-counted (V8 boxes
   large doubles like `expireAt` into heap numbers) and hash fields over-counted. After
   recalibrating, the estimate is within 0.89-1.07 of measured heap growth for every shape in
   `bench/results/memory.md`.

7. **A benchmark that broke at 200 clients.** The first full benchmark run died with `ECONNRESET`
   when 200 clients connected at once. macOS caps the listen backlog at `kern.ipc.somaxconn` (128
   here), so a burst of connects overflows it. The generator now connects in groups of 16 with retry
   and starts the clock only once every client is connected, so connection setup is not counted as
   request latency either.

8. **Numbers written from memory.** Drafting this README, I wrote three figures before checking them:
   LFU's hot hit rate (I wrote 99.5%; measured 99.8%), the throughput ratio of `everysec` to `always`
   (I wrote 28x; the drill's own numbers give 139x) and an empty server's RSS (I wrote 60 MB; measured
   89 MB). I also wrote that libuv issues `F_FULLFSYNC` on macOS from memory; it is now backed by a
   measurement (Node's fdatasync takes 3.5 ms, the same as `F_FULLFSYNC` from C, against 0.034 ms for
   plain `fsync`). Every number in this file now comes from a file in `bench/results/` or a command
   shown next to it.
