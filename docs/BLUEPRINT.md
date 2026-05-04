# Blink: Engineering Blueprint

> An in-memory key-value cache server, written from scratch: a RESP wire protocol, expiry, bounded memory with eviction, an append-only log with recovery, and primary → replica replication.

| Field | Value |
|---|---|
| **Status** | Built and tested locally (not deployed). Results, limits and mistakes: `README.md` |
| **Archetype** | D engine/library (see `App_Structure_Standard.md`): used through a CLI, a wire protocol, docs and a browser playground |
| **Programme** | P7 Systems from scratch, module **25 Blink** (first of 25 → 27 Pebble → 24 Tempo → 72 Faultline → 74 Origin; only Blink is in scope here) |
| **Related files** | `README.md` (quick start, results, what I got wrong), `docs/STRUCTURE.md`, `docs/PROTOCOL.md`, `bench/results/` |
| **Safety boundary** | Local learning project. Binds to 127.0.0.1 by default, no auth, not for production data. Inspired by Redis; not affiliated with it. |

Fill the 12 stages in order. **Do not start stage 10 (implementation) until stages 1 to 9 are written.** Keep every stage short and testable; if a stage is empty, the project isn't understood yet.

---

## 1. Understand the problem
- **Users:**
  (a) me, proving I understand what a cache server actually guarantees, rather than what its marketing says;
  (b) developers who use Redis-style caches daily and want to see where the durability and replication edges are;
  (c) a reviewer reading the repo, who should be able to run one command and see each guarantee tested.
- **Problems:** people treat "the cache" as magic. In their words: "I set a TTL, why is the key still using memory?", "we had `appendfsync everysec`, how much did we lose?", "the replica said OK, why is the value missing after failover?", "why did it evict the hot key?". Each answer lives in a mechanism (lazy vs active expiry, page cache vs fsync, async replication, sampled LRU) that is easy to name and hard to get right.
- **Use cases:**
  1. Point an existing RESP client (`redis-cli`, ioredis, redis-py) at Blink and GET/SET/INCR/expire keys.
  2. Cap memory and watch the policy (LRU or LFU) decide what to drop, with hit rate measured.
  3. Kill the process with `kill -9` mid-write, restart, and get every acknowledged write back (under `fsync=always`).
  4. Run a replica, cut its link, keep writing to the primary, reconnect, and see it converge (partial resync from a backlog, or a full resync when the backlog is gone).
  5. Explore all of the above in a browser playground without installing anything.
- **Constraints:** one developer, days not months. Only Node 26 is installed (no Go, Rust, Redis or running Docker), and nothing is installed system-wide. Ports 6400–6499 only. No external services.
- **Non-goals:** clustering/sharding, Lua, transactions (MULTI/EXEC), pub/sub, streams, sorted sets, sets, ACLs/AUTH, TLS, RDB file compatibility, multiple databases (only DB 0), Sentinel/automatic failover, and matching Redis's speed. Byte-for-byte compatibility with Redis's on-disk formats is out of scope; wire compatibility for the documented subset is in scope.

## 2. Define requirements
**Functional**
- FR-1 TCP server speaking RESP2 (arrays of bulk strings in; simple string, error, integer, bulk, null and array replies out), plus inline commands, with pipelining.
- FR-2 Strings: GET, SET with EX / PX / EXAT / PXAT / NX / XX / KEEPTTL / GET, SETNX, SETEX, PSETEX, GETDEL, MGET, MSET, APPEND, STRLEN, INCR, DECR, INCRBY, DECRBY.
- FR-3 Lists: LPUSH, RPUSH, LPOP, RPOP (with count), LLEN, LRANGE, LINDEX. Hashes: HSET, HGET, HMGET, HDEL, HGETALL, HLEN, HEXISTS, HKEYS, HVALS, HINCRBY.
- FR-4 Keys and expiry: DEL, UNLINK, EXISTS, TYPE, KEYS, SCAN, DBSIZE, FLUSHALL, EXPIRE, PEXPIRE, EXPIREAT, PEXPIREAT, TTL, PTTL, PERSIST. Expiry is lazy (checked on access) and active (sampled in the background).
- FR-5 `maxmemory` with policies `noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-ttl`.
- FR-6 Append-only log with `appendfsync always | everysec | no`, background compaction (log rewrite) into a base snapshot plus an incremental log, and recovery on start, including a truncated tail.
- FR-7 Replication: `REPLICAOF host port`, full sync (snapshot transfer), then a command stream; on reconnect, partial resync from a backlog when possible, else full resync. `WAIT` and `ROLE`.
- FR-8 Introspection: INFO (server, clients, memory, persistence, stats, replication, keyspace), CONFIG GET/SET for runtime settings, OBJECT FREQ/IDLETIME/ENCODING, MEMORY USAGE, PING, ECHO, TIME, COMMAND (stub for client handshakes), CLIENT SETNAME/GETNAME/ID/SETINFO, HELLO 2.
- FR-9 A CLI (`blink-cli`) with an interactive REPL and one-shot mode, a server binary (`blink-server`), a benchmark tool (`blink-bench`) and a log checker (`blink-check-aof`).
- FR-10 A browser playground running the same engine code, and a landing page plus docs and benchmark pages.

**Non-functional**
- NFR-1 Durability: with `fsync=always`, a write is acknowledged only after its log record is fsynced. With `everysec`, records reach the OS before the reply, so a process crash loses nothing; an OS crash or power cut loses at most about two seconds.
- NFR-2 Correctness under concurrency: every command is atomic with respect to every other command.
- NFR-3 Bounded memory: with `maxmemory` set, logical used memory returns to the limit before the next write is applied.
- NFR-4 Robust input: malformed or hostile frames never crash the server, never make it allocate without bound, and close only the offending connection.
- NFR-5 Measured, not claimed: ops/s and p50/p99 for GET and SET at several client counts, published with machine, settings and method; LRU/LFU approximation quality measured against exact policies.
- NFR-6 Zero runtime dependencies. The core engine has no Node imports, so the browser runs the same code.

**Acceptance criteria** (one testable sentence each; tests named in stage 11)
- FR-1: a fuzzer that splits valid pipelines at random byte boundaries gets the same replies as one whole write, and `redis-cli`-style clients complete their handshake.
- FR-2/3/4: each command's reply and type error behaviour matches the documented Redis behaviour for the cases in `test/commands.test.ts`.
- FR-4: a key with a TTL is never returned after its deadline, and with no reads at all the active cycle removes at least 75% of expired keys within one second.
- FR-5: with a limit set, `used_memory` stays at or under the limit after every write, and a hot set survives under LRU and LFU in a scan-plus-hot-set workload.
- FR-6: after `kill -9` under load with `fsync=always`, every acknowledged write is present on restart; a log with a torn final record loads all complete records.
- FR-7: after the link is cut and writes continue, the replica reconnects and its dataset digest equals the primary's.
- NFR-1: a simulated power loss (truncate to the last fsynced offset) loses zero acknowledged writes under `always` and only writes acknowledged within the last ~2 s under `everysec`.
- NFR-2: N clients × M concurrent INCRs end at exactly N×M.
- NFR-4: random and mutated frames produce either replies or `-ERR Protocol error` and a closed connection, never an uncaught exception.

## 3. Identify invariants
Each has an automated check (stage 11 maps them).
- **INV-1 Framing:** the parser's output depends only on the bytes, not on how they were split into reads.
- **INV-2 Atomicity:** commands execute one at a time on one thread; no command observes another's partial effect. (Concurrent INCR totals are exact.)
- **INV-3 Expiry visibility:** a key whose deadline has passed is never returned by any read command, on the primary or on a replica, even if it has not been deleted yet.
- **INV-4 Expiry is deterministic across copies:** relative TTLs are converted to absolute deadlines (`PXAT`/`PEXPIREAT`) before they are logged or replicated, so replaying the log later or on another machine never extends a key's life.
- **INV-5 Memory bound:** if `maxmemory > 0` and the policy is not `noeviction`, `used_memory ≤ maxmemory` after every write command completes, unless no evictable key remains (then writes get `-OOM`). With `noeviction`, writes that would grow memory are refused with `-OOM` and reads still work.
- **INV-6 Ack implies durable (always):** under `appendfsync always`, no reply to a write leaves the server before the record for that write has been fsynced.
- **INV-7 Log order is execution order:** the log (and the replication stream) contains effects in exactly the order they were applied, so replay reproduces the same dataset (equal digest).
- **INV-8 Recovery never invents or reorders data:** recovery applies a prefix of the logged records. A torn tail is dropped (only the incomplete final record); damage in the middle stops startup with a clear error unless explicitly repaired.
- **INV-9 Compaction preserves state:** the dataset rebuilt from (new base + new incremental log) after a rewrite equals the live dataset at the end of the rewrite, even with writes during it.
- **INV-10 Replica convergence:** once the stream is drained, `DIGEST` on the replica equals `DIGEST` on the primary, after any sequence of disconnects and reconnects.
- **INV-11 Replication offsets are monotonic and byte-exact:** the replica's processed offset equals the number of stream bytes it applied; partial resync sends exactly the bytes after that offset or refuses.
- **INV-12 Replicas are read-only to clients:** a normal client's write on a replica returns `-READONLY` and changes nothing.
- **INV-13 Bounded input:** a frame larger than `proto-max-bulk-len` or an array longer than the limit is rejected before allocation.

There are no permission or money rules: Blink has no accounts, which is stated in `docs/STRUCTURE.md`.

## 4. Design the architecture
```
                ┌──────────────────────── blink-server (one Node process, one thread for data) ───────────────────────┐
 client ──TCP──►│ Connection ─► RespParser ─► Dispatcher ─► Engine (Keyspace + commands) ─► Reply encoder ─► socket    │
 (redis-cli,    │      ▲   (per socket,        (arity, flags,        │  effects (RESP bytes, absolute TTLs)          │
  ioredis, CLI) │      │    incremental)        READONLY, OOM)       ▼                                               │
                │      │                                    ┌── Propagator ───┐                                      │
                │  replies held until ◄── end-of-tick ──────┤                  ├──► Backlog (ring) ──► replica links  │
                │  flush (group commit)                     └──► AofWriter ────┘        (full sync: COW snapshot)    │
                │                                                  │ write() each tick; fsync: always | everysec | no   │
                │  timers: active expiry (hz=10), everysec fsync, replica ACKs, auto-rewrite check                   │
                └────────────────────────────────────────────────────┼─────────────────────────────────────────────────┘
                                                                     ▼
                                    data/appendonly/  manifest · base.N.aof · incr.N.aof   (RESP commands)
```
- **Engine (`src/core`)** owns the keyspace, the types, expiry, memory accounting and eviction. It is pure TypeScript with no Node imports, so the browser playground runs the same code. Commands return a reply value and a list of *effects* (the commands to log and replicate).
- **Server (`src/server`)** owns sockets, parsing, the end-of-tick flush, timers and config.
- **Persistence (`src/server/aof.ts`)** owns the manifest, the files, fsync policy, rewrite and loading.
- **Replication (`src/server/replication.ts`)** owns the backlog, replica links on the primary, and the link to the primary on a replica.
- **Boundaries:** the engine never touches I/O; the server never mutates the keyspace except through the engine; persistence and replication only consume effects, they never decide what a command does.
- **Communication:** synchronous function calls inside one event loop. The only asynchronous edges are socket writes, `everysec` fsync (libuv thread pool) and the replication link.

**Decisions and rejected alternatives**
- **Language: TypeScript on Node.** It is the only installed toolchain, and Node's single-threaded event loop is the same model as Redis's main thread, so atomicity, group commit and "never block the loop" are real constraints here, not simulated ones. Rejected: installing Go or Rust system-wide (against the environment rules). Cost: GC pauses and V8 object overhead; both are measured, not hidden.
- **One data thread (no locks).** Every command is atomic for free. Rejected: worker threads with sharded keyspaces (cross-shard commands such as MSET and the replication order become hard).
- **Group commit at end of tick.** All commands that arrive in one event-loop turn share one `write()` and, under `always`, one `fsync`, and replies are released only after it. Rejected: fsync per command (correct but needlessly slow); replying before fsync (breaks INV-6).
- **Log format = RESP commands** (like Redis's AOF), so `cat` shows it and one parser reads sockets, logs and the replication stream. Rejected: a binary record format with CRCs (better at detecting bit-rot; noted as a known limit).
- **Fork-less snapshot by key-level copy-on-write.** Node cannot `fork()` the heap the way Redis does. The rewrite walks the keyspace in small chunks across ticks; any key about to be mutated that has not yet been written to the snapshot is serialized first. Rejected: a synchronous dump (blocks every client for the whole dump) and deep-cloning the dataset (doubles memory up front).
- **Approximated LRU/LFU by sampling** (Redis's approach: sample `maxmemory-samples` keys into a 16-entry pool, evict the best candidate). Exact LRU would need a linked list touched on every read; it is kept only as a reference in the benchmark to measure how close sampling gets.
- **Memory accounting is logical**, an estimate from key, value and per-entry overhead sizes, not allocator bytes. JavaScript gives no per-object allocator size. The gap between the estimate and the real heap is measured and published.
- **Replication is PSYNC-shaped:** replication id + byte offset + a ring backlog; a new primary process gets a new replication id, so replicas full-sync after a primary restart. Rejected: persisting the replication id (more failover cases than this project needs).

## 5. Design the data model
- **Keyspace:** `Map<string, Entry>`. Keys and string values are *binary strings* (each byte is one char, latin1), so they are binary-safe and use V8's one-byte string representation.
- **Entry:** `{ type: 'string' | 'list' | 'hash', value, expireAt: number (ms epoch, 0 = none), lru: number (seconds clock), lfu: number (8-bit log counter), lfuTime: number (minutes clock), size: number (estimated bytes) }`.
  - string → `string` (integers are stored as strings and parsed on INCR; `OBJECT ENCODING` reports `int`, `embstr` or `raw` like Redis for familiarity)
  - list → a growable ring buffer (deque) so LPUSH/LPOP are O(1)
  - hash → `Map<string, string>`
- **Sampling indexes:** a `SampleSet` (array + position map, swap-remove) of all keys and one of keys with a TTL, so active expiry and eviction can pick random keys in O(1). Rejected: iterating the Map from a random start (biased and O(n)).
- **Constraints:** a key exists only with a non-empty value (popping the last element deletes the key); integers for INCR are signed 64-bit (checked with BigInt at the edges); bulk length ≤ `proto-max-bulk-len` (default 64 MB); array length ≤ 1,048,576.
- **On disk:** `<dir>/appendonly/manifest` (text, one file per line, replaced atomically: write tmp → fsync → rename → fsync dir), `blink.N.base.aof` (snapshot as RESP commands with absolute deadlines), `blink.N.incr.aof` (writes since that base).
- **Replication state:** `replid` (40 hex chars, random per primary process), `master_repl_offset` (bytes ever propagated), `backlog` (ring buffer, default 1 MB) holding the most recent stream bytes.
- **Lifecycle:** keys are created by writes; removed by DEL, by expiry (lazy or active), by eviction, or when a collection becomes empty. Every removal that is not a client DEL is turned into an explicit `DEL` effect so logs and replicas see it. Log files are replaced by rewrite; the old base and incrementals are deleted only after the new manifest is durable.

## 6. Design interfaces and contracts
- **Wire protocol:** RESP2. Requests: `*<n>\r\n$<len>\r\n<bytes>\r\n…` or inline (`PING\r\n`). Replies: `+OK`, `-ERR …`, `:<int>`, `$<len>…` / `$-1`, `*<n>` / `*-1`. HELLO 3 is refused with `-NOPROTO` so clients fall back to RESP2. Full command table with arity and flags in `docs/PROTOCOL.md`.
- **Errors:** Redis-compatible prefixes so clients map them: `ERR`, `WRONGTYPE`, `OOM`, `READONLY`, `NOPROTO`, `NOREPLICAS`, `EXECABORT` (not used). Messages follow Redis wording where clients match on them (`-ERR value is not an integer or out of range`, `-WRONGTYPE Operation against a key holding the wrong kind of value`).
- **Replication contract (primary ↔ replica):** replica sends `PING`, `REPLCONF listening-port <p>`, `REPLCONF capa psync2`, `PSYNC <replid|?> <offset|-1>`. Primary answers `+FULLRESYNC <replid> <offset>` followed by `$<len>\r\n<snapshot bytes>` and then the stream from `<offset>`, or `+CONTINUE <replid>` and the stream from the requested offset. The replica sends `REPLCONF ACK <offset>` every second; the primary may send `REPLCONF GETACK *`. The snapshot payload is Blink's own base-file format (RESP commands), **not RDB**, so a real Redis replica cannot sync from Blink and vice versa. That is stated in the docs.
- **Engine API (`src/core`):** `engine.execute(argv: string[], ctx) → { reply, effects }`, `engine.digest()`, `engine.snapshot()` iterator, `engine.activeExpireCycle(budgetMs)`, `engine.info()`.
- **CLI contracts:** `blink-server [--port 6400] [--dir ./data] [--appendonly yes] [--appendfsync always|everysec|no] [--maxmemory 64mb] [--maxmemory-policy allkeys-lru] [--replicaof host port] [config-file]`; `blink-cli [-h host] [-p port] [cmd args…]`; `blink-bench -c clients -n requests -t get,set [-P pipeline] [-d size]`; `blink-check-aof [--fix] <dir>`.
- **Web routes (archetype D):** `/` landing, `/playground`, `/docs`, `/benchmarks`; About is the landing footer plus README.
- **Versioning:** the wire protocol is RESP2 and stable. The on-disk format starts with a manifest line `format blink-aof 1`; an unknown version refuses to load.

## 7. Design business logic
- **Dispatch rules (in order):** unknown command → `-ERR unknown command`; wrong arity → `-ERR wrong number of arguments`; replica and write command from a normal client → `-READONLY`; write command flagged `denyoom` and memory over the limit after an eviction attempt → `-OOM`; then execute.
- **SET options:** NX and XX are mutually exclusive; at most one of EX/PX/EXAT/PXAT/KEEPTTL; EX/PX must be positive integers (`-ERR invalid expire time in 'set' command`); SET without KEEPTTL clears an existing TTL. Effect logged: `SET k v PXAT <abs>` (or plain `SET k v`), never the relative form (INV-4).
- **INCR family:** value must parse as a canonical signed 64-bit integer; overflow → `-ERR increment or decrement would overflow`. The result keeps the TTL.
- **EXPIRE family:** a deadline in the past deletes the key (effect `DEL`); a non-existent key returns 0. Effect: `PEXPIREAT k <abs>`. TTL returns -2 for a missing key, -1 for no TTL.
- **Lazy expiry:** every key lookup checks `expireAt <= now`; on a primary the key is deleted and a `DEL` effect is propagated; on a replica the lookup reports "missing" but does not delete (the primary's DEL will arrive), which keeps replicas from diverging (INV-3, INV-10).
- **Active expiry (primary only):** `hz` (default 10) times a second, sample 20 keys from the TTL index, delete the expired ones; repeat while more than 25% of the sample was expired and the time budget (25 ms per second by default) remains.
- **Eviction:** before executing a `denyoom` command, while `used_memory > maxmemory`: refill a 16-entry candidate pool by sampling `maxmemory-samples` (default 5) keys from the right index (all keys or TTL keys), scored by idle time (LRU), by inverse frequency (LFU), or by time to live (volatile-ttl); evict the best and emit `DEL`. If no candidate exists → `-OOM command not allowed when used memory > 'maxmemory'.`
- **LFU counter:** 8-bit logarithmic (Morris) counter, new keys start at 5; increment with probability `1 / ((counter − 5) × lfu-log-factor + 1)`; decay by one per `lfu-decay-time` minutes of idleness (Redis's scheme).
- **Fsync policy state machine:** `always`: write + fsync in the end-of-tick flush, then release replies. `everysec`: write in the flush, release replies, fsync in the thread pool once a second; if the previous fsync is still running for over 2 s, the flush waits (Redis's postponed-fsync rule) so the loss window stays bounded. `no`: write only; the OS decides.
- **Rewrite state machine:** `idle → started (new incr file opened, manifest written listing old base + old incrs + new incr) → snapshotting (chunked, COW) → base written and fsynced → manifest swapped (new base + new incr) → old files deleted → idle`. A crash at any point recovers from whichever manifest is on disk.
- **Replication state machines.** Replica: `connect → handshake → (FULLRESYNC: receive payload → flush dataset → load) | (CONTINUE) → streaming → (link lost) → wait 1 s, backoff to 5 s → connect`. Primary per replica: `handshake → waiting-snapshot (stream buffered for this replica) → sending-snapshot → online`; a replica whose buffered output exceeds `repl-output-limit` is disconnected and must resync.
- **Permissions:** none by design (no accounts, no AUTH). The server binds to 127.0.0.1 unless told otherwise, and the docs say so.

## 8. Map data and control flows
1. **`SET k v EX 10` under `fsync=always`.** socket `data` → parser yields `["SET","k","v","EX","10"]` (if the frame is partial, the bytes wait in the connection buffer) → dispatcher checks arity and memory (evicts if needed, emitting `DEL`s first) → engine stores `Entry{string, expireAt = now + 10000}` and returns `+OK` plus effect `SET k v PXAT <abs>` → propagator encodes the effect once: appends it to the AOF buffer, appends it to the backlog and to each online replica's socket → reply is queued on the connection, not sent. End of tick: `write(aof)`, `fsync(aof)`, then every queued reply from this tick is written to its socket. *Decisions:* arity/OOM/READONLY in the dispatcher; expiry made absolute in the engine. *Transformation:* relative → absolute TTL.
2. **`kill -9` and restart.** Start → read manifest → stream-parse base, then each incr, through the same RESP parser, executing each command with the engine in "loading" mode (no effects, no eviction, deadlines already absolute; keys already past their deadline are dropped after load). If the final incr ends mid-record → truncate the file to the last complete record (log a warning with the byte count). If a record in the middle is malformed → refuse to start and point at `blink-check-aof --fix`. Then accept connections.
3. **Replica reconnect.** Replica link drops → replica keeps `replid` and `offset` → reconnects, sends `PSYNC <replid> <offset>` → primary checks `replid == own && offset in [backlog_start, master_offset]` → `+CONTINUE` and the backlog bytes after `offset`, then live stream; else `+FULLRESYNC` → primary starts a COW snapshot to memory while buffering the stream for that replica → sends `$len` + snapshot, then the buffer → replica flushes, loads, and resumes at the snapshot offset. Replica applies each stream command via the engine (in "replicated" mode: may write while read-only, no eviction) and advances `offset` by that command's byte length; sends `REPLCONF ACK` each second.

## 9. Identify failure and security cases
| Case | What happens | Must still hold | Handling | Test |
|---|---|---|---|---|
| Partial frame (TCP splits a command) | parser has an incomplete frame | INV-1 | keep bytes, wait for more; never execute half a command | fuzz: random split points vs whole-buffer parse (`resp.fuzz.test.ts`) |
| Malformed frame (bad prefix, bad length, missing CRLF) | can't resync a byte stream safely | NFR-4 | reply `-ERR Protocol error: …`, close that connection only | fuzz: random bytes and mutated valid frames; server stays up (`server.test.ts`) |
| Huge declared bulk or array length | would allocate GBs | INV-13 | reject on the header before allocating | `resp.test.ts` limits; `server.test.ts` |
| Many clients INCR the same key | lost updates in a racy design | INV-2 | single data thread | 50 clients × 200 INCR = 10,000 (`concurrency.test.ts`) |
| Key read after TTL but before active cycle | stale value returned | INV-3 | lazy check on every lookup | `expiry.test.ts` (fake clock) |
| Many expired keys never read | memory held | FR-4 | active cycle with time budget | `expiry.test.ts` active-cycle rate |
| TTL replayed later | key lives longer after restart | INV-4 | absolute deadlines in log and stream | `aof.test.ts` restart after TTL passes |
| Memory over the limit | unbounded growth | INV-5 | evict before `denyoom` writes, `-OOM` if nothing evictable | `eviction.test.ts` |
| `kill -9` mid-write | lost acknowledged writes | INV-6, INV-8 | group commit; ack after fsync | `crash.test.ts` + `scripts/crash-drill.ts` |
| Power loss under `everysec` | unsynced page cache lost | NFR-1 (bounded loss) | fsync every second; flush waits if fsync lags >2 s | simulated power loss: truncate to last fsynced offset (`crash.test.ts`, drill) |
| Torn final record | half a command on disk | INV-8 | truncate to last complete record and start | `aof.test.ts` truncate at every byte of the tail |
| Corrupt record in the middle | loading would skip or misparse data | INV-8 | refuse to start; `blink-check-aof --fix` truncates at the damage | `aof.test.ts` |
| Crash during rewrite | two half-written file sets | INV-9 | manifest swap is the commit point | `aof.test.ts` (crash before swap) |
| Writes during rewrite | snapshot not point-in-time | INV-9 | key-level copy-on-write | `aof.test.ts` randomised writes during a chunked rewrite, digest compare |
| Replica link dies | replica stale | INV-10, INV-11 | reconnect with backoff; PSYNC from backlog or full sync | `replication.test.ts` |
| Backlog overrun while disconnected | partial resync impossible | INV-10 | full resync | `replication.test.ts` (tiny backlog) |
| Slow replica / huge output | primary memory grows | NFR-3 | `repl-output-limit` → disconnect, replica full-resyncs | `replication.test.ts` |
| Client writes to a replica | divergence | INV-12 | `-READONLY` | `replication.test.ts` |
| Key expires on replica before primary's DEL arrives | replica serves stale or diverges | INV-3, INV-10 | replica hides expired keys but never deletes them itself | `replication.test.ts` |
| Slow consumer (client not reading replies) | output buffer grows | availability | pause reading that socket while its write buffer is above a high-water mark | `server.test.ts` |
| Unauthorized access | anyone on the network can write | (no auth by design) | bind 127.0.0.1 by default; documented as a limit | README "Security" |
| Abuse: KEYS * on a big dataset | loop blocked | availability | documented (same as Redis); SCAN provided | docs |

---

## 10. Implement incrementally
1. **Slice 1:** RESP parser and encoder with fuzz tests; a TCP server with PING/ECHO; `blink-cli`.
2. **Slice 2:** engine with strings, keys and SET options; lazy and active expiry; lists and hashes.
3. **Slice 3:** memory accounting, eviction policies, eviction benchmark against exact LRU/LFU.
4. **Slice 4:** AOF writer with fsync policies and group commit; loading with torn-tail handling; crash drill.
5. **Slice 5:** rewrite (COW snapshot) with manifest; `blink-check-aof`.
6. **Slice 6:** replication: full sync, stream, backlog, partial resync, WAIT, ROLE; convergence drill.
7. **Slice 7:** `blink-bench`, published numbers; playground, landing, docs and benchmark pages; README.

## 11. Test and verify
The traceability table lives in `README.md` ("Invariants and the tests that prove them") so it stays next to the real results.

## 12. Deploy and observe
- Local only: `npm start` (server), `npm run web` (static site on 127.0.0.1:6480). The web site is static and could be hosted anywhere; it is not deployed from this repo.
- Observability: `INFO` sections (ops/s, keyspace hits/misses, expired/evicted keys, AOF sizes, last fsync, rewrite state, replication offsets and lag), one structured log line per notable event (start, load, rewrite, replica connect/disconnect, truncation).
- Known limits and next steps: see README.
