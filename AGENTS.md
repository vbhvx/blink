<!-- senior-loop -->
# Blink
An in-memory key-value cache server, written from scratch in TypeScript: a RESP wire protocol that existing clients speak, key expiry, a memory cap with LRU and LFU eviction, an append-only log that survives `kill -9`, and replicas that resync after a cut link. Zero runtime dependencies.

## Stack
TypeScript on Node 23.6+ (no database, runs `.ts` directly), Node test runner

## Run locally
```bash
npm install
npm start
```

## Check your work
```bash
npm test
npm run typecheck
```

## Layout
- `bench/`
- `bin/`
- `scripts/`
- `src/`: core, server
- `test/`
- `web/src/`

## Rules
- Before writing code, explain your plan in plain English and wait for my OK.
- Make small changes: one slice a user can do end to end, readable in about two minutes.
- Never delete or rewrite files I did not mention.
- No new libraries, and no changes to stored data shapes, without asking.
- If the same bug survives two fixes, stop and tell me what you learned so I can restart clean.
- In your summary, point me to every changed line that touches money, deletes or reshapes data, controls access, or sends data outside the app.

## Done means
Tests pass, and I have run it and seen the output myself.
