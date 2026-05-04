# Blink: application structure record

Applies `Ideas/Docs/App_Structure_Standard.md` to module 25 of programme P7. The archetype is
**D (engine / library)**: Blink is a server you talk to over TCP with a CLI or any RESP client, and
a browser playground runs the same engine code. There are no user accounts, so most of the
standard's identity and account sections do not apply; the reason is given for each one.

Status words: **Build** (implemented), **Adapt** (implemented in a different or reduced form, which
is described), **N/A** (absent on purpose).

| Section | Status | Notes or reason |
|---|---|---|
| 1 Landing | Adapt | README-first, plus a small static site. `web/index.html` (served at `/` by `npm run web`): what Blink is, the guarantees with links to the tests that prove them, measured numbers, and CTAs "Open the playground" (primary) and "Read the docs" (secondary). No logos, testimonials or user counts. |
| 2 Explore | Adapt (playground) | `web/playground.html`: the real engine (`src/core`) bundled for the browser, with a command console, a live keyspace view with TTL countdowns, a memory bar showing evictions, the append-only log as it is written, and a simulated replica you can disconnect and reconnect. It states which parts are simulated (no disk, no TCP). |
| 2 Pricing | N/A | Free, open learning project. Nothing is sold. |
| 2 About | Adapt | Landing footer and README "Status and limits": who built it, why, inspiration credit, and that it is not for production. No separate page, because it would repeat the README. |
| 2 Contact | Adapt | Repository issues once the repo is public. No form, so there is no spam surface. |
| 2 Documentation | Build | `README.md` (quick start, concepts, results, limits, what I got wrong), `docs/PROTOCOL.md` (every supported command, with arity, flags and differences from Redis), `docs/BLUEPRINT.md` (design), and `web/docs.html` (the command reference as a page). |
| 3 Sign up / Log in | N/A | No accounts. A cache server on localhost has clients, not users. |
| 4 Email verification | N/A | No accounts or email. |
| 4 OTP | N/A | No accounts or sensitive actions tied to a person. |
| 4 OAuth | N/A | No third-party identity is needed. |
| 4 Password recovery | N/A | No passwords. (Redis's `AUTH`/ACL is also out of scope; see README limits.) |
| 5 Onboarding | N/A | Replaced by the README quick start (three commands) and the playground's preset scenarios. |
| 6 Main workspace | Adapt (playground) | The playground is the workspace in the browser; the CLI (`blink-cli`) is the workspace in a terminal. |
| 7 Dashboard | Adapt | `INFO` is the dashboard (memory, persistence, stats, replication, keyspace). The playground shows the same counters live. |
| 7 Explore / Discover | N/A | Nothing to browse. `SCAN`/`KEYS` cover discovery inside a dataset. |
| 7 Products / Services | N/A | Not a catalogue product. |
| 7 Projects / Workspace | N/A | The dataset is the only object; there is one database (DB 0). |
| 7 Analytics / Reports | Adapt (benchmarks) | `web/benchmarks.html`, `bench/results/*.json` and the README "Benchmarks" section: ops/s and p50/p99 for GET and SET at several client counts, eviction hit rates against exact policies, with machine and method stated. |
| 7 Notifications | N/A | No users to notify. Server events go to the log. |
| 7 Messages / Inbox | N/A | Users do not communicate. |
| 7 User profile | N/A | No users. |
| 8 Settings | Adapt | `CONFIG GET/SET` at runtime, command-line flags and an optional config file (`blink-server --help`). |
| 8 Billing | N/A | Nothing is charged. |
| 8 Subscription | N/A | Nothing is charged. |
| 8 Security settings | N/A | No accounts. Network exposure is the security setting: binds to 127.0.0.1 by default and documents that there is no AUTH or TLS. |
| 8 Help and support | Adapt | README "Known limits", `docs/PROTOCOL.md`, `blink-cli` `HELP`, and issues. |
| 9 Logout | N/A | No sessions. `QUIT` closes a connection. |
| 9 Deactivation | N/A | No accounts. |
| 9 Deletion | N/A | No personal data. `FLUSHALL` and deleting the data directory remove everything. |

## Archetype D routes

| Route | Status |
|---|---|
| `/` | Landing (Adapt: README-first, small static site) |
| `/docs` | Build: `web/docs.html`, generated from `README.md` and the live command registry |
| `/playground` | Build: `web/playground.html` |
| `/benchmarks` | Build: `web/benchmarks.html`, generated from the README results (which cite `bench/results/`) |
| `/about` | Adapt: landing footer and README |

## Quality gates (standard §8) as they apply

- **E2E flows:** the only browser flow is landing → playground → run commands. `scripts/screenshots.mjs`
  (Playwright) shoots every page at 1440, 768 and 390, fails on console errors or horizontal overflow,
  and drives the playground (presets, a typed command, cutting and reconnecting the replica, checking
  the two digests match). The account flows in §8.1 are N/A.
- **Design gate:** the landing was built with the `design-taste-frontend` skill and its gate ran three
  rounds; it ended `GATE: OPEN 1`: the heading check does not accept the card title "Append-only log,
  written before each reply" as naming a product part. copy-lint: 0 FAIL, 1 WARN (the benchmark table
  reads as a stat strip; kept, because measured results with their setup are that section's point).
- **Security checklist:** N/A for accounts. What does apply: bounded input sizes (fuzz tested),
  localhost binding by default, no secrets in the repo, zero runtime dependencies.
- **Honesty:** the landing page and README credit Redis as the inspiration, say plainly that the
  snapshot format is not RDB and that there is no AUTH, TLS, cluster or failover, and publish the
  benchmark setup beside every number.
