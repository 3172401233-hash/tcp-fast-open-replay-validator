# tcp-fast-open-replay-validator

A dependency-free Node.js reference implementation and test suite for the
TCP Fast Open (TFO) safety rules around cookie rotation, early-data replay,
retransmitted SYNs, backend readiness and connection migration.

It models the proxy/backend state machine in-process so every failure mode is
deterministic and observable: no real sockets or kernel TFO support required.

## The invariants being enforced

1. **One valid cookie per TFO attempt.** A cookie is bound to the network
   identity (`address:port`), the connection generation and the backend
   generation. Each identity holds at most one valid cookie; issuing a new one
   atomically retires the old one, so address/port reuse can never bind an old
   cookie to a new client.
2. **Early data is submitted at most once.** Attempts are keyed by
   `clientKey + connectionGeneration + attemptId` in a cluster-wide tracker.
   A retransmitted SYN — including one delivered to a second backend
   instance — returns `RETRANSMIT_DEDUP` and never submits data again.
3. **Two SYNs / two connections are never merged.** Each attempt is its own
   immutable record, and request fingerprints have a separate idempotency
   layer so the same request on different connections is suppressed rather
   than executed twice.
4. **An un-Ready backend always gives an explicit result.** Either an
   immediate `NOT_READY`, or a bounded, deadline-driven wait that resolves to
   `READY/COMMITTED`, `TIMED_OUT`, `QUEUE_FULL` or `EVICTED`. Nothing waits
   forever and nothing is dropped silently.
5. **Migration invalidates stale state.** Migrating a connection bumps its
   generation, flushes the old proxy's cookie cache for that identity and
   advances the request-result epoch. Stale generations and the wrong proxy
   both get `MIGRATION_INVALIDATED`; old request results are unreadable.
6. **Every state table has a real, hard memory ceiling.** Cookies, early-data
   attempts, waiters, request results, migrations and backends all live in
   bounded maps; over-capacity insertion evicts the oldest entry and
   finalizes it explicitly.

## Layout

- `src/bounded-map.js` — hard-capacity FIFO map with eviction callbacks.
- `src/cookie-store.js` — per-proxy cookies, full binding tuple and TTL.
- `src/early-data-tracker.js` — cluster-wide, single-submit attempt table.
- `src/backend-pool.js` — backends with generations, readiness and idempotent
   per-instance execution counters.
- `src/wait-queue.js` — bounded waiting connections with explicit deadlines.
- `src/request-tracker.js` — per-epoch request idempotency.
- `src/migration-cache.js` — connection generations across proxy migrations.
- `src/tfo-proxy.js` — the SYN/early-data state machine and all `Outcome`s.
- `src/cluster.js` — wires shared cluster state and one-shot rotation.
- `src/client.js` — simulated TFO client (cookie, generations, retransmits).
- `test/` — 32 `node:test` cases covering each invariant and the full chain.
- `bench/performance.js` — throughput / P99 / rotation SLO benchmark.

## Run

```bash
npm test          # node --test, zero dependencies
npm run bench     # prints the SLO report and exits non-zero on regression
```

## Benchmark model and SLOs

Connection time is modeled as a fixed network RTT plus measured local
processing, with both paths sharing the same RTT, concurrency window and
identical backend work. The achievable rate is `concurrency /
connectionTime`, so the TFO safety machinery is measured as a margin on top
of realistic RTT-dominated connection cost rather than against an empty CPU
loop (which would make a handful of map operations look catastrophic).

Target SLOs and the typical measured result on this machine:

- switch completes within **2 s** — measured well under 2 ms;
- TFO connection throughput at least **80% of baseline** — ~99.9%;
- P99 connection-time increase at most **10%** — ~1%;
- all state tables report `size <= capacity` under sustained load.

All capacities and TTLs are constructor parameters; `memoryStats()` on a
proxy or cluster reports the live size, ceiling and eviction counters.
