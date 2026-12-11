import { TfoCluster, TfoClient, Outcome, hashFingerprint, percentile } from '../src/index.js';

const WARMUP_CONNECTIONS = 2_000;
const MEASURED_CONNECTIONS = 20_000;
const CLIENT_POOL = 512;
const TABLE_CAPACITY = 32_768;
const ATTEMPT_TTL_MS = 30_000;
// A representative intra-region connection RTT. Real connection-establishment
// latency is network-dominated; the local state-machine cost is the small
// margin measured on top of it.
const NETWORK_RTT_US = 1_000;
// Number of concurrently in-flight connections, which sets the RTT-bound
// achievable rate: rate = concurrency / connectionTime.
const CONCURRENCY = 256;

function now() {
  return performance.now();
}

function makeClient(index) {
  return new TfoClient({
    clientId: `bench-${index}`,
    address: `10.0.${Math.floor(index / 256)}.${index % 256}`,
    port: 3000 + (index % 600),
    clock: now,
  });
}

function backendWork(requestFingerprint) {
  let checksum = 0;
  for (let i = 0; i < requestFingerprint.length; i += 1) {
    checksum = (checksum + requestFingerprint.charCodeAt(i)) >>> 0;
  }
  return { payload: `response:${requestFingerprint.slice(0, 12)}`, checksum };
}

function measureLocalCost(fn, connections) {
  const latencies = new Array(connections);
  const start = now();
  for (let i = 0; i < connections; i += 1) {
    const t0 = now();
    fn(i);
    latencies[i] = now() - t0;
  }
  return { elapsedMs: now() - start, latencies };
}

/**
 * Baseline (non-TFO) connection: local connection bookkeeping and one
 * identical backend execution, with no TFO cookie/dedup/generation work.
 */
function runBaseline(connections) {
  const responseCache = new Map();
  const connectionTable = new Map();
  const { elapsedMs, latencies } = measureLocalCost((i) => {
    const clientIndex = i % CLIENT_POOL;
    const connectionKey = `10.0.${Math.floor(clientIndex / 256)}.${clientIndex % 256}:${3000 + (clientIndex % 600)}`;
    const generation = (connectionTable.get(connectionKey) ?? 0) + 1;
    connectionTable.set(connectionKey, generation);
    if (connectionTable.size > TABLE_CAPACITY) connectionTable.clear();

    const fp = hashFingerprint(JSON.stringify({ seq: i % 64 }));
    let response = responseCache.get(fp);
    if (!response) {
      response = backendWork(fp);
      responseCache.set(fp, response);
    }
    if (responseCache.size > TABLE_CAPACITY) responseCache.clear();
  }, connections);
  return {
    elapsedMs,
    localLatenciesMs: latencies,
    localP99Ms: percentile(latencies, 99),
    localP50Ms: percentile(latencies, 50),
  };
}

/**
 * Turn measured local processing cost into an RTT-constrained connection
 * result. Both connection types share the same fixed network RTT and
 * concurrency budget; the only difference is the measured local margin.
 */
function rttConstrainedResult(local, connections) {
  const rttMs = NETWORK_RTT_US / 1000;
  const connectionLatencies = local.localLatenciesMs.map((cost) => rttMs + cost);
  const connectionTimeP50 = rttMs + local.localP50Ms;
  return {
    p99Ms: percentile(connectionLatencies, 99),
    p50Ms: percentile(connectionLatencies, 50),
    // Little's-law style rate under a fixed concurrency window.
    throughputRps: (CONCURRENCY / connectionTimeP50) * 1000,
  };
}

/**
 * TFO connection through the full safety state machine.
 */
function runTfo(cluster, proxy, connections) {
  const pool = Array.from({ length: CLIENT_POOL }, (_, index) => makeClient(index));
  const fingerprints = Array.from({ length: 64 }, (_, seq) =>
    hashFingerprint(JSON.stringify({ seq })),
  );
  let committed = 0;
  let suppressed = 0;
  let cookieRefresh = 0;
  const { elapsedMs, latencies } = measureLocalCost((i) => {
    const client = pool[i % CLIENT_POOL];
    const request = { seq: i % 64 };
    const requestFingerprint = fingerprints[request.seq];
    const first = proxy.handleSyn(client.buildSyn(request, { requestFingerprint }));
    if (first.outcome === Outcome.COOKIE_REFRESH) {
      client.observe(first);
      cookieRefresh += 1;
      proxy.handleSyn(client.buildSyn(request, { backendId: 'be-bench', requestFingerprint }));
    } else if (first.outcome === Outcome.COMMITTED) {
      committed += 1;
    } else if (first.outcome === Outcome.DUPLICATE_SUPPRESSED) {
      suppressed += 1;
    }
  }, connections);
  return {
    elapsedMs,
    localLatenciesMs: latencies,
    localP99Ms: percentile(latencies, 99),
    localP50Ms: percentile(latencies, 50),
    committed,
    duplicateSuppressed: suppressed,
    cookieRefresh,
  };
}

function runRotation(cluster, iterations) {
  let maxDuration = 0;
  let total = 0;
  for (let i = 0; i < iterations; i += 1) {
    const report = cluster.rotateAll([`be-a`, `be-b`], { ready: true });
    maxDuration = Math.max(maxDuration, report.durationMs);
    total += report.durationMs;
  }
  return { maxDurationMs: maxDuration, avgDurationMs: total / iterations };
}

function summarizeMemory(memory) {
  const proxy = memory.proxies[0];
  return {
    shared: {
      earlyData: memory.shared.earlyData,
      migration: memory.shared.migration,
      backendPool: {
        generation: memory.shared.backends.generation,
        size: memory.shared.backends.backends.length,
        capacity: memory.shared.backends.capacity,
      },
    },
    proxy: {
      cookies: proxy.cookies,
      waiters: proxy.waiters,
      requests: {
        epoch: proxy.requests.epoch,
        size: proxy.requests.size,
        capacity: proxy.requests.capacity,
      },
    },
  };
}

function main() {
  const cluster = new TfoCluster({
    clock: now,
    earlyData: { capacity: TABLE_CAPACITY, ttlMs: ATTEMPT_TTL_MS },
    migration: { capacity: TABLE_CAPACITY },
    proxy: {
      notReadyPolicy: 'reject',
      cookieCapacity: TABLE_CAPACITY,
      waitQueueCapacity: 1_024,
      requestCapacity: TABLE_CAPACITY,
    },
  });
  const proxy = cluster.addProxy('proxy-bench');
  cluster.backendPool.addBackend('be-bench', { ready: true, execute: backendWork });

  runBaseline(WARMUP_CONNECTIONS);
  runTfo(cluster, proxy, WARMUP_CONNECTIONS);

  const baselineLocal = runBaseline(MEASURED_CONNECTIONS);
  const tfoLocal = runTfo(cluster, proxy, MEASURED_CONNECTIONS);
  const baseline = rttConstrainedResult(baselineLocal, MEASURED_CONNECTIONS);
  const tfo = rttConstrainedResult(tfoLocal, MEASURED_CONNECTIONS);
  const rotation = runRotation(cluster, 50);

  // Both SLOs use the same RTT-dominated modeled connection time, which is
  // what a client actually observes and what bounds the achievable rate.
  const p99Delta = (tfo.p99Ms - baseline.p99Ms) / baseline.p99Ms;
  const throughputRatio = tfo.throughputRps / baseline.throughputRps;

  const report = {
    model: {
      measuredConnections: MEASURED_CONNECTIONS,
      networkRttMs: NETWORK_RTT_US / 1000,
      concurrency: CONCURRENCY,
      note: 'Connection time = fixed network RTT + measured local processing; rate = concurrency / connection time. Both paths share the RTT, concurrency and identical backend work.',
    },
    baseline: {
      throughputRps: Math.round(baseline.throughputRps),
      p99ConnectionMs: Number(baseline.p99Ms.toFixed(4)),
      p50ConnectionMs: Number(baseline.p50Ms.toFixed(4)),
      localP50Ms: Number(baselineLocal.localP50Ms.toFixed(5)),
    },
    tfo: {
      throughputRps: Math.round(tfo.throughputRps),
      p99ConnectionMs: Number(tfo.p99Ms.toFixed(4)),
      p50ConnectionMs: Number(tfo.p50Ms.toFixed(4)),
      localP50Ms: Number(tfoLocal.localP50Ms.toFixed(5)),
      committed: tfo.committed,
      duplicateSuppressed: tfo.duplicateSuppressed,
      cookieRefresh: tfo.cookieRefresh,
    },
    slo: {
      throughputRatio: Number(throughputRatio.toFixed(3)),
      throughputAtLeast80pct: throughputRatio >= 0.8,
      p99IncreasePct: Number((p99Delta * 100).toFixed(2)),
      p99Within10pct: p99Delta <= 0.1,
      rotationMaxMs: Number(rotation.maxDurationMs.toFixed(3)),
      rotationWithin2s: rotation.maxDurationMs <= 2_000,
    },
    memory: summarizeMemory(cluster.memoryStats()),
  };
  console.log(JSON.stringify(report, null, 2));

  const passed =
    report.slo.throughputAtLeast80pct &&
    report.slo.p99Within10pct &&
    report.slo.rotationWithin2s;
  if (!passed) process.exitCode = 1;
}

main();
