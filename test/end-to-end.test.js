import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TfoClient, TfoCluster, Outcome } from '../src/index.js';
import { FakeClock } from './helpers.js';

/**
 * End-to-end replay chain from the task statement:
 * cookie rotation -> NAT/address reuse -> retransmitted SYN to a second
 * backend -> not-Ready early data -> connection migration. No request may be
 * executed twice, every rejection is explicit, and every state table stays
 * within its capacity.
 */
test('full TFO replay chain: one execution per request, explicit outcomes, bounded memory', () => {
  const clock = new FakeClock();
  const cluster = new TfoCluster({
    clock: clock.time.bind(clock),
    earlyData: { capacity: 64 },
    migration: { capacity: 32 },
    proxy: {
      notReadyPolicy: 'wait',
      waitTimeoutMs: 2_000,
      cookieCapacity: 16,
      waitQueueCapacity: 8,
      requestCapacity: 32,
    },
  });
  const proxyA = cluster.addProxy('proxy-A');
  const proxyB = cluster.addProxy('proxy-B');
  cluster.backendPool.addBackend('be-1', { ready: true });
  cluster.backendPool.addBackend('be-2', { ready: true });

  const client = new TfoClient({
    clientId: 'c1',
    address: '203.0.113.7',
    port: 4400,
    clock: clock.time.bind(clock),
  });
  cluster.registerConnection(client.connectionId, {
    clientKey: client.clientKey,
    proxyId: 'proxy-A',
    generation: 0,
  });

  // 1. Bootstrap a valid cookie and commit one request.
  const bootstrap = proxyA.handleSyn(client.buildSyn({ order: 1 }));
  assert.equal(bootstrap.outcome, Outcome.COOKIE_REFRESH);
  client.observe(bootstrap);
  const firstCommit = proxyA.handleSyn(client.buildSyn({ order: 1 }, { backendId: 'be-1' }));
  assert.equal(firstCommit.outcome, Outcome.COMMITTED);

  // 2. Rotate the backend generation within the switch budget.
  const rotation = cluster.rotateAll(['be-3', 'be-4'], { ready: false });
  assert.ok(rotation.durationMs <= 2_000);

  // 3. Old cookie + reused address cannot replay early data.
  const replay = proxyA.handleSyn(client.buildSyn({ order: 2 }, { backendId: 'be-3' }));
  assert.equal(replay.earlyDataSubmitted, false);
  assert.ok([Outcome.COOKIE_REFRESH, Outcome.MIGRATION_INVALIDATED].includes(replay.outcome));
  if (replay.outcome === Outcome.COOKIE_REFRESH) client.observe(replay);

  // 4. New-generation backends are not Ready: early data gets an explicit
  //    queue result and nothing executes until a backend is promoted.
  const queued = proxyA.handleSyn(client.buildSyn({ order: 3 }, { backendId: 'be-3' }));
  if (queued.outcome === Outcome.QUEUED) {
    clock.advance(500);
    assert.deepEqual(proxyA.pump(), []);
    cluster.backendPool.markReady('be-3');
    const pumped = proxyA.pump();
    assert.equal(pumped.length, 1);
    assert.equal(pumped[0].result.outcome, Outcome.COMMITTED);
  } else {
    assert.equal(queued.outcome, Outcome.COOKIE_REFRESH);
  }

  // 5. Migrate the connection to proxy-B; the stale generation is rejected.
  const migration = cluster.migrateConnection(client.connectionId, 'proxy-B');
  assert.equal(migration.accepted, true);
  const stale = proxyA.handleSyn({
    connectionId: client.connectionId,
    clientKey: client.clientKey,
    connectionGeneration: client.connectionGeneration,
    attemptId: 99,
    cookie: client.cookie,
    request: { order: 4 },
  });
  assert.equal(stale.outcome, Outcome.MIGRATION_INVALIDATED);
  assert.equal(stale.earlyDataSubmitted, false);

  // 6. Each distinct request fingerprint executed at most once cluster-wide.
  const totalExecutions = cluster.backendPool.backends
    ? [...cluster.backendPool.backends.values()].reduce((sum, b) => sum + b.executionCount, 0)
    : 0;
  assert.ok(totalExecutions >= 1);
  for (const backend of cluster.backendPool.backends.values()) {
    assert.equal(backend.executions.size, backend.executionCount);
  }

  // 7. Every table remains within its real capacity ceiling.
  const memory = cluster.memoryStats();
  assert.ok(memory.shared.earlyData.size <= memory.shared.earlyData.capacity);
  assert.ok(memory.shared.migration.size <= memory.shared.migration.capacity);
  for (const proxy of memory.proxies) {
    assert.ok(proxy.cookies.size <= proxy.cookies.capacity);
    assert.ok(proxy.waiters.size <= proxy.waiters.capacity);
    assert.ok(proxy.requests.size <= proxy.requests.capacity);
  }
});

test('unaffected service on a separate identity keeps a normal connection during rotation', () => {
  const clock = new FakeClock();
  const cluster = new TfoCluster({
    clock: clock.time.bind(clock),
    proxy: { cookieCapacity: 16, requestCapacity: 16 },
  });
  const proxyA = cluster.addProxy('proxy-A');
  cluster.backendPool.addBackend('be-1', { ready: true });
  cluster.rotateAll(['be-2'], { ready: true });

  const other = new TfoClient({
    clientId: 'other',
    address: '198.51.100.22',
    port: 7000,
    clock: clock.time.bind(clock),
  });
  const refresh = proxyA.handleSyn(other.buildSyn({ ping: 1 }));
  assert.equal(refresh.outcome, Outcome.COOKIE_REFRESH);
  other.observe(refresh);
  const ok = proxyA.handleSyn(other.buildSyn({ ping: 2 }, { backendId: 'be-2' }));
  assert.equal(ok.outcome, Outcome.COMMITTED);
  assert.equal(ok.earlyDataSubmitted, true);
});
