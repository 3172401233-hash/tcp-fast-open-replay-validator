import { test } from 'node:test';
import assert from 'node:assert/strict';
import {
  BoundedMap,
  EarlyDataTracker,
  WaitQueue,
  RequestTracker,
  MigrationCache,
  Outcome,
  TfoClient,
  AttemptState,
} from '../src/index.js';
import { buildCluster, addReadyBackend, FakeClock } from './helpers.js';

test('BoundedMap never exceeds capacity and reports evictions', () => {
  const evicted = [];
  const map = new BoundedMap(3, (key) => evicted.push(key));
  for (let i = 0; i < 10; i += 1) map.set(`k${i}`, i);
  assert.equal(map.size, 3);
  assert.equal(map.dropped, 7);
  assert.deepEqual(evicted, ['k0', 'k1', 'k2', 'k3', 'k4', 'k5', 'k6']);
});

test('EarlyDataTracker finalizes in-flight attempts as EVICTED, never silently overwrites', () => {
  const clock = new FakeClock();
  const tracker = new EarlyDataTracker({ capacity: 2, clock: clock.time.bind(clock) });
  const makeSyn = (n) => ({
    clientKey: `h:${n}`,
    connectionGeneration: 0,
    attemptId: n,
    requestFingerprint: `fp-${n}`,
  });
  const r1 = tracker.register(makeSyn(1));
  tracker.register(makeSyn(2));
  assert.equal(tracker.stats().inFlight, 2);
  tracker.register(makeSyn(3)); // forces eviction of attempt 1
  const evictedEntry = tracker.lastEvicted.entry;
  assert.equal(evictedEntry.state, AttemptState.EVICTED);
  assert.ok(evictedEntry.endedAt);
  assert.equal(tracker.stats().size, 2);
});

test('RequestTracker clears all cached results when its epoch advances', () => {
  const clock = new FakeClock();
  const requests = new RequestTracker({ capacity: 4, clock: clock.time.bind(clock) });
  const claim = requests.claim('fp-1', 0);
  requests.complete('fp-1', { ok: true });
  assert.equal(claim.duplicate, false);
  assert.equal(requests.claim('fp-1', 0).duplicate, true);
  requests.bumpEpoch();
  assert.equal(requests.size, 0);
  assert.equal(requests.claim('fp-1', 1).duplicate, false);
});

test('MigrationCache eviction is explicit; evicted connection cannot pass the gate', () => {
  const cache = new MigrationCache({ capacity: 2 });
  cache.register('c1', { clientKey: 'h:1', proxyId: 'p1' });
  cache.register('c2', { clientKey: 'h:2', proxyId: 'p1' });
  cache.register('c3', { clientKey: 'h:3', proxyId: 'p1' });
  assert.equal(cache.stats().size, 2);
  assert.equal(cache.isCurrent('c1', 0, 'p1').current, false);
  assert.equal(cache.isCurrent('c2', 0, 'p1').current, true);
});

test('WaitQueue capacity eviction finalizes the displaced waiter', () => {
  const clock = new FakeClock();
  const queue = new WaitQueue({ capacity: 2, clock: clock.time.bind(clock) });
  for (let i = 0; i < 3; i += 1) {
    assert.equal(queue.enqueue(`a${i}`, { backendId: 'b', backendGeneration: 1 }), true);
  }
  assert.equal(queue.size, 2);
  assert.ok(queue.stats().evicted >= 1);
});

test('WaitQueue tryEnqueue returns false when full so the proxy can signal QUEUE_FULL', () => {
  const clock = new FakeClock();
  const queue = new WaitQueue({ capacity: 1, clock: clock.time.bind(clock) });
  assert.equal(queue.tryEnqueue('a1', { backendId: 'b', backendGeneration: 1 }), true);
  assert.equal(queue.tryEnqueue('a2', { backendId: 'b', backendGeneration: 1 }), false);
});

test('proxy memoryStats expose real ceilings for every bounded table', () => {
  const { cluster, proxyA } = buildCluster({});
  addReadyBackend(cluster, 'be-1');
  const stats = proxyA.memoryStats();
  assert.equal(stats.cookies.size <= stats.cookies.capacity, true);
  assert.equal(stats.waiters.size <= stats.waiters.capacity, true);
  assert.equal(stats.requests.size <= stats.requests.capacity, true);
  assert.equal(stats.earlyData.size <= stats.earlyData.capacity, true);
  assert.equal(stats.migrations.size <= stats.migrations.capacity, true);

  const clusterStats = cluster.memoryStats();
  assert.ok(Array.isArray(clusterStats.proxies));
  assert.equal(clusterStats.proxies.length, 2);
});

test('sustained load stays within every capacity ceiling', () => {
  const clock = new FakeClock();
  const { cluster, proxyA } = buildCluster({
    clock,
    cookieCapacity: 8,
    waitQueueCapacity: 4,
    requestCapacity: 16,
    earlyDataCapacity: 32,
  });
  addReadyBackend(cluster, 'be-1');
  for (let i = 0; i < 200; i += 1) {
    const client = new TfoClient({
      clientId: `c${i}`,
      address: `10.0.${Math.floor(i / 50)}.${i % 50}`,
      port: 3000 + (i % 30),
      clock: clock.time.bind(clock),
    });
    const first = proxyA.handleSyn(client.buildSyn({ seq: i }));
    if (first.outcome === Outcome.COOKIE_REFRESH) client.observe(first);
    proxyA.handleSyn(client.buildSyn({ seq: i }, { backendId: 'be-1' }));
  }
  const stats = proxyA.memoryStats();
  assert.ok(stats.cookies.size <= 8);
  assert.ok(stats.requests.size <= 16);
  assert.ok(stats.earlyData.size <= 32);
  assert.ok(stats.waiters.size <= 4);
});
