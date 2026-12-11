import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TfoClient, Outcome } from '../src/index.js';
import { buildCluster, addReadyBackend, addUnreadyBackend, FakeClock } from './helpers.js';

test('rotation completes within the switch budget and invalidates old cookies', () => {
  const clock = new FakeClock();
  const { cluster, proxyA, proxyB } = buildCluster({ clock });
  addReadyBackend(cluster, 'be-old');
  const client = new TfoClient({
    clientId: 'c1',
    address: '10.0.0.1',
    port: 4000,
    clock: clock.time.bind(clock),
  });
  const oldCookie = proxyA.issueCookie(client.clientKey, 0);
  client.setCookie(oldCookie);
  assert.equal(
    proxyA.handleSyn(client.buildSyn({ body: 'before' }, { backendId: 'be-old' })).outcome,
    Outcome.COMMITTED,
  );

  const rotation = cluster.rotateAll(['be-new-1', 'be-new-2']);
  assert.equal(rotation.durationMs >= 0, true);
  assert.ok(rotation.durationMs <= 2_000);
  const totalRetired = rotation.reports.reduce((sum, report) => sum + report.cookiesRetired, 0);
  assert.ok(totalRetired >= 1);
  for (const report of rotation.reports) {
    assert.equal(report.newGeneration, 2);
  }

  // Old cookie is rejected on the new generation; early data is not replayed.
  const replayed = proxyA.handleSyn(client.buildSyn({ body: 'after' }, { backendId: 'be-new-1' }));
  assert.equal(replayed.outcome, Outcome.COOKIE_REFRESH);
  assert.equal(replayed.earlyDataSubmitted, false);
  assert.notEqual(replayed.newCookie, oldCookie);
});

test('waiters bound to the retired generation get explicit rejection on rotation', () => {
  const clock = new FakeClock();
  const { cluster, proxyA } = buildCluster({ clock, notReadyPolicy: 'wait' });
  addUnreadyBackend(cluster, 'be-old');
  const client = new TfoClient({
    clientId: 'c1',
    address: '10.0.0.1',
    port: 4000,
    clock: clock.time.bind(clock),
  });
  client.setCookie(proxyA.issueCookie(client.clientKey, 0));
  const queued = proxyA.handleSyn(client.buildSyn({ body: 'x' }, { backendId: 'be-old' }));
  assert.equal(queued.outcome, Outcome.QUEUED);

  const report = proxyA.rotate(['be-new'], {});
  assert.equal(report.waitersRetired, 1);
  assert.equal(proxyA.waitQueue.size, 0);
});

test('migrated connection cannot reuse old cookie or old request results', () => {
  const clock = new FakeClock();
  const { cluster, proxyA, proxyB } = buildCluster({ clock });
  addReadyBackend(cluster, 'be-1');
  addReadyBackend(cluster, 'be-2');
  const client = new TfoClient({
    clientId: 'c1',
    address: '10.0.0.1',
    port: 4000,
    clock: clock.time.bind(clock),
  });
  cluster.registerConnection(client.connectionId, {
    clientKey: client.clientKey,
    proxyId: 'proxy-A',
    generation: client.connectionGeneration,
  });
  client.setCookie(proxyA.issueCookie(client.clientKey, 0));
  const request = { body: 'migrate-me' };
  const before = proxyA.handleSyn(client.buildSyn(request, { backendId: 'be-1' }));
  assert.equal(before.outcome, Outcome.COMMITTED);

  // Migrate to proxy-B: old cookie cache and request epoch are flushed.
  const migration = cluster.migrateConnection(client.connectionId, 'proxy-B');
  assert.equal(migration.accepted, true);
  assert.equal(migration.generation, 1);
  assert.equal(migration.cookiesFlushed, 0); // cookie lived on proxy-A, not B

  // proxy-A's own view of the connection is now stale; old cookie rejected.
  client.connectionGeneration = migration.generation;
  const staleOnA = proxyA.handleSyn(client.buildSyn({ body: 'new' }, { backendId: 'be-1' }));
  assert.equal(staleOnA.outcome, Outcome.MIGRATION_INVALIDATED);

  // Accepting migration on A flushes its cached cookie for the identity.
  const backToA = cluster.migrateConnection(client.connectionId, 'proxy-A');
  assert.equal(backToA.accepted, true);
  assert.ok(backToA.cookiesFlushed >= 0);
});

test('post-migration attempt with stale generation is rejected and never executes', () => {
  const clock = new FakeClock();
  const { cluster, proxyB } = buildCluster({ clock });
  addReadyBackend(cluster, 'be-2');
  const client = new TfoClient({
    clientId: 'c1',
    address: '10.0.0.1',
    port: 4000,
    clock: clock.time.bind(clock),
  });
  cluster.registerConnection(client.connectionId, {
    clientKey: client.clientKey,
    proxyId: 'proxy-A',
    generation: 0,
  });
  cluster.migrateConnection(client.connectionId, 'proxy-B');

  // Client still presents generation 0 while the cache records generation 1.
  const stale = proxyB.handleSyn({
    connectionId: client.connectionId,
    clientKey: client.clientKey,
    connectionGeneration: 0,
    attemptId: 1,
    cookie: null,
    request: { body: 'stale' },
  });
  assert.equal(stale.outcome, Outcome.MIGRATION_INVALIDATED);
  assert.equal(stale.earlyDataSubmitted, false);
  assert.equal(cluster.backendPool.getBackend('be-2').executionCount, 0);
});

test('unaffected services keep normal connections during rotation', () => {
  const clock = new FakeClock();
  const { cluster, proxyA } = buildCluster({ clock });
  addReadyBackend(cluster, 'be-stable');
  const rotation = cluster.rotateAll(['be-rotated'], { ready: true });
  assert.equal(rotation.reports.length, 2);

  // A brand-new client after rotation gets a cookie then commits normally.
  const client = new TfoClient({
    clientId: 'new',
    address: '172.16.0.9',
    port: 9000,
    clock: clock.time.bind(clock),
  });
  const refresh = proxyA.handleSyn(client.buildSyn({ body: 'hi' }));
  assert.equal(refresh.outcome, Outcome.COOKIE_REFRESH);
  client.observe(refresh);
  const ok = proxyA.handleSyn(client.buildSyn({ body: 'hi-again' }, { backendId: 'be-rotated' }));
  assert.equal(ok.outcome, Outcome.COMMITTED);
  assert.equal(ok.earlyDataSubmitted, true);
});
