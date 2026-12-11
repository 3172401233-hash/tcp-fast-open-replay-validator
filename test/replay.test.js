import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TfoClient, Outcome, AttemptState } from '../src/index.js';
import { buildCluster, addReadyBackend } from './helpers.js';

function clientRequest(n) {
  return { method: 'POST', path: '/orders', body: `order-${n}` };
}

test('first SYN without cookie gets a fresh cookie and never submits early data', () => {
  const { cluster, proxyA } = buildCluster();
  addReadyBackend(cluster, 'be-1');
  const client = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });

  const outcome = proxyA.handleSyn(client.buildSyn(clientRequest(1)));
  assert.equal(outcome.outcome, Outcome.COOKIE_REFRESH);
  assert.equal(outcome.earlyDataSubmitted, false);
  assert.ok(outcome.newCookie);
  client.observe(outcome);

  // Retry with the issued cookie commits exactly once.
  const retry = proxyA.handleSyn(client.buildSyn(clientRequest(2), { backendId: 'be-1' }));
  assert.equal(retry.outcome, Outcome.COMMITTED);
  assert.equal(retry.earlyDataSubmitted, true);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 1);
});

test('retransmitted SYN on the same backend never commits early data twice', () => {
  const { cluster, proxyA } = buildCluster();
  addReadyBackend(cluster, 'be-1');
  const client = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });

  const cookie = proxyA.issueCookie(client.clientKey, client.connectionGeneration);
  client.setCookie(cookie);
  const syn = client.buildSyn(clientRequest(7), { backendId: 'be-1' });

  const first = proxyA.handleSyn(syn);
  const retransmit = proxyA.handleSyn(client.buildSyn(clientRequest(7), {
    retransmit: true,
    backendId: 'be-1',
  }));

  assert.equal(first.outcome, Outcome.COMMITTED);
  assert.equal(retransmit.outcome, Outcome.RETRANSMIT_DEDUP);
  assert.equal(retransmit.attemptState, AttemptState.COMMITTED);
  assert.equal(retransmit.earlyDataSubmitted, false);
  assert.equal(retransmit.previouslySubmitted, true);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 1);
  assert.equal(proxyA.counters.committed, 1);
  assert.equal(proxyA.counters.retransmitDedup, 1);
});

test('retransmitted SYN landing on a second backend is still deduplicated cluster-wide', () => {
  const { cluster, proxyA, proxyB } = buildCluster();
  addReadyBackend(cluster, 'be-1');
  addReadyBackend(cluster, 'be-2');
  const client = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });

  // Both proxies share the cluster tracker; cookie issued by A is unknown to B,
  // so simulate the load-balancer forwarding both SYNs to backends via proxy A
  // for cookie validity, while the second SYN targets be-2.
  const cookie = proxyA.issueCookie(client.clientKey, client.connectionGeneration);
  client.setCookie(cookie);

  const first = proxyA.handleSyn(client.buildSyn(clientRequest(9), { backendId: 'be-1' }));
  const retransmit = proxyA.handleSyn(client.buildSyn(clientRequest(9), {
    retransmit: true,
    backendId: 'be-2',
  }));

  assert.equal(first.outcome, Outcome.COMMITTED);
  assert.equal(retransmit.outcome, Outcome.RETRANSMIT_DEDUP);
  assert.equal(retransmit.backendId, 'be-1');
  const totalExecutions = ['be-1', 'be-2'].reduce(
    (sum, id) => sum + cluster.backendPool.getBackend(id).executionCount,
    0,
  );
  assert.equal(totalExecutions, 1);
});

test('NAT address/port reuse cannot bind an old cookie to the new connection', () => {
  const { cluster, proxyA } = buildCluster();
  addReadyBackend(cluster, 'be-1');
  const client = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });

  const oldCookie = proxyA.issueCookie(client.clientKey, 0);
  client.setCookie(oldCookie);
  assert.equal(proxyA.handleSyn(
    client.buildSyn(clientRequest(1), { backendId: 'be-1' }),
  ).outcome, Outcome.COMMITTED);

  // A new client reuses the same NAT address/port; connection generation bumps.
  // The old cookie is still presented (replay attempt) and must be rejected.
  client.reuseAddress(4000, { discardCookie: false });
  const replayed = proxyA.handleSyn(client.buildSyn(clientRequest(2), { backendId: 'be-1' }));
  assert.equal(replayed.outcome, Outcome.COOKIE_REFRESH);
  assert.equal(replayed.reason, 'STALE_GENERATION');
  assert.equal(replayed.earlyDataSubmitted, false);

  // After the fresh cookie, the new generation commits; old request executed once.
  client.observe(replayed);
  const next = proxyA.handleSyn(client.buildSyn(clientRequest(3), { backendId: 'be-1' }));
  assert.equal(next.outcome, Outcome.COMMITTED);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 2);
});

test('two different connections sending the same request never execute it twice', () => {
  const { cluster, proxyA } = buildCluster();
  addReadyBackend(cluster, 'be-1');
  const clientA = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });
  const clientB = new TfoClient({ clientId: 'c2', address: '10.0.0.2', port: 5000 });
  for (const client of [clientA, clientB]) {
    client.setCookie(proxyA.issueCookie(client.clientKey, client.connectionGeneration));
  }
  const request = clientRequest(42);

  const first = proxyA.handleSyn(clientA.buildSyn(request, { backendId: 'be-1' }));
  const second = proxyA.handleSyn(clientB.buildSyn(request, { backendId: 'be-1' }));

  assert.equal(first.outcome, Outcome.COMMITTED);
  assert.equal(second.outcome, Outcome.DUPLICATE_SUPPRESSED);
  assert.equal(second.reExecuted, false);
  assert.deepEqual(second.result, first.result);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 1);
});

test('SYN data from two attempts is never merged into one request', () => {
  const { cluster, proxyA } = buildCluster();
  addReadyBackend(cluster, 'be-1');
  const client = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });
  client.setCookie(proxyA.issueCookie(client.clientKey, client.connectionGeneration));

  const first = proxyA.handleSyn(client.buildSyn(clientRequest(1), { backendId: 'be-1' }));
  // A second, distinct attempt carries different data; it is its own attempt.
  const second = proxyA.handleSyn(client.buildSyn(clientRequest(2), { backendId: 'be-1' }));

  assert.equal(first.outcome, Outcome.COMMITTED);
  assert.equal(second.outcome, Outcome.COMMITTED);
  const backend = cluster.backendPool.getBackend('be-1');
  assert.equal(backend.executionCount, 2);
  assert.notDeepEqual(first.result, second.result);
});
