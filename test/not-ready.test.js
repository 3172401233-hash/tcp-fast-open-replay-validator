import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TfoClient, Outcome } from '../src/index.js';
import { buildCluster, addUnreadyBackend, FakeClock } from './helpers.js';

test('reject policy: unready backend returns an explicit NOT_READY and submits nothing', () => {
  const { cluster, proxyA } = buildCluster({ notReadyPolicy: 'reject' });
  addUnreadyBackend(cluster, 'be-1');
  const client = new TfoClient({ clientId: 'c1', address: '10.0.0.1', port: 4000 });
  client.setCookie(proxyA.issueCookie(client.clientKey, 0));

  const outcome = proxyA.handleSyn(client.buildSyn({ body: 'x' }, { backendId: 'be-1' }));
  assert.equal(outcome.outcome, Outcome.NOT_READY);
  assert.equal(outcome.earlyDataSubmitted, false);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 0);
});

test('wait policy: queued attempt commits once backend becomes Ready, within the deadline', () => {
  const clock = new FakeClock();
  const { cluster, proxyA } = buildCluster({
    clock,
    notReadyPolicy: 'wait',
    waitTimeoutMs: 2_000,
  });
  addUnreadyBackend(cluster, 'be-1');
  const client = new TfoClient({
    clientId: 'c1',
    address: '10.0.0.1',
    port: 4000,
    clock: clock.time.bind(clock),
  });
  client.setCookie(proxyA.issueCookie(client.clientKey, 0));

  const queued = proxyA.handleSyn(client.buildSyn({ body: 'x' }, { backendId: 'be-1' }));
  assert.equal(queued.outcome, Outcome.QUEUED);
  assert.equal(queued.earlyDataSubmitted, false);
  assert.equal(proxyA.waitQueue.size, 1);

  // Pump before Ready: nothing is committed and the waiter stays.
  clock.advance(500);
  assert.deepEqual(proxyA.pump(), []);
  assert.equal(proxyA.waitQueue.size, 1);

  cluster.backendPool.markReady('be-1');
  clock.advance(500);
  const outcomes = proxyA.pump();
  assert.equal(outcomes.length, 1);
  assert.equal(outcomes[0].outcome, 'READY');
  assert.equal(outcomes[0].result.outcome, Outcome.COMMITTED);
  assert.equal(proxyA.waitQueue.size, 0);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 1);
});

test('wait policy: deadline produces an explicit TIMED_OUT rather than hanging', () => {
  const clock = new FakeClock();
  const { cluster, proxyA } = buildCluster({
    clock,
    notReadyPolicy: 'wait',
    waitTimeoutMs: 2_000,
  });
  addUnreadyBackend(cluster, 'be-1');
  const client = new TfoClient({
    clientId: 'c1',
    address: '10.0.0.1',
    port: 4000,
    clock: clock.time.bind(clock),
  });
  client.setCookie(proxyA.issueCookie(client.clientKey, 0));

  proxyA.handleSyn(client.buildSyn({ body: 'x' }, { backendId: 'be-1' }));
  clock.advance(2_001);
  const outcomes = proxyA.pump();
  assert.equal(outcomes.length, 1);
  assert.equal(outcomes[0].outcome, Outcome.TIMED_OUT);
  assert.equal(proxyA.waitQueue.size, 0);
  assert.equal(cluster.backendPool.getBackend('be-1').executionCount, 0);
});

test('full wait queue returns QUEUE_FULL instead of unbounded growth', () => {
  const clock = new FakeClock();
  const { cluster, proxyA } = buildCluster({
    clock,
    notReadyPolicy: 'wait',
    waitQueueCapacity: 2,
  });
  addUnreadyBackend(cluster, 'be-1');
  const outcomes = [];
  for (let i = 0; i < 3; i += 1) {
    const client = new TfoClient({
      clientId: `c${i}`,
      address: `10.0.0.${i + 1}`,
      port: 4000 + i,
      clock: clock.time.bind(clock),
    });
    client.setCookie(proxyA.issueCookie(client.clientKey, 0));
    outcomes.push(proxyA.handleSyn(client.buildSyn({ body: `x${i}` }, { backendId: 'be-1' })));
  }
  assert.equal(outcomes[0].outcome, Outcome.QUEUED);
  assert.equal(outcomes[1].outcome, Outcome.QUEUED);
  assert.equal(outcomes[2].outcome, Outcome.QUEUE_FULL);
  assert.equal(proxyA.waitQueue.size, 2);
});
