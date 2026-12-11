import { TfoCluster } from '../src/index.js';

export class FakeClock {
  constructor(start = 1_000_000) {
    this.now = start;
  }
  time() {
    return this.now;
  }
  advance(ms) {
    this.now += ms;
    return this.now;
  }
}

/**
 * Build a two-proxy cluster with small, explicit capacities so bounded-memory
 * behavior is cheap to exercise in tests.
 */
export function buildCluster({
  clock,
  notReadyPolicy = 'reject',
  waitTimeoutMs = 2_000,
  cookieCapacity = 8,
  waitQueueCapacity = 4,
  requestCapacity = 16,
  earlyDataCapacity = 32,
  migrationCapacity = 16,
} = {}) {
  const fakeClock = clock ?? new FakeClock();
  const cluster = new TfoCluster({
    clock: fakeClock.time.bind(fakeClock),
    earlyData: { capacity: earlyDataCapacity },
    migration: { capacity: migrationCapacity },
    proxy: {
      notReadyPolicy,
      waitTimeoutMs,
      cookieCapacity,
      waitQueueCapacity,
      requestCapacity,
    },
  });
  const proxyA = cluster.addProxy('proxy-A');
  const proxyB = cluster.addProxy('proxy-B');
  return { cluster, proxyA, proxyB, clock: fakeClock };
}

export function addReadyBackend(cluster, id) {
  cluster.backendPool.addBackend(id, { ready: true });
}

export function addUnreadyBackend(cluster, id) {
  cluster.backendPool.addBackend(id, { ready: false });
}
