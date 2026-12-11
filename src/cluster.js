import { TFOProxy } from './tfo-proxy.js';
import { EarlyDataTracker } from './early-data-tracker.js';
import { MigrationCache } from './migration-cache.js';
import { BackendPool } from './backend-pool.js';

/**
 * Wires the shared cluster state:
 *  - one EarlyDataTracker shared by every proxy/backend, so a retransmitted
 *    SYN delivered to a second instance is still deduplicated;
 *  - one BackendPool with explicit generations;
 *  - one MigrationCache tracking connection generations;
 *  - per-proxy cookie stores, wait queues and request idempotency tables,
 *    each with a hard capacity.
 */
export class TfoCluster {
  constructor({ clock = () => Date.now(), ...config } = {}) {
    this.clock = clock;
    this.backendPool = new BackendPool({ clock });
    this.earlyDataTracker = new EarlyDataTracker({ clock, ...config.earlyData });
    this.migrationCache = new MigrationCache({ clock, ...config.migration });
    this.proxies = new Map();
    this.proxyConfig = config.proxy ?? {};
  }

  addProxy(proxyId) {
    const proxy = new TFOProxy({
      proxyId,
      clock: this.clock,
      backendPool: this.backendPool,
      migrationCache: this.migrationCache,
      earlyDataTracker: this.earlyDataTracker,
      ...this.proxyConfig,
    });
    this.proxies.set(proxyId, proxy);
    return proxy;
  }

  getProxy(proxyId) {
    return this.proxies.get(proxyId) ?? null;
  }

  registerConnection(connectionId, { clientKey, proxyId, generation = 0 }) {
    return this.migrationCache.register(connectionId, { clientKey, proxyId, generation });
  }

  /** Move a connection to another proxy; old cookie/result state is flushed. */
  migrateConnection(connectionId, targetProxyId) {
    const target = this.getProxy(targetProxyId);
    if (!target) return { accepted: false, reason: 'UNKNOWN_PROXY' };
    return target.acceptMigration(connectionId);
  }

  /** Rotate every proxy into a new backend generation inside one switch. */
  rotateAll(newBackendIds, options = {}) {
    const startedAt = this.clock();
    const oldGeneration = this.backendPool.generation;
    // The shared pool rotates exactly once; no generation is double-counted.
    const rotation = this.backendPool.rotate(newBackendIds, options);
    const reports = [...this.proxies.values()].map((proxy) =>
      proxy.finishRotation(oldGeneration, rotation, startedAt),
    );
    const finishedAt = this.clock();
    return {
      startedAt,
      finishedAt,
      durationMs: finishedAt - startedAt,
      reports,
    };
  }

  memoryStats() {
    return {
      shared: {
        earlyData: this.earlyDataTracker.stats(),
        migration: this.migrationCache.stats(),
        backends: this.backendPool.stats(),
      },
      proxies: [...this.proxies.values()].map((proxy) => proxy.memoryStats()),
    };
  }
}
