import { BoundedMap } from './bounded-map.js';

/**
 * Tracks connection generations across proxy migrations. Every successful
 * migration bumps the connection generation and flushes the old proxy's cookie
 * cache for that identity, so a migrated connection cannot continue to use a
 * stale cookie or read stale request results.
 *
 * Capacity is bounded. Eviction produces an explicit INVALIDATED generation:
 * an evicted connection must re-handshake rather than trust unknown state.
 */
export class MigrationCache {
  constructor({ capacity = 50_000, clock = () => Date.now() } = {}) {
    this.capacity = capacity;
    this.clock = clock;
    this.connections = new BoundedMap(capacity, (key, record) => {
      record.evicted = true;
      record.evictedAt = this.clock();
    });
    this.migrationCount = 0;
  }

  register(connectionId, { clientKey, proxyId, generation = 0 } = {}) {
    const record = {
      connectionId,
      clientKey,
      proxyId,
      generation,
      migratedAt: this.clock(),
      evicted: false,
      evictedAt: null,
    };
    this.connections.set(connectionId, record);
    return record;
  }

  get(connectionId) {
    return this.connections.get(connectionId) ?? null;
  }

  /**
   * Move a connection to a new proxy. Returns the new generation and the set
   * of identities whose cookie caches must be flushed.
   */
  migrate(connectionId, newProxyId) {
    const record = this.connections.get(connectionId);
    if (!record) {
      return { known: false, generation: null, clientKey: null, flushedIdentities: [] };
    }
    const oldProxyId = record.proxyId;
    record.generation += 1;
    record.proxyId = newProxyId;
    record.migratedAt = this.clock();
    this.migrationCount += 1;
    return {
      known: true,
      oldProxyId,
      proxyId: newProxyId,
      generation: record.generation,
      clientKey: record.clientKey,
      flushedIdentities: [record.clientKey],
    };
  }

  isCurrent(connectionId, generation, proxyId = null) {
    const record = this.connections.get(connectionId);
    if (!record) return { current: false, reason: 'UNKNOWN_CONNECTION' };
    if (record.evicted) return { current: false, reason: 'EVICTED' };
    if (proxyId && record.proxyId !== proxyId) {
      return { current: false, reason: 'WRONG_PROXY' };
    }
    if (record.generation !== generation) {
      return { current: false, reason: 'STALE_GENERATION' };
    }
    return { current: true, reason: null };
  }

  stats() {
    return {
      size: this.connections.size,
      capacity: this.capacity,
      migrations: this.migrationCount,
      dropped: this.connections.dropped,
    };
  }
}
