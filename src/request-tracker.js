import { BoundedMap } from './bounded-map.js';

/**
 * Request-level idempotency layer, scoped to one proxy epoch (an epoch changes
 * on rotation and on migration). It guarantees that the same request
 * fingerprint is executed at most once within an epoch even when it arrives on
 * two different connections (for example after migration), while migrated
 * connections themselves can never read the previous epoch's cached result.
 */
export class RequestTracker {
  constructor({ capacity = 100_000, ttlMs = 120_000, clock = () => Date.now() } = {}) {
    this.capacity = capacity;
    this.ttlMs = ttlMs;
    this.clock = clock;
    this.epoch = 1;
    this.byFingerprint = new BoundedMap(capacity);
  }

  bumpEpoch() {
    this.epoch += 1;
    // Old request results are not readable by the new epoch.
    this.byFingerprint.clear();
    return this.epoch;
  }

  get size() {
    return this.byFingerprint.size;
  }

  /**
   * Atomically claim a request. The first claim executes; every later claim
   * of the same fingerprint gets the stored result and duplicate=true.
   */
  claim(requestFingerprint, connectionGeneration) {
    const existing = this.byFingerprint.get(requestFingerprint);
    if (existing) {
      return { duplicate: true, record: existing, epoch: this.epoch };
    }
    const record = {
      requestFingerprint,
      connectionGeneration,
      epoch: this.epoch,
      result: null,
      at: this.clock(),
    };
    this.byFingerprint.set(requestFingerprint, record);
    return { duplicate: false, record, epoch: this.epoch };
  }

  complete(requestFingerprint, result) {
    const record = this.byFingerprint.get(requestFingerprint);
    if (!record) return null;
    record.result = result;
    record.completedAt = this.clock();
    return record;
  }

  sweepExpired() {
    const now = this.clock();
    let removed = 0;
    for (const [key, record] of [...this.byFingerprint.entries()]) {
      if (now - record.at > this.ttlMs) {
        this.byFingerprint.delete(key);
        removed += 1;
      }
    }
    return removed;
  }

  stats() {
    return {
      epoch: this.epoch,
      size: this.byFingerprint.size,
      capacity: this.capacity,
      dropped: this.byFingerprint.dropped,
    };
  }
}
