import { BoundedMap } from './bounded-map.js';

/**
 * Bounded queue of connections waiting for a backend to become Ready.
 *
 * Every waiter gets an explicit deadline. `pump` always resolves a waiter to
 * one of: READY (backend accepted), TIMED_OUT (deadline reached) or
 * QUEUE_FULL returned at admission time. A waiter is never dropped silently:
 * capacity eviction finalizes the displaced waiter as EVICTED.
 */
export class WaitQueue {
  constructor({ capacity = 10_000, defaultTimeoutMs = 2_000, clock = () => Date.now() } = {}) {
    this.capacity = capacity;
    this.defaultTimeoutMs = defaultTimeoutMs;
    this.clock = clock;
    this.waiters = new BoundedMap(capacity, (key, waiter) => {
      waiter.settled = 'EVICTED';
      waiter.settledAt = this.clock();
    });
    this.timedOut = 0;
    this.evicted = 0;
  }

  get size() {
    return this.waiters.size;
  }

  /** Returns false (QUEUE_FULL) instead of growing past the capacity. */
  tryEnqueue(attemptKey, context, options = {}) {
    if (this.waiters.has(attemptKey)) return false;
    if (this.waiters.size >= this.capacity) return false;
    return this.enqueue(attemptKey, context, options);
  }

  /** Enqueue with hard-cap eviction of the oldest waiter when full. */
  enqueue(attemptKey, context, { timeoutMs = this.defaultTimeoutMs } = {}) {
    if (this.waiters.has(attemptKey)) return false;
    const now = this.clock();
    const waiter = {
      attemptKey,
      context,
      enqueuedAt: now,
      deadline: now + timeoutMs,
      settled: null,
      settledAt: null,
    };
    if (this.waiters.size >= this.capacity) {
      // Force the oldest waiter to an explicit EVICTED outcome; the table
      // never grows past its ceiling.
      const oldestKey = this.waiters.keys().next().value;
      const oldest = this.waiters.get(oldestKey);
      oldest.settled = 'EVICTED';
      oldest.settledAt = now;
      this.waiters.delete(oldestKey);
      this.evicted += 1;
    }
    this.waiters.set(attemptKey, waiter);
    return true;
  }

  remove(attemptKey) {
    const waiter = this.waiters.get(attemptKey);
    this.waiters.delete(attemptKey);
    return waiter ?? null;
  }

  /**
   * Resolve every due waiter. Returns explicit outcomes so the caller can give
   * each client a definite result — an un-Ready backend never leaves a
   * connection hanging forever.
   */
  pump(backendPool, commitFn) {
    const outcomes = [];
    const now = this.clock();
    for (const [key, waiter] of [...this.waiters.entries()]) {
      if (waiter.settled) {
        this.waiters.delete(key);
        continue;
      }
      if (waiter.deadline <= now) {
        waiter.settled = 'TIMED_OUT';
        waiter.settledAt = now;
        this.timedOut += 1;
        this.waiters.delete(key);
        outcomes.push({ attemptKey: key, outcome: 'TIMED_OUT', waiter });
        continue;
      }
      const backend = backendPool.select(waiter.context.backendId);
      if (backend && backend.ready && backendPool.isCurrent(backend)) {
        this.waiters.delete(key);
        const result = commitFn(waiter, backend);
        outcomes.push({ attemptKey: key, outcome: 'READY', backend, result, waiter });
      }
    }
    return outcomes;
  }

  /** Retire waiters bound to a backend generation that no longer exists. */
  retireGeneration(generation) {
    const retired = [];
    for (const [key, waiter] of [...this.waiters.entries()]) {
      if (waiter.context.backendGeneration === generation) {
        waiter.settled = 'RETIRED';
        waiter.settledAt = this.clock();
        this.waiters.delete(key);
        retired.push({ attemptKey: key, waiter });
      }
    }
    return retired;
  }

  stats() {
    return {
      size: this.waiters.size,
      capacity: this.capacity,
      timedOut: this.timedOut,
      evicted: this.evicted + this.waiters.dropped,
    };
  }
}
