import { BoundedMap } from './bounded-map.js';

/**
 * Lifecycle of one TFO attempt.
 *  RECEIVED  -> WAITING (backend not ready, queued)
 *  RECEIVED  -> COMMITTED / REJECTED
 *  WAITING   -> COMMITTED / TIMED_OUT / REJECTED / EVICTED
 */
export const AttemptState = Object.freeze({
  RECEIVED: 'RECEIVED',
  WAITING: 'WAITING',
  COMMITTED: 'COMMITTED',
  REJECTED: 'REJECTED',
  TIMED_OUT: 'TIMED_OUT',
  EVICTED: 'EVICTED',
});

const TERMINAL = new Set([
  AttemptState.COMMITTED,
  AttemptState.REJECTED,
  AttemptState.TIMED_OUT,
  AttemptState.EVICTED,
]);

export function attemptKey({ clientKey, connectionGeneration, attemptId }) {
  // Internal dedup key only; the tuple is already unique, so a second hash
  // would add cost without adding any safety property.
  return `${clientKey}#${connectionGeneration}#${attemptId}`;
}

/**
 * Tracks every TFO SYN attempt cluster-wide so that a retransmitted SYN (even
 * one delivered to a different backend instance) can never submit early data a
 * second time. Capacity is a hard ceiling; when the table is full, terminal
 * entries are reclaimed first, and only then is the oldest in-flight attempt
 * finalized as EVICTED — never silently overwritten.
 */
export class EarlyDataTracker {
  constructor({ capacity = 100_000, ttlMs = 120_000, clock = () => Date.now() } = {}) {
    this.capacity = capacity;
    this.ttlMs = ttlMs;
    this.clock = clock;
    this.attempts = new BoundedMap(capacity, (key, entry) => {
      if (entry && !TERMINAL.has(entry.state)) {
        entry.state = AttemptState.EVICTED;
        entry.endedAt = this.clock();
      }
      this.lastEvicted = { key, entry };
    });
    this.retainedTerminalMs = ttlMs;
  }

  register(syn) {
    const key = attemptKey(syn);
    const existing = this.attempts.get(key);
    if (existing) return { key, existing, duplicate: true };
    const entry = {
      key,
      clientKey: syn.clientKey,
      connectionGeneration: syn.connectionGeneration,
      attemptId: syn.attemptId,
      cookie: syn.cookie ?? null,
      backendId: syn.backendId ?? null,
      backendGeneration: syn.backendGeneration ?? null,
      requestFingerprint: syn.requestFingerprint,
      state: AttemptState.RECEIVED,
      committedAt: null,
      endedAt: null,
      result: null,
      receivedAt: this.clock(),
    };
    this.ensureRoom();
    this.attempts.set(key, entry);
    return { key, existing: entry, duplicate: false };
  }

  get(syn) {
    return this.attempts.get(attemptKey(syn));
  }

  getByKey(key) {
    return this.attempts.get(key) ?? null;
  }

  transition(key, state, patch = {}) {
    const entry = this.attempts.get(key);
    if (!entry) return null;
    entry.state = state;
    if (TERMINAL.has(state)) entry.endedAt = this.clock();
    Object.assign(entry, patch);
    return entry;
  }

  markWaiting(key, backendId) {
    return this.transition(key, AttemptState.WAITING, { backendId });
  }

  commit(key, result) {
    const entry = this.attempts.get(key);
    if (!entry || entry.state === AttemptState.COMMITTED) return null;
    entry.state = AttemptState.COMMITTED;
    entry.committedAt = this.clock();
    entry.endedAt = entry.committedAt;
    entry.result = result;
    return entry;
  }

  isTerminal(key) {
    const entry = this.attempts.get(key);
    return entry ? TERMINAL.has(entry.state) : false;
  }

  ensureRoom() {
    if (this.attempts.size < this.capacity) return;
    // Reclaim aged-out terminal entries first (the normal steady-state path:
    // attempt records only need to live long enough to catch retransmits).
    const now = this.clock();
    for (const [key, entry] of this.attempts.entries()) {
      if (TERMINAL.has(entry.state) && entry.endedAt && now - entry.endedAt > this.retainedTerminalMs) {
        this.attempts.delete(key);
      }
      if (this.attempts.size < this.capacity) return;
    }
    // Then any still-terminal entry if the table remains full.
    for (const [key, entry] of this.attempts.entries()) {
      if (TERMINAL.has(entry.state)) this.attempts.delete(key);
      if (this.attempts.size < this.capacity) return;
    }
    // Nothing terminal was reclaimable: BoundedMap.set finalizes the oldest
    // in-flight entry explicitly through its eviction callback.
  }

  sweepTerminal(olderThanMs = this.ttlMs) {
    const now = this.clock();
    let removed = 0;
    for (const [key, entry] of [...this.attempts.entries()]) {
      if (TERMINAL.has(entry.state) && entry.endedAt && now - entry.endedAt > olderThanMs) {
        this.attempts.delete(key);
        removed += 1;
      }
    }
    return removed;
  }

  stats() {
    let inFlight = 0;
    let committed = 0;
    for (const entry of this.attempts.values()) {
      if (TERMINAL.has(entry.state)) committed += 1;
      else inFlight += 1;
    }
    return {
      size: this.attempts.size,
      capacity: this.capacity,
      inFlight,
      terminal: committed,
      dropped: this.attempts.dropped,
    };
  }
}
