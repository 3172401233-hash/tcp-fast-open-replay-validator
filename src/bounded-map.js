/**
 * BoundedMap: a Map with a hard, real capacity ceiling.
 *
 * Insertion beyond `capacity` evicts the oldest (first-inserted) entry, which
 * is the correct policy for short-lived network state: every attempt, cookie
 * and waiter ages out in insertion order and lookups do not pay for LRU
 * reordering. Every eviction is reported through `onEvict` so callers can
 * finalize the displaced resource instead of dropping it silently.
 */
export class BoundedMap {
  constructor(capacity, onEvict = null) {
    if (!Number.isInteger(capacity) || capacity <= 0) {
      throw new Error('capacity must be a positive integer');
    }
    this.capacity = capacity;
    this.map = new Map();
    this.onEvict = onEvict;
    this.dropped = 0;
  }

  get size() {
    return this.map.size;
  }

  has(key) {
    return this.map.has(key);
  }

  get(key) {
    return this.map.get(key);
  }

  /** Insert without changing recency of an existing key. */
  set(key, value) {
    if (this.map.has(key)) {
      this.map.set(key, value);
      return;
    }
    while (this.map.size >= this.capacity) {
      const oldestKey = this.map.keys().next().value;
      const oldestValue = this.map.get(oldestKey);
      this.map.delete(oldestKey);
      this.dropped += 1;
      if (this.onEvict) this.onEvict(oldestKey, oldestValue);
    }
    this.map.set(key, value);
  }

  delete(key) {
    return this.map.delete(key);
  }

  clear() {
    if (this.onEvict) {
      for (const [key, value] of this.map) this.onEvict(key, value);
    }
    this.map.clear();
  }

  [Symbol.iterator]() {
    return this.map[Symbol.iterator]();
  }

  entries() {
    return this.map.entries();
  }

  keys() {
    return this.map.keys();
  }

  values() {
    return this.map.values();
  }
}
