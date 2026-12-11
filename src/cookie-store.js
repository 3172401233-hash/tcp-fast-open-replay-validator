import { BoundedMap } from './bounded-map.js';
import { hashFingerprint, randomToken } from './util.js';

/**
 * Result of validating a presented cookie.
 * OK: exactly one valid cookie matches the identity and generation.
 * Everything else is an explicit, actionable rejection reason.
 */
export const CookieStatus = Object.freeze({
  OK: 'OK',
  MISSING: 'MISSING',
  UNKNOWN: 'UNKNOWN',
  STALE_GENERATION: 'STALE_GENERATION',
  STALE_VERSION: 'STALE_VERSION',
  IDENTITY_MISMATCH: 'IDENTITY_MISMATCH',
  EXPIRED: 'EXPIRED',
});

/**
 * Per-proxy cookie store.
 *
 * Invariants:
 *  - At most one valid cookie per network identity (clientKey). Issuing a new
 *    cookie atomically retires the previous one.
 *  - A cookie is bound to: clientKey, connection generation, backend
 *    generation and a monotonic cookie version.
 *  - Both the identity index and the cookie-value index are bounded; eviction
 *    keeps the two indexes consistent.
 */
export class CookieStore {
  constructor({ capacity = 100_000, ttlMs = 60_000, clock = () => Date.now() } = {}) {
    this.capacity = capacity;
    this.ttlMs = ttlMs;
    this.clock = clock;
    // byValue maps cookie -> clientKey; no O(n) scanning is ever required.
    this.byKey = new BoundedMap(capacity, (key, entry) => {
      if (entry) this.byValue.delete(entry.cookie);
    });
    this.byValue = new BoundedMap(capacity, (value, clientKey) => {
      if (clientKey) this.byKey.delete(clientKey);
    });
  }

  /**
   * Issue a cookie for one network identity. Any previously valid cookie for
   * that identity is retired immediately, so a replay of the old cookie can
   * never bind to a new connection generation.
   */
  issue(clientKey, { connectionGeneration = 0, backendGeneration = 0 } = {}) {
    const previous = this.byKey.get(clientKey);
    if (previous) {
      this.byValue.delete(previous.cookie);
      this.byKey.delete(clientKey);
    }
    const now = this.clock();
    const entry = {
      cookie: randomToken(),
      clientKey,
      connectionGeneration,
      backendGeneration,
      version: previous ? previous.version + 1 : 1,
      issuedAt: now,
      expiresAt: now + this.ttlMs,
    };
    this.byKey.set(clientKey, entry);
    this.byValue.set(entry.cookie, clientKey);
    return entry.cookie;
  }

  /**
   * Validate a presented cookie against the full binding tuple. A single TFO
   * attempt can only be authorized by one valid cookie; every mismatch returns
   * an explicit status rather than falling through to data submission.
   */
  validate(cookie, clientKey, { connectionGeneration, backendGeneration }) {
    if (!cookie) return { status: CookieStatus.MISSING, entry: null };
    const boundKey = this.byValue.get(cookie);
    if (!boundKey) return { status: CookieStatus.UNKNOWN, entry: null };
    const entry = this.byKey.get(boundKey);
    if (!entry) {
      this.byValue.delete(cookie);
      return { status: CookieStatus.UNKNOWN, entry: null };
    }
    if (entry.cookie !== cookie) {
      return { status: CookieStatus.UNKNOWN, entry: null };
    }
    if (entry.expiresAt <= this.clock()) {
      return { status: CookieStatus.EXPIRED, entry };
    }
    if (entry.clientKey !== clientKey) {
      return { status: CookieStatus.IDENTITY_MISMATCH, entry };
    }
    if (entry.connectionGeneration !== connectionGeneration) {
      return { status: CookieStatus.STALE_GENERATION, entry };
    }
    if (entry.backendGeneration !== backendGeneration) {
      return { status: CookieStatus.STALE_VERSION, entry };
    }
    return { status: CookieStatus.OK, entry };
  }

  /** Invalidate every cookie bound to a retired backend generation. */
  rotateBackendGeneration(oldGeneration) {
    let retired = 0;
    for (const [key, entry] of [...this.byKey.entries()]) {
      if (entry.backendGeneration === oldGeneration) {
        this.byValue.delete(entry.cookie);
        this.byKey.delete(key);
        retired += 1;
      }
    }
    return retired;
  }

  /**
   * A migrated connection cannot keep using its old cookie cache: flush every
   * cookie for the affected identities.
   */
  flushIdentities(clientKeys) {
    let flushed = 0;
    for (const clientKey of clientKeys) {
      const entry = this.byKey.get(clientKey);
      if (entry) {
        this.byValue.delete(entry.cookie);
        this.byKey.delete(clientKey);
        flushed += 1;
      }
    }
    return flushed;
  }

  /** Opportunistic TTL sweep; bounded maps guarantee a hard ceiling anyway. */
  sweepExpired() {
    const now = this.clock();
    let removed = 0;
    for (const [key, entry] of [...this.byKey.entries()]) {
      if (entry.expiresAt <= now) {
        this.byValue.delete(entry.cookie);
        this.byKey.delete(key);
        removed += 1;
      }
    }
    return removed;
  }

  stats() {
    return {
      size: this.byKey.size,
      capacity: this.capacity,
      dropped: this.byKey.dropped + this.byValue.dropped,
    };
  }
}

export function fingerprintRequest(request) {
  return hashFingerprint(JSON.stringify(request));
}
