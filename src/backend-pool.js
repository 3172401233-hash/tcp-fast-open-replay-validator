import { BoundedMap } from './bounded-map.js';

/**
 * One backend instance. A backend executes request fingerprints; the
 * execution counters make duplicate execution observable in tests.
 */
export class Backend {
  constructor(id, generation, { ready = false, execute = null } = {}) {
    this.id = id;
    this.generation = generation;
    this.ready = ready;
    this.execute =
      execute ??
      ((requestFingerprint) => ({
        backend: id,
        generation,
        requestFingerprint,
        payload: `response:${requestFingerprint.slice(0, 12)}`,
      }));
    this.executions = new BoundedMap(100_000);
    this.executionCount = 0;
  }

  setReady(ready) {
    this.ready = ready;
  }

  /**
   * Idempotent per backend: the same request fingerprint is only ever executed
   * once on this instance; repeat calls return the stored response.
   */
  handle(requestFingerprint) {
    const cached = this.executions.get(requestFingerprint);
    if (cached) return { response: cached, duplicate: true };
    const response = this.execute(requestFingerprint);
    this.executions.set(requestFingerprint, response);
    this.executionCount += 1;
    return { response, duplicate: false };
  }
}

/**
 * Pool of backends with explicit generation management. Rotation starts a new
 * generation; backends from a retired generation stop accepting work so old
 * and new instances can never both commit the same request.
 */
export class BackendPool {
  constructor({ clock = () => Date.now(), backendCapacity = 256 } = {}) {
    this.clock = clock;
    this.backends = new BoundedMap(backendCapacity);
    this.generation = 1;
    this.rotationHistory = [];
    this.currentIds = [];
  }

  addBackend(id, { ready = false, execute = null } = {}) {
    const backend = new Backend(id, this.generation, { ready, execute });
    this.backends.set(id, backend);
    this.currentIds.push(id);
    return backend;
  }

  getBackend(id) {
    return this.backends.get(id) ?? null;
  }

  /** Pick a backend for the current generation, preferring Ready instances. */
  select(preferredId = null) {
    if (this.currentIds.length === 0) return null;
    const preferred = preferredId ? this.backends.get(preferredId) : null;
    if (preferred && preferred.generation === this.generation) return preferred;
    for (const id of this.currentIds) {
      const backend = this.backends.get(id);
      if (backend && backend.ready) return backend;
    }
    const first = this.backends.get(this.currentIds[0]);
    return first && first.generation === this.generation ? first : null;
  }

  markReady(id, ready = true) {
    const backend = this.backends.get(id);
    if (!backend) return false;
    backend.setReady(ready);
    return true;
  }

  /**
   * Rotate the pool: all current backends are retired to a new generation and
   * replacement backends start not-Ready until explicitly promoted.
   */
  rotate(newBackendIds, { ready = false, execute = null } = {}) {
    const oldGeneration = this.generation;
    this.generation += 1;
    for (const backend of this.backends.values()) backend.ready = false;
    this.currentIds = [];
    const added = [];
    for (const id of newBackendIds) added.push(this.addBackend(id, { ready, execute }));
    this.rotationHistory.push({
      from: oldGeneration,
      to: this.generation,
      at: this.clock(),
    });
    return { oldGeneration, newGeneration: this.generation, backends: added };
  }

  isCurrent(backend) {
    return backend.generation === this.generation;
  }

  stats() {
    return {
      generation: this.generation,
      capacity: this.backends.capacity,
      dropped: this.backends.dropped,
      backends: [...this.backends.values()].map((b) => ({
        id: b.id,
        generation: b.generation,
        ready: b.ready,
        executionCount: b.executionCount,
      })),
    };
  }
}
