import { CookieStore, CookieStatus, fingerprintRequest } from './cookie-store.js';
import { EarlyDataTracker, AttemptState } from './early-data-tracker.js';
import { WaitQueue } from './wait-queue.js';
import { RequestTracker } from './request-tracker.js';

/**
 * Every SYN handling path ends in one explicit outcome. There is no implicit
 * merge of two SYNs and no silent drop.
 */
export const Outcome = Object.freeze({
  COMMITTED: 'COMMITTED',
  DUPLICATE_SUPPRESSED: 'DUPLICATE_SUPPRESSED',
  RETRANSMIT_DEDUP: 'RETRANSMIT_DEDUP',
  COOKIE_REFRESH: 'COOKIE_REFRESH',
  NOT_READY: 'NOT_READY',
  QUEUED: 'QUEUED',
  QUEUE_FULL: 'QUEUE_FULL',
  TIMED_OUT: 'TIMED_OUT',
  NO_BACKEND: 'NO_BACKEND',
  RETIRED_BACKEND: 'RETIRED_BACKEND',
  MIGRATION_INVALIDATED: 'MIGRATION_INVALIDATED',
  REJECTED: 'REJECTED',
});

export class TFOProxy {
  constructor({
    proxyId = 'proxy-1',
    backendPool,
    migrationCache,
    earlyDataTracker,
    notReadyPolicy = 'reject', // 'reject' | 'wait'
    waitTimeoutMs = 2_000,
    cookieCapacity = 100_000,
    cookieTtlMs = 60_000,
    waitQueueCapacity = 10_000,
    requestCapacity = 100_000,
    requestTtlMs = 120_000,
    clock = () => Date.now(),
  } = {}) {
    if (!backendPool) throw new Error('backendPool is required');
    if (!migrationCache) throw new Error('migrationCache is required');
    if (!earlyDataTracker) throw new Error('earlyDataTracker is required');
    this.proxyId = proxyId;
    this.clock = clock;
    this.backendPool = backendPool;
    this.migrationCache = migrationCache;
    this.tracker = earlyDataTracker; // shared cluster-wide: retransmit dedup
    this.notReadyPolicy = notReadyPolicy;
    this.waitTimeoutMs = waitTimeoutMs;
    this.cookieStore = new CookieStore({ capacity: cookieCapacity, ttlMs: cookieTtlMs, clock });
    this.waitQueue = new WaitQueue({ capacity: waitQueueCapacity, defaultTimeoutMs: waitTimeoutMs, clock });
    this.requestTracker = new RequestTracker({ capacity: requestCapacity, ttlMs: requestTtlMs, clock });
    this.counters = this.zeroCounters();
  }

  zeroCounters() {
    return {
      syn: 0,
      committed: 0,
      duplicateSuppressed: 0,
      retransmitDedup: 0,
      cookieRefresh: 0,
      notReady: 0,
      queued: 0,
      queueFull: 0,
      noBackend: 0,
      migrationInvalidated: 0,
    };
  }

  issueCookie(clientKey, connectionGeneration) {
    return this.cookieStore.issue(clientKey, {
      connectionGeneration,
      backendGeneration: this.backendPool.generation,
    });
  }

  /**
   * Handle one TFO SYN + early data. The attempt is bound to exactly one
   * cookie, one network identity, one connection generation and one backend
   * generation. Retransmitted SYNs never submit data twice.
   */
  handleSyn(syn) {
    this.counters.syn += 1;
    const normalized = {
      connectionId: syn.connectionId ?? null,
      clientKey: syn.clientKey,
      connectionGeneration: syn.connectionGeneration,
      attemptId: syn.attemptId,
      cookie: syn.cookie ?? null,
      backendId: syn.backendId ?? null,
      backendGeneration: this.backendPool.generation,
      requestFingerprint: syn.requestFingerprint ?? fingerprintRequest(syn.request),
      request: syn.request ?? null,
    };

    // 1. Connection migration gate: stale generations cannot send data.
    if (normalized.connectionId) {
      const gate = this.migrationCache.isCurrent(
        normalized.connectionId,
        normalized.connectionGeneration,
        this.proxyId,
      );
      if (!gate.current && gate.reason !== 'UNKNOWN_CONNECTION') {
        this.counters.migrationInvalidated += 1;
        return {
          outcome: Outcome.MIGRATION_INVALIDATED,
          reason: gate.reason,
          clientKey: normalized.clientKey,
          earlyDataSubmitted: false,
        };
      }
    }

    // 2. Cluster-wide attempt dedup: a retransmitted SYN (including one that
    //    lands on a second backend) can never commit early data again.
    const registration = this.tracker.register(normalized);
    if (registration.duplicate) {
      this.counters.retransmitDedup += 1;
      const previous = registration.existing;
      return {
        outcome: Outcome.RETRANSMIT_DEDUP,
        attemptState: previous.state,
        // The original attempt may already have submitted; this retransmit
        // itself never submits anything.
        earlyDataSubmitted: false,
        previouslySubmitted: previous.state === AttemptState.COMMITTED,
        result: previous.result ?? null,
        backendId: previous.backendId,
        clientKey: normalized.clientKey,
      };
    }
    const { key: attemptKey, existing: entry } = registration;

    // 3. Exactly one valid cookie may authorize this attempt.
    const cookieCheck = this.cookieStore.validate(normalized.cookie, normalized.clientKey, {
      connectionGeneration: normalized.connectionGeneration,
      backendGeneration: this.backendPool.generation,
    });
    if (cookieCheck.status !== CookieStatus.OK) {
      this.counters.cookieRefresh += 1;
      const freshCookie = this.issueCookie(normalized.clientKey, normalized.connectionGeneration);
      this.tracker.transition(attemptKey, AttemptState.REJECTED, {
        result: { reason: cookieCheck.status },
      });
      return {
        outcome: Outcome.COOKIE_REFRESH,
        reason: cookieCheck.status,
        newCookie: freshCookie,
        earlyDataSubmitted: false,
        clientKey: normalized.clientKey,
      };
    }

    // 4. Backend selection and generation check.
    const backend = this.backendPool.select(normalized.backendId);
    if (!backend) {
      this.counters.noBackend += 1;
      this.tracker.transition(attemptKey, AttemptState.REJECTED, { result: { reason: 'NO_BACKEND' } });
      return {
        outcome: Outcome.NO_BACKEND,
        earlyDataSubmitted: false,
        clientKey: normalized.clientKey,
      };
    }
    if (!this.backendPool.isCurrent(backend)) {
      this.tracker.transition(attemptKey, AttemptState.REJECTED, {
        result: { reason: 'RETIRED_BACKEND' },
      });
      return {
        outcome: Outcome.RETIRED_BACKEND,
        backendId: backend.id,
        earlyDataSubmitted: false,
        clientKey: normalized.clientKey,
      };
    }

    // 5. Backend not Ready: explicit result, or a bounded wait with a deadline.
    if (!backend.ready) {
      if (this.notReadyPolicy === 'reject') {
        this.counters.notReady += 1;
        this.tracker.transition(attemptKey, AttemptState.REJECTED, {
          backendId: backend.id,
          result: { reason: 'NOT_READY' },
        });
        return {
          outcome: Outcome.NOT_READY,
          backendId: backend.id,
          earlyDataSubmitted: false,
          clientKey: normalized.clientKey,
        };
      }
      const enqueued = this.waitQueue.tryEnqueue(
        attemptKey,
        {
          backendId: backend.id,
          backendGeneration: backend.generation,
          requestFingerprint: normalized.requestFingerprint,
          connectionGeneration: normalized.connectionGeneration,
          clientKey: normalized.clientKey,
        },
        { timeoutMs: this.waitTimeoutMs },
      );
      if (!enqueued) {
        this.counters.queueFull += 1;
        this.tracker.transition(attemptKey, AttemptState.REJECTED, {
          backendId: backend.id,
          result: { reason: 'QUEUE_FULL' },
        });
        return {
          outcome: Outcome.QUEUE_FULL,
          backendId: backend.id,
          earlyDataSubmitted: false,
          clientKey: normalized.clientKey,
        };
      }
      this.counters.queued += 1;
      this.tracker.markWaiting(attemptKey, backend.id);
      return {
        outcome: Outcome.QUEUED,
        backendId: backend.id,
        attemptKey,
        deadline: this.clock() + this.waitTimeoutMs,
        earlyDataSubmitted: false,
        clientKey: normalized.clientKey,
      };
    }

    // 6. Ready path: commit once, with request-level idempotency.
    return this.commit(attemptKey, entry, backend);
  }

  /** Single commit path shared by live SYNs and pumped waiters. */
  commit(attemptKey, entry, backend) {
    const claim = this.requestTracker.claim(entry.requestFingerprint, entry.connectionGeneration);
    if (claim.duplicate && claim.record.result) {
      this.counters.duplicateSuppressed += 1;
      this.tracker.commit(attemptKey, claim.record.result);
      return {
        outcome: Outcome.DUPLICATE_SUPPRESSED,
        backendId: backend.id,
        result: claim.record.result,
        earlyDataSubmitted: true,
        reExecuted: false,
        clientKey: entry.clientKey,
      };
    }
    const { response, duplicate } = backend.handle(entry.requestFingerprint);
    this.requestTracker.complete(entry.requestFingerprint, response);
    this.tracker.commit(attemptKey, response);
    this.counters.committed += 1;
    return {
      outcome: Outcome.COMMITTED,
      backendId: backend.id,
      backendGeneration: backend.generation,
      result: response,
      earlyDataSubmitted: true,
      reExecuted: duplicate,
      clientKey: entry.clientKey,
    };
  }

  /**
   * Resolve due waiters. Every waiter gets a definite outcome
   * (READY/COMMITTED or TIMED_OUT); nothing waits forever.
   */
  pump() {
    return this.waitQueue.pump(this.backendPool, (waiter, backend) => {
      const entry = this.tracker.getByKey(waiter.attemptKey);
      if (!entry) return null;
      const result = this.commit(waiter.attemptKey, entry, backend);
      if (result.outcome === Outcome.TIMED_OUT) return result;
      return result;
    });
  }

  /**
   * Rotate backend generation within the switch budget. Cookies bound to the
   * old generation are retired, old-generation waiters get explicit results,
   * and the request idempotency epoch advances so stale results are unreadable.
   */
  rotate(newBackendIds, options = {}) {
    const startedAt = this.clock();
    const oldGeneration = this.backendPool.generation;
    const rotation = this.backendPool.rotate(newBackendIds, options);
    return this.finishRotation(oldGeneration, rotation, startedAt);
  }

  /**
   * Clean up proxy-local state after a cluster-wide rotation. The shared
   * backend pool is rotated exactly once by the cluster; each proxy only
   * retires its own cookies, waiters and request epoch.
   */
  finishRotation(oldGeneration, rotation, startedAt = this.clock()) {
    const cookiesRetired = this.cookieStore.rotateBackendGeneration(oldGeneration);
    const retiredWaiters = this.waitQueue.retireGeneration(oldGeneration);
    for (const { attemptKey: key } of retiredWaiters) {
      this.tracker.transition(key, AttemptState.REJECTED, { result: { reason: 'ROTATION' } });
    }
    const epoch = this.requestTracker.bumpEpoch();
    const finishedAt = this.clock();
    return {
      proxyId: this.proxyId,
      oldGeneration,
      newGeneration: rotation.newGeneration,
      cookiesRetired,
      waitersRetired: retiredWaiters.length,
      requestEpoch: epoch,
      durationMs: finishedAt - startedAt,
      startedAt,
      finishedAt,
    };
  }

  /**
   * A connection arriving on this proxy after migration. Its old cookie cache
   * is flushed and the idempotency epoch advances, so neither the old cookie
   * nor old request results can be reused.
   */
  acceptMigration(connectionId) {
    const migration = this.migrationCache.migrate(connectionId, this.proxyId);
    if (!migration.known) {
      return { accepted: false, reason: 'UNKNOWN_CONNECTION' };
    }
    const cookiesFlushed = this.cookieStore.flushIdentities(migration.flushedIdentities);
    const epoch = this.requestTracker.bumpEpoch();
    return {
      accepted: true,
      connectionId,
      generation: migration.generation,
      clientKey: migration.clientKey,
      cookiesFlushed,
      requestEpoch: epoch,
    };
  }

  /** Real, bounded memory accounting across every state table. */
  memoryStats() {
    return {
      proxyId: this.proxyId,
      cookies: this.cookieStore.stats(),
      earlyData: this.tracker.stats(),
      waiters: this.waitQueue.stats(),
      requests: this.requestTracker.stats(),
      migrations: this.migrationCache.stats(),
    };
  }
}
