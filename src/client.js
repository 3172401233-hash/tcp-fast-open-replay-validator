import { fingerprintRequest } from './cookie-store.js';
import { monotonicFactory } from './util.js';

/**
 * Simulated TFO client. It holds at most one valid cookie per destination
 * (the proxy), tags every connection with a generation, and tags every SYN
 * attempt with a unique attempt id. When an address/port is reused the client
 * starts a new connection generation so stale cookies cannot bind to it.
 */
export class TfoClient {
  constructor({
    clientId,
    address,
    port,
    connectionId = null,
    clock = () => Date.now(),
  } = {}) {
    this.clientId = clientId;
    this.address = address;
    this.port = port;
    this.connectionId = connectionId ?? `conn-${clientId}`;
    this.clock = clock;
    this.cookie = null;
    this.connectionGeneration = 0;
    this.attemptSeq = monotonicFactory(1);
  }

  /** The network identity the server actually observes. */
  get clientKey() {
    return `${this.address}:${this.port}`;
  }

  /**
   * Reuse an address/port (NAT rebinding, new client behind the same NAT): a
   * fresh connection generation starts, and any old cookie is discarded until
   * the server issues a new one bound to this generation.
   */
  reuseAddress(newPort = this.port, { discardCookie = true } = {}) {
    this.port = newPort;
    this.connectionGeneration += 1;
    if (discardCookie) this.cookie = null;
    this.connectionId = `conn-${this.clientId}-gen${this.connectionGeneration}`;
    return this.connectionGeneration;
  }

  setCookie(cookie) {
    this.cookie = cookie;
  }

  /** Build one SYN carrying early data. Retransmits reuse the same attemptId. */
  buildSyn(request, { retransmit = false, backendId = null, requestFingerprint = null } = {}) {
    if (!retransmit || this.lastAttemptId === undefined) {
      this.lastAttemptId = this.attemptSeq();
    }
    return {
      connectionId: this.connectionId,
      clientKey: this.clientKey,
      connectionGeneration: this.connectionGeneration,
      attemptId: this.lastAttemptId,
      cookie: this.cookie,
      backendId,
      requestFingerprint: requestFingerprint ?? fingerprintRequest(request),
      request,
    };
  }

  /** Apply a proxy outcome to local client state. */
  observe(outcome) {
    if (outcome.newCookie) this.setCookie(outcome.newCookie);
    if (outcome.outcome === 'MIGRATION_INVALIDATED') {
      this.cookie = null;
      this.connectionGeneration += 1;
    }
    return outcome;
  }
}
