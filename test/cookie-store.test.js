import { test } from 'node:test';
import assert from 'node:assert/strict';
import { CookieStore, CookieStatus } from '../src/index.js';
import { FakeClock } from './helpers.js';

test('each identity holds at most one valid cookie; reissue retires the old one', () => {
  const clock = new FakeClock();
  const store = new CookieStore({ capacity: 4, clock: clock.time.bind(clock) });

  const first = store.issue('10.0.0.1:4000', { connectionGeneration: 0, backendGeneration: 1 });
  const second = store.issue('10.0.0.1:4000', { connectionGeneration: 1, backendGeneration: 1 });

  assert.notEqual(first, second);
  assert.equal(store.validate(first, '10.0.0.1:4000', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.UNKNOWN);
  assert.equal(store.validate(second, '10.0.0.1:4000', {
    connectionGeneration: 1,
    backendGeneration: 1,
  }).status, CookieStatus.OK);
  assert.equal(store.stats().size, 1);
});

test('cookie is bound to identity, connection generation and backend generation', () => {
  const clock = new FakeClock();
  const store = new CookieStore({ capacity: 4, clock: clock.time.bind(clock) });
  const cookie = store.issue('10.0.0.1:4000', { connectionGeneration: 0, backendGeneration: 1 });

  assert.equal(store.validate(cookie, '10.0.0.1:4000', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.OK);

  // Address/port reuse by a different client: identity mismatch.
  assert.equal(store.validate(cookie, '10.0.0.1:5000', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.IDENTITY_MISMATCH);

  // New connection generation on the same identity: stale.
  assert.equal(store.validate(cookie, '10.0.0.1:4000', {
    connectionGeneration: 1,
    backendGeneration: 1,
  }).status, CookieStatus.STALE_GENERATION);

  // Backend rotation: cookie bound to retired generation is stale.
  assert.equal(store.validate(cookie, '10.0.0.1:4000', {
    connectionGeneration: 0,
    backendGeneration: 2,
  }).status, CookieStatus.STALE_VERSION);
});

test('expired and missing cookies are explicit statuses', () => {
  const clock = new FakeClock();
  const store = new CookieStore({ capacity: 4, ttlMs: 100, clock: clock.time.bind(clock) });
  const cookie = store.issue('10.0.0.1:4000', { connectionGeneration: 0, backendGeneration: 1 });

  clock.advance(101);
  assert.equal(store.validate(cookie, '10.0.0.1:4000', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.EXPIRED);
  assert.equal(store.validate(null, '10.0.0.1:4000', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.MISSING);
});

test('backend generation rotation retires every bound cookie', () => {
  const clock = new FakeClock();
  const store = new CookieStore({ capacity: 4, clock: clock.time.bind(clock) });
  const c1 = store.issue('a:1', { connectionGeneration: 0, backendGeneration: 1 });
  const c2 = store.issue('b:2', { connectionGeneration: 0, backendGeneration: 1 });

  const retired = store.rotateBackendGeneration(1);
  assert.equal(retired, 2);
  for (const cookie of [c1, c2]) {
    assert.equal(store.validate(cookie, 'a:1', {
      connectionGeneration: 0,
      backendGeneration: 2,
    }).status, CookieStatus.UNKNOWN);
  }
});

test('migration flush drops cookies for the moved identities only', () => {
  const clock = new FakeClock();
  const store = new CookieStore({ capacity: 4, clock: clock.time.bind(clock) });
  const moved = store.issue('a:1', { connectionGeneration: 0, backendGeneration: 1 });
  store.issue('b:2', { connectionGeneration: 0, backendGeneration: 1 });

  const flushed = store.flushIdentities(['a:1']);
  assert.equal(flushed, 1);
  assert.equal(store.validate(moved, 'a:1', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.UNKNOWN);
  assert.equal(store.stats().size, 1);
});

test('store never exceeds its hard capacity and keeps both indexes consistent', () => {
  const clock = new FakeClock();
  const store = new CookieStore({ capacity: 3, clock: clock.time.bind(clock) });
  const cookies = [];
  for (let i = 0; i < 6; i += 1) {
    cookies.push(store.issue(`h:${i}`, { connectionGeneration: 0, backendGeneration: 1 }));
  }
  assert.equal(store.stats().size, 3);
  assert.ok(store.stats().dropped >= 3);
  // The three surviving cookies must still validate; evicted ones must not.
  for (let i = 3; i < 6; i += 1) {
    assert.equal(store.validate(cookies[i], `h:${i}`, {
      connectionGeneration: 0,
      backendGeneration: 1,
    }).status, CookieStatus.OK);
  }
  assert.equal(store.validate(cookies[0], 'h:0', {
    connectionGeneration: 0,
    backendGeneration: 1,
  }).status, CookieStatus.UNKNOWN);
});
