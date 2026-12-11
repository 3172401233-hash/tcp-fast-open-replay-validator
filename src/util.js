import { randomBytes } from 'node:crypto';

/**
 * Fast 64-bit FNV-1a hash. Fingerprints only need to be stable and
 * well-distributed within one process (not a cryptographic property), so a
 * non-crypto hash keeps the steady-state TFO path close to baseline cost.
 */
export function hashFingerprint(text) {
  let hi = 0xcbf29ce4;
  let lo = 0x84222325;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    hi ^= code & 0xff;
    lo ^= (code >>> 8) & 0xff;
    hi = Math.imul(hi, 0x01000193) >>> 0;
    lo = Math.imul(lo, 0x01000193) >>> 0;
  }
  return (hi.toString(16).padStart(8, '0') + lo.toString(16).padStart(8, '0'));
}

export function randomToken(bytes = 16) {
  return randomBytes(bytes).toString('hex');
}

export function monotonicFactory(start = 1) {
  let next = start;
  return () => {
    const value = next;
    next += 1;
    return value;
  };
}

export function percentile(samples, p) {
  if (samples.length === 0) return 0;
  const sorted = [...samples].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}
