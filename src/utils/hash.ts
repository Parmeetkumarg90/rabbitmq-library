import { createHash } from 'node:crypto';

/**
 * Computes a deterministic 32-bit unsigned integer hash for partition routing.
 */
export function hashKey(input: string): number {
  return createHash('md5').update(input).digest().readUInt32BE(0);
}
