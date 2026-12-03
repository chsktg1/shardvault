import { createHash } from 'node:crypto';

/** Hash a string to a BigInt position on the ring (first 64 bits of SHA-256). */
export function hashPosition(key) {
  const hex = createHash('sha256').update(String(key)).digest('hex');
  return BigInt('0x' + hex.slice(0, 16));
}

/**
 * Consistent hashing ring with virtual nodes.
 * Each physical node owns `vnodes` points on the ring, spreading its keys
 * roughly evenly and ensuring that adding/removing one node only remaps
 * about 1/N of the keyspace.
 */
export class ConsistentHashRing {
  constructor(vnodes = 100) {
    this.vnodes = vnodes;
    this.ring = []; // sorted [{ pos: BigInt, nodeId }]
    this.nodeIds = new Set();
  }

  addNode(nodeId) {
    if (this.nodeIds.has(nodeId)) return;
    this.nodeIds.add(nodeId);
    for (let i = 0; i < this.vnodes; i++) {
      this.ring.push({ pos: hashPosition(`${nodeId}#${i}`), nodeId });
    }
    this.ring.sort((a, b) => (a.pos < b.pos ? -1 : a.pos > b.pos ? 1 : 0));
  }

  removeNode(nodeId) {
    this.nodeIds.delete(nodeId);
    this.ring = this.ring.filter((e) => e.nodeId !== nodeId);
  }

  hasNode(nodeId) { return this.nodeIds.has(nodeId); }
  size() { return this.nodeIds.size; }

  /**
   * Return up to `count` distinct physical node ids responsible for `key`,
   * walking clockwise from the key's position.
   */
  getNodes(key, count) {
    if (this.ring.length === 0) return [];
    const pos = hashPosition(key);
    // binary search for first entry with pos >= key pos
    let lo = 0, hi = this.ring.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (this.ring[mid].pos < pos) lo = mid + 1; else hi = mid;
    }
    const out = [];
    const seen = new Set();
    for (let step = 0; step < this.ring.length && out.length < count; step++) {
      const entry = this.ring[(lo + step) % this.ring.length];
      if (!seen.has(entry.nodeId)) {
        seen.add(entry.nodeId);
        out.push(entry.nodeId);
      }
    }
    return out;
  }
}
