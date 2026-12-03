import { createHash } from 'node:crypto';

export function sha256(buf) {
  return createHash('sha256').update(buf).digest('hex');
}

/**
 * A single in-memory storage node.
 * Store: Map<blobId, { data: Buffer, checksum: string }>
 * The checksum is stored separately from the data (as a real system would
 * store it in metadata), so corrupting the data is detectable on read.
 */
export class StorageNode {
  constructor(id) {
    this.id = id;
    this.alive = true;
    this.store = new Map();
  }

  put(id, data, checksum) {
    // Copy so callers / sibling replicas cannot mutate this replica by reference.
    this.store.set(id, { data: Buffer.from(data), checksum });
  }

  /** Raw entry (no verification) — used by cluster internals / rebalance. */
  rawGet(id) { return this.store.get(id); }

  has(id) { return this.store.has(id); }
  delete(id) { return this.store.delete(id); }
  keys() { return [...this.store.keys()]; }
  get size() { return this.store.size; }

  /** Verify the stored bytes against the stored checksum. */
  isHealthy(id) {
    const entry = this.store.get(id);
    if (!entry) return false;
    return sha256(entry.data) === entry.checksum;
  }

  /** Test / fault-injection helper: flip bytes in the stored data only. */
  corrupt(id) {
    const entry = this.store.get(id);
    if (!entry) return false;
    if (entry.data.length === 0) {
      entry.data = Buffer.from([0xff]);
    } else {
      entry.data[0] = entry.data[0] ^ 0xff;
    }
    return true;
  }

  kill() { this.alive = false; }
  revive() { this.alive = true; }
}
