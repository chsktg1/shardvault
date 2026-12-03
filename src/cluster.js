import { ConsistentHashRing } from './ring.js';
import { StorageNode, sha256 } from './node.js';

export class NotFoundError extends Error {
  constructor(id) { super(`blob not found: ${id}`); this.code = 'NOT_FOUND'; }
}
export class UnavailableError extends Error {
  constructor(id) { super(`no healthy replica available for blob: ${id}`); this.code = 'UNAVAILABLE'; }
}

/**
 * Single-process cluster model: a set of in-memory StorageNodes plus a
 * consistent-hashing ring that places each blob on `replicationFactor`
 * distinct nodes.
 */
export class Cluster {
  constructor({ replicationFactor = 3, vnodes = 100 } = {}) {
    this.replicationFactor = replicationFactor;
    this.ring = new ConsistentHashRing(vnodes);
    this.nodes = new Map(); // id -> StorageNode
    this.lastRebalance = null; // { movedKeys, totalKeys, addedCopies, removedCopies }
    this.statsCounters = { reads: 0, writes: 0, repairs: 0, corruptDetected: 0 };
  }

  // ---- membership -------------------------------------------------------

  /**
   * Add a node and rebalance. Only keys whose ideal placement changed gain
   * or lose a copy — that is the point of consistent hashing.
   * Returns the rebalance report.
   */
  addNode(nodeId) {
    if (this.nodes.has(nodeId)) throw new Error(`node already exists: ${nodeId}`);
    const node = new StorageNode(nodeId);
    this.nodes.set(nodeId, node);
    this.ring.addNode(nodeId);
    this.lastRebalance = this.rebalance();
    return node;
  }

  /** Add a node without rebalancing (for initial cluster construction). */
  addNodeNoRebalance(nodeId) {
    if (this.nodes.has(nodeId)) throw new Error(`node already exists: ${nodeId}`);
    const node = new StorageNode(nodeId);
    this.nodes.set(nodeId, node);
    this.ring.addNode(nodeId);
    return node;
  }

  getNode(nodeId) { return this.nodes.get(nodeId); }

  killNode(nodeId) {
    const n = this.nodes.get(nodeId);
    if (!n) throw new Error(`unknown node: ${nodeId}`);
    n.kill();
  }

  reviveNode(nodeId) {
    const n = this.nodes.get(nodeId);
    if (!n) throw new Error(`unknown node: ${nodeId}`);
    n.revive();
  }

  // ---- placement --------------------------------------------------------

  replicaIds(blobId) {
    return this.ring.getNodes(blobId, this.replicationFactor);
  }

  /** Node ids (alive or dead) that actually hold a copy right now. */
  holdersOf(blobId) {
    const out = [];
    for (const [id, node] of this.nodes) if (node.has(blobId)) out.push(id);
    return out.sort();
  }

  allBlobIds() {
    const ids = new Set();
    for (const node of this.nodes.values()) for (const k of node.keys()) ids.add(k);
    return [...ids];
  }

  // ---- data path --------------------------------------------------------

  put(blobId, data) {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    const checksum = sha256(buf);
    const replicas = this.replicaIds(blobId);
    if (replicas.length === 0) throw new UnavailableError(blobId);
    let stored = 0;
    for (const nodeId of replicas) {
      const node = this.nodes.get(nodeId);
      if (node && node.alive) { node.put(blobId, buf, checksum); stored++; }
    }
    if (stored === 0) throw new UnavailableError(blobId);
    this.statsCounters.writes++;
    return { id: blobId, checksum, size: buf.length, replicas, storedCopies: stored };
  }

  /**
   * Read with checksum verification and read repair:
   * walk replicas in preference order, skip dead nodes, verify SHA-256.
   * A corrupt replica is counted, skipped, and — once a healthy copy is
   * found — repaired in place from that copy before returning.
   */
  get(blobId) {
    this.statsCounters.reads++;
    const replicas = this.replicaIds(blobId);
    let sawAnyCopy = false;
    const corruptNodes = [];
    let healthy = null; // { data, checksum }

    for (const nodeId of replicas) {
      const node = this.nodes.get(nodeId);
      if (!node || !node.alive) continue;
      const entry = node.rawGet(blobId);
      if (!entry) continue;
      sawAnyCopy = true;
      if (sha256(entry.data) === entry.checksum) {
        healthy = { data: entry.data, checksum: entry.checksum };
        break;
      }
      this.statsCounters.corruptDetected++;
      corruptNodes.push(node);
    }

    if (!healthy) {
      // No healthy copy among the ideal replicas. Fall back to any holder
      // (e.g. a copy not yet rebalanced away) before giving up.
      for (const node of this.nodes.values()) {
        if (!node.alive || replicas.includes(node.id)) continue;
        const entry = node.rawGet(blobId);
        if (!entry) continue;
        sawAnyCopy = true;
        if (sha256(entry.data) === entry.checksum) {
          healthy = { data: entry.data, checksum: entry.checksum };
          break;
        }
        this.statsCounters.corruptDetected++;
        corruptNodes.push(node);
      }
    }

    if (!healthy) {
      // Distinguish "never existed" from "exists but no live healthy copy":
      // a copy sitting on a dead node still means the blob is known.
      const known = sawAnyCopy || [...this.nodes.values()].some((n) => n.has(blobId));
      if (!known) throw new NotFoundError(blobId);
      throw new UnavailableError(blobId);
    }

    // Read repair: fix every corrupt replica we saw, and backfill any
    // ideal replica that is alive but missing the blob entirely.
    for (const node of corruptNodes) {
      node.put(blobId, healthy.data, healthy.checksum);
      this.statsCounters.repairs++;
    }
    for (const nodeId of replicas) {
      const node = this.nodes.get(nodeId);
      if (node && node.alive && !node.has(blobId)) {
        node.put(blobId, healthy.data, healthy.checksum);
        this.statsCounters.repairs++;
      }
    }

    return Buffer.from(healthy.data);
  }

  delete(blobId) {
    let removed = 0;
    for (const node of this.nodes.values()) if (node.delete(blobId)) removed++;
    return removed;
  }

  // ---- rebalance ----------------------------------------------------------

  /**
   * Recompute ideal placement for every known blob and move copies to match.
   * Copies are only added/removed where the ideal set differs from the
   * current holder set, so a join moves a minority of keys.
   */
  rebalance() {
    const blobIds = this.allBlobIds();
    let movedKeys = 0, addedCopies = 0, removedCopies = 0;

    for (const blobId of blobIds) {
      const ideal = new Set(this.replicaIds(blobId));
      const current = new Set(this.holdersOf(blobId));
      const toAdd = [...ideal].filter((id) => !current.has(id));
      const toRemove = [...current].filter((id) => !ideal.has(id));
      if (toAdd.length === 0 && toRemove.length === 0) continue;
      movedKeys++;

      // Source of truth: a healthy copy from any current holder.
      let source = null;
      for (const id of current) {
        const node = this.nodes.get(id);
        const entry = node.rawGet(blobId);
        if (entry && node.isHealthy(blobId)) { source = entry; break; }
      }
      if (!source) continue; // nothing healthy to copy from; leave as-is

      for (const id of toAdd) {
        const node = this.nodes.get(id);
        if (node) { node.put(blobId, source.data, source.checksum); addedCopies++; }
      }
      for (const id of toRemove) {
        const node = this.nodes.get(id);
        if (node) { node.delete(blobId); removedCopies++; }
      }
    }

    const report = { movedKeys, totalKeys: blobIds.length, addedCopies, removedCopies };
    this.lastRebalance = report;
    return report;
  }

  // ---- stats --------------------------------------------------------------

  stats() {
    const nodes = [...this.nodes.values()].map((n) => ({
      id: n.id, alive: n.alive, blobCount: n.size,
    }));
    return {
      replicationFactor: this.replicationFactor,
      totalNodes: this.nodes.size,
      aliveNodes: nodes.filter((n) => n.alive).length,
      totalBlobs: this.allBlobIds().length,
      totalCopies: nodes.reduce((s, n) => s + n.blobCount, 0),
      nodes,
      counters: { ...this.statsCounters },
      lastRebalance: this.lastRebalance,
    };
  }
}

/** Convenience: a cluster pre-populated with the given node ids. */
export function createCluster(nodeIds, opts) {
  const cluster = new Cluster(opts);
  for (const id of nodeIds) cluster.addNodeNoRebalance(id);
  return cluster;
}
