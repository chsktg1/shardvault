# ShardVault

A distributed blob storage **emulation** in a single process, built for a
Microsoft Software Engineer II, Azure Storage style job description:
distributed file systems, backend scalability, reliability, and performance.
Plain Node.js standard library only — no dependencies.

## Run

```bash
npm test          # node --test — 15 tests
npm start         # REST server on PORT (default 8080), 5 nodes, RF=3
```

```bash
curl -X PUT --data-binary 'hello' localhost:8080/blobs/greeting
curl localhost:8080/blobs/greeting
curl localhost:8080/cluster/stats
```

## Design

```
        ┌──────────── consistent hashing ring (100 vnodes / node) ────────────┐
 PUT ──►│  hash(blobId) ─► walk clockwise ─► 3 distinct replica nodes          │──► node-1  node-3  node-5
 GET ──►│  replicas in preference order, SHA-256 verified, read repair        │
        └──────────────────────────────────────────────────────────────────────┘
```

- **Core library** (`src/cluster.js`, `src/ring.js`, `src/node.js`): a
  `Cluster` owns in-memory `StorageNode`s and a `ConsistentHashRing`.
- **Consistent hashing** (`src/ring.js`): each physical node owns 100 virtual
  nodes placed by SHA-256. A blob's position is the first 64 bits of
  SHA-256(blobId); its replicas are the first 3 *distinct* physical nodes
  clockwise from that position. Placement is deterministic across processes
  for the same membership.
- **Replication factor 3**: every `put` writes the blob and its SHA-256
  checksum to exactly 3 distinct nodes (verified in tests over 30 blobs:
  30 blobs = 90 copies).
- **Checksum verification + read repair**: the checksum is stored as metadata
  separate from the bytes, so bit rot is detectable. `get` walks replicas in
  preference order, skips dead nodes, and re-hashes each candidate. A corrupt
  replica is counted (`counters.corruptDetected`), skipped, and — once a
  healthy copy is found — repaired in place from it (`counters.repairs`)
  before the read returns. Missing copies on live ideal replicas are also
  backfilled. If copies exist but none is healthy/live, `get` throws
  `UnavailableError`; if the blob never existed, `NotFoundError`.
- **Node failure**: `killNode` marks a node dead; its data is untouched but
  unreachable. Reads keep being served by the remaining replicas — a blob
  survives losing 2 of its 3 replica nodes. Reviving a node restores it.
- **Rebalance on join**: `addNode` rebuilds the ring and re-evaluates every
  blob's ideal replica set. Only blobs whose ideal set differs gain/lose a
  copy; all other placements are byte-identical. Measured on the test
  workload (120 blobs, 4 → 5 nodes, RF=3): **79 of 120 keys changed replica
  set, 79 copies added and 79 removed out of 360 total copies — ~22% of the
  stored data moved, in line with the ~1/N a consistent-hashing join should
  move.** (The share of *keys* touched is higher than 1/N because with RF=3
  the new node enters a key's top-3 whenever it lands in any of 3 slots; the
  invariant that matters is that untouched keys never move, unlike a
  modulo-N rehash which would remap nearly everything.) A rebalance with no
  membership change moves 0 keys.
- **REST API** (`src/server.js`, `node:http` only):

  | Method | Route | Behaviour |
  |---|---|---|
  | `PUT` | `/blobs/:id` | raw body = blob bytes → `201 {id, checksum, size, replicas}` |
  | `GET` | `/blobs/:id` | `200` raw bytes, `404` missing, `503` no healthy replica |
  | `DELETE` | `/blobs/:id` | removes every copy → `200 {id, removedCopies}` |
  | `GET` | `/cluster/stats` | node liveness, blob/copy counts, counters, last rebalance |

- **Stats** (`GET /cluster/stats` / `cluster.stats()`): total/alive nodes,
  total blobs, total copies, per-node blob counts, and counters for reads,
  writes, corruptions detected, and repairs.

## Tests — 15/15 passing (`node --test`, Node v24)

- put/get roundtrip (text and binary, exact bytes)
- missing blob → `NotFoundError`
- replication factor honored: blob on exactly 3 nodes; 30 blobs = 90 copies
- deterministic placement across cluster instances
- checksum corruption detected and repaired from a healthy replica
- 2 of 3 replicas corrupted → still reads correctly, both repaired
- node kill: reads served from remaining replicas; last replica killed →
  unavailable (not wrong data); revive restores service
- overwrite updates all replicas (data + checksum, still exactly 3 copies)
- node join rebalance: moved keys < total keys (79/120), data intact, RF held
- no-op rebalance moves 0 keys
- delete removes every copy; stats report liveness/counts; custom RF=2 works
- REST: PUT/GET roundtrip + stats endpoint; REST GET survives a replica kill

## Honest limits

- **Single-process emulation.** All "nodes" are objects in one Node process.
  There is no real network, no RPC, no cross-machine failure domain — a
  process crash loses the whole cluster, which a real distributed store
  would survive.
- **In-memory only, no persistence.** Nothing is written to disk; restarting
  the server loses all blobs.
- **No concurrency control / consensus.** No Raft/Paxos, no quorum writes
  (writes go to all live replicas synchronously), no versioning or conflict
  resolution, no anti-entropy beyond read repair, and no hinted handoff —
  a `put` while a replica is dead writes fewer copies and relies on a later
  read or rebalance to backfill.
- **No auth, no TLS, no multi-tenancy, no blob size limits** — the REST API
  buffers whole request bodies in memory, so it is unsuitable for large blobs.
- **Rebalance is synchronous and stop-the-world** within the process; a real
  system would stream copies in the background with throttling.
- The design mirrors the *ideas* behind systems like Azure Blob Storage /
  Dynamo-style stores (consistent hashing, replication, checksums, read
  repair) at teaching scale — it is not a port of any of them.

## Layout

```
src/ring.js        consistent hashing ring with virtual nodes
src/node.js        in-memory storage node, SHA-256 helpers, fault injection
src/cluster.js     placement, put/get with read repair, rebalance, stats
src/server.js      node:http REST API
src/index.js       public exports
src/server-main.js standalone server entry point
test/shardvault.test.js
```
