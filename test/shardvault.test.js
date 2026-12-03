import { test } from 'node:test';
import assert from 'node:assert/strict';
import { createCluster, Cluster, NotFoundError } from '../src/index.js';
import { createServer } from '../src/server.js';
import { sha256 } from '../src/node.js';

const NODES = ['node-1', 'node-2', 'node-3', 'node-4', 'node-5'];
const fresh = () => createCluster(NODES);

test('put/get roundtrip returns the exact bytes', () => {
  const c = fresh();
  const payload = Buffer.from('hello shardvault — distributed blobs');
  const meta = c.put('blob-1', payload);
  assert.equal(meta.checksum, sha256(payload));
  assert.equal(meta.size, payload.length);
  assert.deepEqual(c.get('blob-1'), payload);
  // string input and binary input both roundtrip
  c.put('text', 'plain text');
  assert.equal(c.get('text').toString(), 'plain text');
  const bin = Buffer.from([0, 1, 2, 250, 255, 0, 99]);
  c.put('bin', bin);
  assert.deepEqual(c.get('bin'), bin);
});

test('get of a missing blob throws NotFoundError', () => {
  const c = fresh();
  assert.throws(() => c.get('nope'), NotFoundError);
});

test('replication factor honored: blob exists on exactly 3 nodes', () => {
  const c = fresh();
  for (let i = 0; i < 30; i++) c.put(`k-${i}`, `value-${i}`);
  for (let i = 0; i < 30; i++) {
    const holders = c.holdersOf(`k-${i}`);
    assert.equal(holders.length, 3, `k-${i} held by ${holders}`);
    // holders are exactly the ring's chosen replicas, all distinct
    assert.deepEqual(holders, [...c.replicaIds(`k-${i}`)].sort());
    assert.equal(new Set(holders).size, 3);
  }
  const stats = c.stats();
  assert.equal(stats.totalBlobs, 30);
  assert.equal(stats.totalCopies, 90);
  assert.equal(stats.replicationFactor, 3);
});

test('placement is deterministic across cluster instances', () => {
  const a = fresh(); const b = fresh();
  for (let i = 0; i < 20; i++) assert.deepEqual(a.replicaIds(`det-${i}`), b.replicaIds(`det-${i}`));
});

test('checksum corruption is detected and repaired from a healthy replica (read repair)', () => {
  const c = fresh();
  const payload = Buffer.from('important data that must survive bit rot');
  c.put('doc', payload);

  const [firstReplica] = c.replicaIds('doc');
  const victim = c.getNode(firstReplica);
  assert.equal(victim.corrupt('doc'), true);
  assert.equal(victim.isHealthy('doc'), false, 'precondition: replica is corrupt');

  const repairsBefore = c.stats().counters.repairs;
  const corruptBefore = c.stats().counters.corruptDetected;
  const got = c.get('doc');

  assert.deepEqual(got, payload, 'read returns the original bytes, not the corrupt copy');
  assert.ok(c.stats().counters.corruptDetected > corruptBefore, 'corruption was detected');
  assert.ok(c.stats().counters.repairs > repairsBefore, 'a repair happened');
  assert.equal(victim.isHealthy('doc'), true, 'corrupt replica was repaired in place');
  assert.deepEqual(victim.rawGet('doc').data, payload);
});

test('corrupting every replica except one still reads correctly and repairs them', () => {
  const c = fresh();
  const payload = Buffer.from('only one good copy left');
  c.put('fragile', payload);
  const replicas = c.replicaIds('fragile');
  c.getNode(replicas[0]).corrupt('fragile');
  c.getNode(replicas[1]).corrupt('fragile');
  assert.deepEqual(c.get('fragile'), payload);
  for (const id of replicas) assert.equal(c.getNode(id).isHealthy('fragile'), true);
});

test('node kill: reads still served from remaining replicas', () => {
  const c = fresh();
  const payload = Buffer.from('survives a node failure');
  c.put('resilient', payload);
  const replicas = c.replicaIds('resilient');

  c.killNode(replicas[0]);
  assert.deepEqual(c.get('resilient'), payload);

  c.killNode(replicas[1]);
  assert.deepEqual(c.get('resilient'), payload, 'one surviving replica is enough');

  // Killing the last replica makes it unavailable, not silently wrong.
  c.killNode(replicas[2]);
  assert.throws(() => c.get('resilient'), /no healthy replica/);

  // Reviving a node restores service with its intact data.
  c.reviveNode(replicas[2]);
  assert.deepEqual(c.get('resilient'), payload);
});

test('overwrite updates all replicas', () => {
  const c = fresh();
  c.put('config', Buffer.from('version-1'));
  const v2 = Buffer.from('version-2-is-longer');
  const meta = c.put('config', v2);
  assert.equal(meta.checksum, sha256(v2));
  assert.deepEqual(c.get('config'), v2);
  for (const id of c.replicaIds('config')) {
    const entry = c.getNode(id).rawGet('config');
    assert.deepEqual(entry.data, v2, `replica ${id} has new data`);
    assert.equal(entry.checksum, sha256(v2));
    assert.equal(c.getNode(id).isHealthy('config'), true);
  }
  assert.equal(c.holdersOf('config').length, 3, 'overwrite does not duplicate copies');
});

test('node join rebalance moves fewer keys than the total keyspace', () => {
  const c = createCluster(['n1', 'n2', 'n3', 'n4']);
  const TOTAL = 120;
  for (let i = 0; i < TOTAL; i++) c.put(`key-${i}`, `payload-${i}`);

  const before = new Map();
  for (let i = 0; i < TOTAL; i++) before.set(`key-${i}`, c.holdersOf(`key-${i}`));

  const report = (() => { c.addNode('n5'); return c.lastRebalance; })();
  assert.equal(report.totalKeys, TOTAL);
  assert.ok(report.movedKeys > 0, 'joining a node should move some keys');
  assert.ok(report.movedKeys < report.totalKeys,
    `moved ${report.movedKeys} of ${report.totalKeys} keys — must be < total (minimal movement)`);
  // Note: with RF=3 the share of *keys* whose replica set changes on a join
  // is ~RF/N (the new node enters many top-3 sets), while the share of the
  // keyspace / data that moves is ~1/N. The invariant that matters — and the
  // one a naive rehash-everything scheme would violate — is moved < total,
  // plus: untouched keys keep byte-identical placement, verified below.
  assert.ok(report.addedCopies < report.totalKeys, 'copies added are fewer than total keys');
  assert.ok(report.addedCopies > 0);

  // Independently recount changed placements.
  let changed = 0;
  for (let i = 0; i < TOTAL; i++) {
    const after = c.holdersOf(`key-${i}`);
    assert.equal(after.length, 3, 'RF still honored after rebalance');
    if (JSON.stringify(after) !== JSON.stringify(before.get(`key-${i}`))) changed++;
    assert.equal(c.get(`key-${i}`).toString(), `payload-${i}`, 'data intact after rebalance');
  }
  assert.equal(changed, report.movedKeys);
});

test('rebalance with no membership change moves nothing', () => {
  const c = fresh();
  for (let i = 0; i < 20; i++) c.put(`s-${i}`, `v${i}`);
  const report = c.rebalance();
  assert.equal(report.movedKeys, 0);
  assert.equal(report.addedCopies, 0);
  assert.equal(report.removedCopies, 0);
});

test('delete removes the blob from every node', () => {
  const c = fresh();
  c.put('gone', 'x');
  assert.equal(c.delete('gone'), 3);
  assert.equal(c.holdersOf('gone').length, 0);
  assert.throws(() => c.get('gone'), NotFoundError);
});

test('cluster stats report node liveness and blob counts', () => {
  const c = fresh();
  c.put('a', '1'); c.put('b', '2');
  c.killNode('node-2');
  const s = c.stats();
  assert.equal(s.totalNodes, 5);
  assert.equal(s.aliveNodes, 4);
  assert.equal(s.totalBlobs, 2);
  assert.equal(s.nodes.find((n) => n.id === 'node-2').alive, false);
});

test('custom replication factor is honored', () => {
  const c = new Cluster({ replicationFactor: 2 });
  for (const id of ['x1', 'x2', 'x3', 'x4']) c.addNodeNoRebalance(id);
  c.put('rf2', 'data');
  assert.equal(c.holdersOf('rf2').length, 2);
});

// ---- REST API -------------------------------------------------------------

async function withServer(fn) {
  const cluster = fresh();
  const server = createServer(cluster);
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const base = `http://127.0.0.1:${server.address().port}`;
  try { await fn(base, cluster); } finally { await new Promise((r) => server.close(r)); }
}

test('REST: PUT then GET roundtrips a blob, stats endpoint reports it', async () => {
  await withServer(async (base) => {
    const put = await fetch(`${base}/blobs/readme`, { method: 'PUT', body: 'api blob bytes' });
    assert.equal(put.status, 201);
    const meta = await put.json();
    assert.equal(meta.id, 'readme');
    assert.equal(meta.size, 14);
    assert.equal(meta.replicas.length, 3);

    const get = await fetch(`${base}/blobs/readme`);
    assert.equal(get.status, 200);
    assert.equal(await get.text(), 'api blob bytes');

    const missing = await fetch(`${base}/blobs/absent`);
    assert.equal(missing.status, 404);

    const statsRes = await fetch(`${base}/cluster/stats`);
    assert.equal(statsRes.status, 200);
    const stats = await statsRes.json();
    assert.equal(stats.totalBlobs, 1);
    assert.equal(stats.totalCopies, 3);
    assert.equal(stats.totalNodes, 5);
    assert.equal(stats.replicationFactor, 3);
  });
});

test('REST: GET after killing a replica node still returns the blob', async () => {
  await withServer(async (base, cluster) => {
    await fetch(`${base}/blobs/durable`, { method: 'PUT', body: 'still here' });
    cluster.killNode(cluster.replicaIds('durable')[0]);
    const res = await fetch(`${base}/blobs/durable`);
    assert.equal(res.status, 200);
    assert.equal(await res.text(), 'still here');
  });
});
