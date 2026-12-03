import { createCluster } from './cluster.js';
import { createServer } from './server.js';

const port = Number(process.env.PORT || 8080);
const cluster = createCluster(['node-1', 'node-2', 'node-3', 'node-4', 'node-5']);
createServer(cluster).listen(port, () => {
  console.log(`ShardVault listening on http://localhost:${port} (5 nodes, RF=3)`);
});
