import { createServer as httpCreateServer } from 'node:http';
import { NotFoundError, UnavailableError } from './cluster.js';

function sendJson(res, status, obj) {
  const body = Buffer.from(JSON.stringify(obj));
  res.writeHead(status, { 'content-type': 'application/json', 'content-length': body.length });
  res.end(body);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

/**
 * REST API:
 *   PUT    /blobs/:id        body = raw blob bytes  -> 201 {id, checksum, size, replicas}
 *   GET    /blobs/:id        -> 200 raw bytes (+ x-shardvault-checksum header) | 404
 *   DELETE /blobs/:id        -> 200 {id, removedCopies}
 *   GET    /cluster/stats    -> 200 cluster statistics JSON
 */
export function createServer(cluster) {
  return httpCreateServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://localhost');
      const parts = url.pathname.split('/').filter(Boolean).map(decodeURIComponent);

      if (req.method === 'GET' && parts.length === 2 && parts[0] === 'cluster' && parts[1] === 'stats') {
        return sendJson(res, 200, cluster.stats());
      }

      if (parts.length === 2 && parts[0] === 'blobs') {
        const id = parts[1];
        if (req.method === 'PUT') {
          const body = await readBody(req);
          const result = cluster.put(id, body);
          return sendJson(res, 201, result);
        }
        if (req.method === 'GET') {
          try {
            const data = cluster.get(id);
            res.writeHead(200, {
              'content-type': 'application/octet-stream',
              'content-length': data.length,
            });
            return res.end(data);
          } catch (err) {
            if (err instanceof NotFoundError) return sendJson(res, 404, { error: err.message });
            if (err instanceof UnavailableError) return sendJson(res, 503, { error: err.message });
            throw err;
          }
        }
        if (req.method === 'DELETE') {
          const removedCopies = cluster.delete(id);
          if (removedCopies === 0) return sendJson(res, 404, { error: `blob not found: ${id}` });
          return sendJson(res, 200, { id, removedCopies });
        }
      }

      return sendJson(res, 404, { error: `no route: ${req.method} ${url.pathname}` });
    } catch (err) {
      return sendJson(res, 500, { error: String(err && err.message || err) });
    }
  });
}
