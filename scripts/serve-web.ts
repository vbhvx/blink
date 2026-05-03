// Static server for web/ on 127.0.0.1:6480 (override with PORT). Routes: / /playground /docs /benchmarks.
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const webRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../web');
const port = Number(process.env.PORT ?? 6480);
const types: Record<string, string> = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.mjs': 'text/javascript', '.css': 'text/css', '.json': 'application/json',
  '.svg': 'image/svg+xml', '.png': 'image/png', '.jpg': 'image/jpeg', '.webp': 'image/webp', '.woff2': 'font/woff2', '.map': 'application/json',
};
const routes: Record<string, string> = { '/': 'index.html', '/playground': 'playground.html', '/docs': 'docs.html', '/benchmarks': 'benchmarks.html' };

http
  .createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://x');
    const rel = routes[url.pathname] ?? decodeURIComponent(url.pathname).replace(/^\/+/, '');
    const file = path.resolve(webRoot, rel);
    if (!file.startsWith(webRoot + path.sep) && file !== webRoot) {
      res.writeHead(403).end();
      return;
    }
    fs.readFile(file, (err, data) => {
      if (err) {
        res.writeHead(404, { 'content-type': 'text/plain' }).end('not found');
        return;
      }
      res.writeHead(200, { 'content-type': types[path.extname(file)] ?? 'application/octet-stream' }).end(data);
    });
  })
  .listen(port, '127.0.0.1', () => console.log(`Blink site on http://127.0.0.1:${port}/`));
