// Bundle the browser playground (web/src/playground.ts + src/core) with esbuild into
// web/dist/playground.js. src/core has no Node imports, so it bundles as is.
import { buildSync } from 'esbuild';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const r = buildSync({
  entryPoints: [path.join(root, 'web/src/playground.ts')],
  bundle: true,
  format: 'esm',
  target: 'es2022',
  platform: 'browser',
  minify: true,
  sourcemap: true,
  outfile: path.join(root, 'web/dist/playground.js'),
  metafile: true,
});
const out = Object.entries(r.metafile.outputs).find(([f]) => f.endsWith('.js'))!;
console.log(`web/dist/playground.js ${(out[1].bytes / 1024).toFixed(1)} KB`);

// --- Generated pages: docs.html and benchmarks.html, from README.md sections and the live command
// registry, so the site cannot drift from the repository. A deliberately small markdown renderer.
import fs from 'node:fs';
import { commandTable } from './gen-docs.ts';

const readme = fs.readFileSync(path.join(root, 'README.md'), 'utf8');

function section(title: string): string {
  const start = readme.indexOf(`\n## ${title}`);
  if (start < 0) throw new Error('README has no section ' + title);
  const next = readme.indexOf('\n## ', start + 4);
  return readme.slice(readme.indexOf('\n', start + 1) + 1, next < 0 ? undefined : next);
}

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
function inline(s: string): string {
  return esc(s)
    .replace(/`([^`]+)`/g, '<code>$1</code>')
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/\[([^\]]+)\]\(([^)]+)\)/g, (_m, text: string, href: string) => {
      const map: Record<string, string> = { 'docs/PROTOCOL.md': 'docs.html#commands', '#known-limits': 'docs.html#limits', '#what-i-got-wrong': 'docs.html#mistakes' };
      const h = map[href] ?? (href.startsWith('http') ? href : null);
      return h ? `<a href="${h}">${text}</a>` : text;
    });
}

function md(src: string): string {
  const lines = src.split('\n');
  const out: string[] = [];
  let i = 0;
  while (i < lines.length) {
    const l = lines[i];
    if (l.startsWith('```')) {
      const body: string[] = [];
      for (i++; i < lines.length && !lines[i].startsWith('```'); i++) body.push(lines[i]);
      out.push(`<pre><code>${esc(body.join('\n'))}</code></pre>`);
      i++;
    } else if (l.startsWith('### ')) {
      out.push(`<h3>${inline(l.slice(4))}</h3>`);
      i++;
    } else if (l.startsWith('|')) {
      const rows: string[][] = [];
      for (; i < lines.length && lines[i].startsWith('|'); i++) rows.push(lines[i].trim().slice(1, -1).split('|').map((c) => c.trim()));
      const [head, align, ...body] = rows;
      const right = align.map((a) => a.endsWith(':'));
      out.push(
        '<div class="table-wrap"><table><thead><tr>' + head.map((h, k) => `<th${right[k] ? ' class="num"' : ''}>${inline(h)}</th>`).join('') + '</tr></thead><tbody>' +
          body.map((r) => '<tr>' + r.map((c, k) => `<td${right[k] ? ' class="num"' : ''}>${inline(c)}</td>`).join('') + '</tr>').join('') + '</tbody></table></div>',
      );
    } else if (/^\d+\. /.test(l)) {
      const items: string[] = [];
      while (i < lines.length && /^\d+\. /.test(lines[i])) {
        let item = lines[i].replace(/^\d+\. /, '');
        for (i++; i < lines.length && /^ {2,}\S/.test(lines[i]); i++) item += ' ' + lines[i].trim();
        items.push(item);
        while (i < lines.length && lines[i] === '' && /^\d+\. /.test(lines[i + 1] ?? '')) i++;
      }
      out.push('<ol>' + items.map((t) => `<li>${inline(t)}</li>`).join('') + '</ol>');
    } else if (l.startsWith('- ')) {
      const items: string[] = [];
      while (i < lines.length && lines[i].startsWith('- ')) {
        let item = lines[i].slice(2);
        for (i++; i < lines.length && /^ {2,}\S/.test(lines[i]); i++) item += ' ' + lines[i].trim();
        items.push(item);
      }
      out.push('<ul>' + items.map((t) => `<li>${inline(t)}</li>`).join('') + '</ul>');
    } else if (l.startsWith('> ')) {
      const body: string[] = [];
      for (; i < lines.length && lines[i].startsWith('>'); i++) body.push(lines[i].replace(/^> ?/, ''));
      out.push(`<blockquote>${body.join(' ').split(/\s{2,}|(?<=\.) (?=\*\*)/).map(inline).join(' ')}</blockquote>`);
    } else if (l.trim() === '') i++;
    else {
      const body: string[] = [];
      for (; i < lines.length && lines[i].trim() !== '' && !/^(```|\||- |\d+\. |### |> )/.test(lines[i]); i++) body.push(lines[i]);
      out.push(`<p>${inline(body.join(' '))}</p>`);
    }
  }
  return out.join('\n');
}

function page(file: string, title: string, description: string, current: string, h1: string, lead: string, body: string, toc: [string, string][]): void {
  const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${title}</title>
<meta name="description" content="${description}">
<meta name="theme-color" content="#0f0f0f">
<link rel="icon" href="favicon.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Familjen+Grotesk:wght@400..700&family=IBM+Plex+Mono:wght@400;500&display=swap" rel="stylesheet">
<link rel="stylesheet" href="site.css">
<link rel="stylesheet" href="doc.css">
</head>
<body>
<!-- generated by scripts/build-web.ts from README.md${file === 'docs.html' ? ' and the live command registry' : ''}; do not edit by hand -->
<a class="skip-link" href="#main">Skip to content</a>
<header class="topbar"><div class="wrap">
  <a class="logo" href="index.html"><i aria-hidden="true"></i>Blink</a>
  <nav aria-label="Main">${[['playground.html', 'Playground'], ['docs.html', 'Docs'], ['benchmarks.html', 'Benchmarks']].map(([h, t]) => `<a href="${h}"${t === current ? ' aria-current="page"' : ''}>${t}</a>`).join('')}</nav>
</div></header>
<main id="main" class="wrap doc">
  <div class="page-head"><h1>${h1}</h1><p class="lead">${lead}</p></div>
  <div class="doc-grid">
    <nav class="toc" aria-label="On this page">${toc.map(([id, t]) => `<a href="#${id}">${t}</a>`).join('')}</nav>
    <article class="prose">${body}</article>
  </div>
</main>
<footer class="footer"><div class="wrap"><span>Blink, a learning project. Runs locally; not for production data.</span><span><a href="playground.html">Open the playground</a></span></div></footer>
</body>
</html>
`;
  fs.writeFileSync(path.join(root, 'web', file), html);
  console.log(`web/${file} ${(html.length / 1024).toFixed(1)} KB`);
}

const cmds = commandTable();
const commandsHtml = cmds
  .map((g) => `<h3>${esc(g.group)}</h3><div class="table-wrap"><table><thead><tr><th>Command</th><th>Args</th><th>Flags</th><th>Notes</th></tr></thead><tbody>${g.rows.map((r) => `<tr><td><code>${r.name}</code></td><td>${r.args}</td><td>${r.flags}</td><td>${inline(r.note)}</td></tr>`).join('')}</tbody></table></div>`)
  .join('\n');
const total = cmds.reduce((a, g) => a + g.rows.length, 0);
page(
  'docs.html',
  'Blink docs: quick start, commands, limits and mistakes',
  `How to run Blink, the ${total} commands it supports over RESP2, its known limits, and the list of mistakes made while building it.`,
  'Docs',
  'Blink documentation',
  `Run the server, the ${total} commands it speaks, what it does not do, and what I got wrong while building it.`,
  [
    `<section id="quick-start"><h2>Quick start</h2>${md(section('Quick start'))}</section>`,
    `<section id="how"><h2>How it works</h2>${md(section('How it works'))}</section>`,
    `<section id="commands"><h2>Commands (${total})</h2><p>Generated from the server's command table. Args counts the arguments after the name (<code>2+</code> means at least two). <code>write</code> commands are refused on a replica; <code>denyoom</code> writes are refused when memory is over the limit and nothing can be evicted.</p>${commandsHtml}<p>Not supported: transactions, pub/sub, Lua, streams, sets, sorted sets, cluster, AUTH and ACLs, multiple databases, RDB files.</p></section>`,
    `<section id="limits"><h2>Known limits</h2>${md(section('Known limits'))}</section>`,
    `<section id="mistakes"><h2>What I got wrong</h2>${md(section('What I got wrong'))}</section>`,
  ].join('\n'),
  [['quick-start', 'Quick start'], ['how', 'How it works'], ['commands', 'Commands'], ['limits', 'Known limits'], ['mistakes', 'What I got wrong']],
);
page(
  'benchmarks.html',
  'Blink benchmarks: throughput, latency, crash and replication drills',
  'Measured GET and SET throughput and p50/p99 latency at 1 to 200 clients, crash drill and replication drill results, eviction hit rates and memory accounting, with the setup for each.',
  'Benchmarks',
  'Blink benchmarks',
  'Every number below comes from a script in the repository and a file in bench/results, with the machine and method beside it.',
  md(section('Results')).replace(/<h3>([^<]+)<\/h3>/g, (_m, t: string) => `<h2 id="${t.toLowerCase().replace(/<[^>]+>/g, '').replace(/[^a-z]+/g, '-').replace(/^-|-$/g, '')}">${t}</h2>`),
  [['crash-drill-npm-run-drill-crash', 'Crash drill'], ['replication-drill-npm-run-drill-replication', 'Replication drill'], ['throughput-and-latency-npm-run-bench', 'Throughput and latency'], ['eviction-quality-npm-run-bench-eviction', 'Eviction quality'], ['memory-accounting-node-expose-gc-bench-memory-ts', 'Memory accounting']],
);
