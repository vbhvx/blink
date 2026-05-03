#!/usr/bin/env node
// blink-server [config-file] [--name value ...]
import { parseArgs, PARAMS, DEFAULTS } from '../src/server/config.ts';
import { BlinkServer, VERSION } from '../src/server/server.ts';
import { AofCorruption } from '../src/server/aof.ts';

const args = process.argv.slice(2);
if (args.includes('--help') || args.includes('-h')) {
  const lines = [...PARAMS.entries()].map(([name, p]) => `  --${name.padEnd(28)} default: ${p.show(DEFAULTS) || '(none)'}`);
  process.stdout.write(`blink-server ${VERSION}\n\nUsage: blink-server [config-file] [--option value ...]\n\nOptions (also valid as "name value" lines in a config file):\n${lines.join('\n')}\n`);
  process.exit(0);
}
if (args.includes('--version') || args.includes('-v')) {
  process.stdout.write(`blink-server ${VERSION} (node ${process.versions.node})\n`);
  process.exit(0);
}

let server: BlinkServer;
try {
  server = new BlinkServer(parseArgs(args));
  await server.start();
} catch (e) {
  const msg = e instanceof AofCorruption ? `Bad append-only file: ${e.message}` : (e as Error).message;
  process.stderr.write(`# FATAL: ${msg}\n`);
  process.exit(1);
}

for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.once(sig, () => {
    server.log('info', `received ${sig}, flushing the log and exiting`);
    void server.stop().then(() => process.exit(0));
  });
}
