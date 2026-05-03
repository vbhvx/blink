#!/usr/bin/env node
// blink-check-aof [--fix] <data-dir>
// Checks every file in the manifest parses as complete RESP commands. With --fix, truncates the
// last file at the last complete command before the damage (data after that point is lost, which
// the tool prints). Damage in an earlier file is reported but not fixed automatically.
import fs from 'node:fs';
import path from 'node:path';
import { AofCorruption, loadFile, parseManifest } from '../src/server/aof.ts';

const args = process.argv.slice(2);
const fix = args.includes('--fix');
const dir = args.filter((a) => a !== '--fix')[0];
if (!dir) {
  process.stderr.write('Usage: blink-check-aof [--fix] <data-dir>\n');
  process.exit(2);
}
const aofDir = path.join(dir, 'appendonly');
const manifest = parseManifest(fs.readFileSync(path.join(aofDir, 'manifest'), 'latin1'));
const files = [...(manifest.base ? [manifest.base] : []), ...manifest.incrs];
let bad = false;
files.forEach((name, i) => {
  const file = path.join(aofDir, name);
  const last = i === files.length - 1;
  try {
    const r = loadFile(file, null, false, last);
    process.stdout.write(`${name}: ok, ${r.commands} commands, ${r.bytes} bytes\n`);
  } catch (e) {
    if (!(e instanceof AofCorruption)) throw e;
    bad = true;
    const size = fs.statSync(file).size;
    process.stdout.write(`${name}: CORRUPT: ${e.message}\n`);
    if (fix && last && e.goodOffset >= 0) {
      fs.truncateSync(file, e.goodOffset);
      process.stdout.write(`${name}: truncated to ${e.goodOffset} bytes (${size - e.goodOffset} bytes discarded)\n`);
      bad = false;
    } else if (fix) {
      process.stdout.write(`${name}: not the last file; refusing to cut history in the middle. Restore from a copy.\n`);
    }
  }
});
process.exit(bad ? 1 : 0);
