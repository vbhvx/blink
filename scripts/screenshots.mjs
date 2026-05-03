// Screenshot every page of the site, one image per screen, at 1440, 768 and 390, and drive the
// playground (presets, a typed command, cutting and reconnecting the replica) to check it works.
// Needs Playwright; it is not a dependency of this repo, so point at an install:
//   PLAYWRIGHT=/path/to/node_modules/playwright/index.mjs node scripts/screenshots.mjs [outDir]
// The site must be served first: npm run web (http://127.0.0.1:6480).
import fs from 'node:fs';

const pw = await import(process.env.PLAYWRIGHT ?? '/Users/vaibhavsaini/Desktop/Projects/Built/39_Shipshape/node_modules/playwright/index.mjs');
const base = process.env.SITE ?? 'http://127.0.0.1:6480';
const out = process.argv[2] ?? 'web/shots';
fs.mkdirSync(out, { recursive: true });
const browser = await pw.chromium.launch();
let failures = 0;
for (const [name, route] of [['landing', '/'], ['playground', '/playground'], ['docs', '/docs'], ['benchmarks', '/benchmarks']]) {
  for (const [w, h] of [[1440, 900], [768, 1024], [390, 844]]) {
    const page = await browser.newPage({ viewport: { width: w, height: h } });
    const errors = [];
    page.on('pageerror', (e) => errors.push(String(e)));
    page.on('console', (m) => m.type() === 'error' && errors.push(m.text()));
    await page.goto(base + route, { waitUntil: 'networkidle' });
    if (name === 'playground') {
      await page.click('[data-preset="basics"]');
      await page.fill('#cmd', 'SET user:1 "Ada Lovelace" EX 120');
      await page.press('#cmd', 'Enter');
      await page.click('[data-preset="replica"]');
      await page.click('#link');
      await page.waitForTimeout(700);
      const [a, b] = await page.$$eval('#repl code', (els) => els.map((e) => e.textContent));
      if (a !== b) errors.push(`replica digest ${b} differs from primary ${a}`);
    }
    await page.waitForTimeout(1200);
    const H = await page.evaluate(() => document.documentElement.scrollHeight);
    const W = await page.evaluate(() => document.documentElement.scrollWidth);
    if (W > w) errors.push(`horizontal overflow: ${W}px at ${w}px`);
    for (let y = 0, i = 0; y < H && i < 10; y += h, i++) {
      await page.evaluate((y) => window.scrollTo(0, y), y);
      await page.waitForTimeout(500);
      await page.screenshot({ path: `${out}/${name}-${w}-${i}.png` });
    }
    console.log(`${name} ${w}: ${Math.round(H / h)} screens${errors.length ? ', ERRORS: ' + errors.join('; ') : ', ok'}`);
    failures += errors.length;
    await page.close();
  }
}
await browser.close();
process.exit(failures ? 1 : 0);
