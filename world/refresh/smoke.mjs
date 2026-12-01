// Pre-deploy smoke for the daily refresh. Exit 0 only when every view loads clean.
//   node refresh/smoke.mjs --url http://127.0.0.1:4521/ [--out <dir>] [--expect-date YYYY-MM-DD]
// Views: desk 1440x900, phone 390x844, and ?earth=real at desk size. In each view it:
//   - waits for the page's own ready flag (documentElement.dataset.ready === '1');
//   - walks every waypoint in window.MW.WPS (reduced motion, short dwell) so every mod inits;
//   - fails on any page error, any console error (favicon excepted), any failed or non-2xx
//     request for data/*.json, mods/* or app files, a mod slot showing the core "failed to load"
//     line, an empty world (no markets, no CBOT headline), horizontal scroll, or an edition stamp
//     whose date differs from --expect-date.
// Writes one screenshot per view at the orbit stop plus report.json into --out.
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';

const argv = process.argv.slice(2);
const arg = (n, d) => { const i = argv.indexOf(n); return i > -1 ? argv[i + 1] : d; };
const BASE = arg('--url', 'http://127.0.0.1:4521/');
const OUT = path.resolve(arg('--out', 'lab/refresh-smoke'));
const EXPECT = arg('--expect-date', null);
const BUILD = path.resolve(path.dirname(new URL(import.meta.url).pathname), '..');
const { chromium } = createRequire(path.join(BUILD, 'package.json'))('playwright-core');
const CHROME = process.env.MW_CHROME || '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome';
fs.mkdirSync(OUT, { recursive: true });

const VIEWS = [
  { name: 'desk', w: 1440, h: 900, q: '' },
  { name: 'phone', w: 390, h: 844, q: '' },
  { name: 'real', w: 1440, h: 900, q: '?earth=real' },
];
const browser = await chromium.launch({ executablePath: CHROME, args: ['--use-angle=metal', '--enable-gpu'] });
const results = [];
let failed = false;
for (const v of VIEWS) {
  const problems = [];
  const page = await browser.newPage({ viewport: { width: v.w, height: v.h }, reducedMotion: 'reduce', deviceScaleFactor: 1 });
  page.on('pageerror', e => problems.push(`pageerror: ${e}`));
  page.on('console', m => { if (m.type() === 'error' && !/favicon/.test(m.text())) problems.push(`console: ${m.text()}`); });
  page.on('requestfailed', r => { if (!/favicon/.test(r.url())) problems.push(`requestfailed: ${r.url()} ${r.failure()?.errorText}`); });
  page.on('response', r => { if (r.status() >= 400 && !/favicon/.test(r.url())) problems.push(`http ${r.status()}: ${r.url()}`); });
  try {
    await page.goto(BASE + v.q, { waitUntil: 'networkidle', timeout: 45000 });
    await page.waitForFunction(() => document.documentElement.dataset.ready === '1', null, { timeout: 30000 });
    const wps = await page.evaluate(() => window.MW.WPS.map(w => ({ id: w.id, mid: (w.a + Math.min(1, w.b)) / 2 })));
    let orbitShot = false;
    for (const w of wps) {
      await page.evaluate(p => scrollTo(0, p * (document.documentElement.scrollHeight - innerHeight)), w.mid);
      await page.waitForTimeout(350);
      if (w.id === 'orbit' && !orbitShot) {
        await page.waitForTimeout(1200);
        await page.screenshot({ path: path.join(OUT, `${v.name}-orbit.png`) });
        orbitShot = true;
      }
    }
    await page.waitForTimeout(800);
    const s = await page.evaluate(() => {
      const D = window.MW?.D || {};
      const head = D.markets?.cbot?.blocks?.price?.data?.headline;
      const failedSlots = [...document.querySelectorAll('body *')]
        .filter(e => e.children.length === 0 && /section failed to load/.test(e.textContent || ''))
        .map(e => (e.closest('[id]')?.id || e.className || e.tagName).toString().slice(0, 60));
      return {
        stamp: document.querySelector('#stamp')?.textContent || null,
        edition: window.MW?.edition || null,
        markets: Object.keys(D.markets || {}).length,
        cbot: head ? { close: head.home_value, unit: head.home_unit, as_of: head.as_of } : null,
        mods: (window.MW_MODS || []).map(m => m.name),
        failedSlots,
        hScroll: document.documentElement.scrollWidth > innerWidth,
      };
    });
    if (!s.markets) problems.push('world.json has no markets');
    if (!s.cbot || s.cbot.close == null) problems.push('no CBOT headline close');
    if (s.failedSlots.length) problems.push(`mod slots failed to load: ${s.failedSlots.join(', ')}`);
    if (s.hScroll) problems.push('horizontal scroll');
    if (EXPECT && s.edition?.date !== EXPECT) problems.push(`edition date ${s.edition?.date} != expected ${EXPECT}`);
    results.push({ view: v.name, ...s, problems });
  } catch (e) {
    problems.push(`smoke crashed: ${e}`);
    results.push({ view: v.name, problems });
  }
  if (problems.length) failed = true;
  await page.close();
}
await browser.close();
fs.writeFileSync(path.join(OUT, 'report.json'), JSON.stringify(results, null, 1));
for (const r of results) {
  console.log(`${r.view}: ${r.problems.length ? 'FAIL' : 'ok'} | ${r.stamp ?? 'no stamp'} | markets ${r.markets ?? '?'} | mods ${r.mods?.length ?? '?'}`);
  for (const p of r.problems) console.log(`  - ${p}`);
}
process.exit(failed ? 1 : 0);
