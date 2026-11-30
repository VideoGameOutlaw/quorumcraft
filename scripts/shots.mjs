import { chromium } from '@playwright/test';
import { startServer } from './serve.mjs';
import path from 'node:path';
import { mkdir } from 'node:fs/promises';

const { server, url } = await startServer('docs', 5302);
const browser = await chromium.launch({
  headless: true,
  args: ['--use-angle=swiftshader', '--enable-unsafe-swiftshader']
});

async function shot(name, viewport, hash, action) {
  const page = await browser.newPage({ viewport, deviceScaleFactor: 1 });
  const errors = [];
  page.on('pageerror', (e) => errors.push(String(e)));
  page.on('console', (m) => { if (m.type() === 'error') errors.push(m.text()); });
  await page.goto(`${url}/index.html${hash}`);
  await page.waitForFunction(() => {
    const c = document.querySelector('#diagram');
    return c && c.width > 200;
  }, null, { timeout: 30000 });
  await page.waitForTimeout(350);
  if (action) await action(page);
  await page.waitForTimeout(150);
  const metrics = await page.evaluate(() => {
    const c = document.querySelector('#diagram');
    const ctx = c.getContext('2d');
    const d = ctx.getImageData(0, 0, c.width, c.height).data;
    let ink = 0, total = 0;
    for (let i = 0; i < d.length; i += 4 * 29) {
      total++;
      if (Math.abs(d[i] - 246) > 10 || Math.abs(d[i + 1] - 241) > 10 || Math.abs(d[i + 2] - 230) > 10) ink++;
    }
    return {
      inkRatio: Number((ink / total).toFixed(3)),
      overflow: document.documentElement.scrollWidth - window.innerWidth,
      canvas: { w: c.width, h: c.height },
      tick: document.querySelector('#tick-label').textContent
    };
  });
  const out = path.resolve(name.startsWith('docs/') ? name : path.join('test-results', name));
  await page.screenshot({ path: out });
  console.log(name, JSON.stringify(metrics), errors.length ? `ERRORS=${errors.join('|')}` : '');
  await page.close();
}

await mkdir('docs', { recursive: true });
await mkdir('test-results', { recursive: true });
await shot('docs/hero.png', { width: 1440, height: 900 }, '#s=1&t=130&p=0', async (page) => {
  const btn = page.locator('#event-list button').first();
  if (await btn.count()) await btn.dispatchEvent('click');
});
await shot('docs/mobile.png', { width: 390, height: 844 }, '#s=0&p=0');
await shot('candidate-bug.png', { width: 1440, height: 900 }, '#s=3&t=180&p=0');
await shot('candidate-snap.png', { width: 1440, height: 900 }, '#s=2&t=236&p=0');
await shot('mobile-sheet.png', { width: 390, height: 844 }, '#s=1&t=130&p=0', async (page) => {
  const btn = page.locator('#event-list button').first();
  if (await btn.count()) await btn.dispatchEvent('click');
});

await browser.close();
server.close();
