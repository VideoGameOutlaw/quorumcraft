const { test, expect } = require('@playwright/test');

test.describe('Quorumcraft debugger', () => {
  let errors;

  test.beforeEach(async ({ page }) => {
    errors = [];
    page.on('pageerror', (err) => errors.push(String(err)));
    page.on('console', (msg) => {
      if (msg.type() === 'error') errors.push(msg.text());
    });
  });

  test.afterEach(async () => {
    expect(errors, errors.join('\n')).toEqual([]);
  });

  test('opens on a rendered timeline with four scenarios', async ({ page }) => {
    await page.goto('/index.html');
    await expect(page).toHaveTitle(/Quorumcraft/);
    const options = page.locator('#scenario option');
    await expect(options).toHaveCount(4);
    await expect(page.locator('#tick-label')).toHaveText(/\d+ \/ \d+/);
    const size = await page.evaluate(() => {
      const c = document.querySelector('#diagram');
      return { w: c.width, h: c.height, cssW: c.clientWidth };
    });
    expect(size.w).toBeGreaterThan(400);
    expect(size.h).toBeGreaterThan(150);
    const cssHeight = await page.locator('#diagram').evaluate((c) => c.clientHeight);
    expect(cssHeight).toBeGreaterThanOrEqual(480);
    const headerHeight = await page.locator('.masthead').evaluate((el) => el.getBoundingClientRect().height);
    expect(headerHeight).toBeLessThan(140);
    // Pixels are actually painted, not just a blank canvas.
    const coverage = await page.evaluate(() => {
      const c = document.querySelector('#diagram');
      const ctx = c.getContext('2d');
      const data = ctx.getImageData(0, 0, c.width, c.height).data;
      let nonBlank = 0;
      for (let i = 0; i < data.length; i += 4 * 37) {
        const r = data[i], g = data[i + 1], b = data[i + 2];
        if (Math.abs(r - 246) > 6 || Math.abs(g - 241) > 6 || Math.abs(b - 230) > 6) nonBlank++;
      }
      return nonBlank;
    });
    expect(coverage).toBeGreaterThan(100);
    await expect(page.locator('#log-rows .log-row')).toHaveCount(3);
  });

  test('scrubs, filters and changes scenario', async ({ page }) => {
    await page.goto('/index.html');
    const read = () => page.locator('#tick-label').textContent();
    const before = await read();
    await page.locator('#fwd10').click();
    const after = await read();
    expect(after).not.toBe(before);

    await page.locator('#filter').selectOption('App');
    await expect(page.locator('#filter')).toHaveValue('App');

    const rangeBefore = await page.locator('#view-range').textContent();
    await page.locator('#zoom').selectOption('4');
    const rangeAfter = await page.locator('#view-range').textContent();
    expect(rangeAfter).not.toBe(rangeBefore);
    await page.locator('#pan').fill('10');
    await expect(page.locator('#view-range')).not.toHaveText(rangeAfter);

    await page.locator('#scenario').selectOption('3');
    await expect(page.locator('#subtitle')).toContainText(/planted|commit|bug/i);
    await expect(page.locator('#violation')).toBeVisible();
  });

  test('keyboard moves time and updates the URL', async ({ page }) => {
    await page.goto('/index.html');
    await page.locator('#diagram').focus();
    const before = await page.locator('#tick-label').textContent();
    await page.keyboard.press('ArrowRight');
    const after = await page.locator('#tick-label').textContent();
    expect(after).not.toBe(before);
    const hash = await page.evaluate(() => location.hash);
    expect(hash).toMatch(/t=\d+/);
  });

  test('selecting an event shows details', async ({ page }) => {
    await page.goto('/index.html');
    const first = page.locator('#event-list button').first();
    await expect(first).toBeVisible();
    await first.click();
    await expect(page.locator('#details-body')).toContainText(/time|event|type/i);
    await expect(first).toHaveAttribute('aria-pressed', 'true');
  });

  test('desktop details panel matches the diagram height', async ({ page }) => {
    await page.setViewportSize({ width: 1280, height: 900 });
    await page.goto('/index.html');
    const stage = await page.locator('#stage').evaluate((el) => el.getBoundingClientRect().height);
    const details = await page.locator('#details').evaluate((el) => el.getBoundingClientRect().height);
    expect(Math.abs(stage - details)).toBeLessThanOrEqual(2);
  });

  test('mobile layout has no horizontal overflow', async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto('/index.html');
    await expect(page.locator('#diagram')).toBeVisible();
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);
    expect(overflow).toBeLessThanOrEqual(1);
    // The bottom sheet opens when an event is selected.
    await expect(page.locator('#details-close')).toBeVisible();

    await page.setViewportSize({ width: 360, height: 800 });
    await page.waitForTimeout(150);
    const narrow = await page.evaluate(() => ({
      overflow: document.documentElement.scrollWidth - window.innerWidth,
      canvas: document.querySelector('#diagram').clientWidth
    }));
    expect(narrow.overflow).toBeLessThanOrEqual(1);
    expect(narrow.canvas).toBeGreaterThan(280);
  });
});
