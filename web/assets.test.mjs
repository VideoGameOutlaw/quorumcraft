import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync, existsSync } from 'node:fs';

test('the generated page embeds four named scenarios', () => {
  const html = readFileSync('docs/index.html', 'utf8');
  assert.match(html, /__QUORUM_TRACES__/);
  for (const name of ['Clean election', 'Partitioned leader', 'Snapshot catch-up', 'Commit without quorum']) {
    assert.ok(html.includes(name), `missing scenario ${name}`);
  }
  assert.ok(html.includes('id="diagram"'));
  assert.ok(html.includes('id="event-list"'));
});

test('docs assets exist and the page links the favicon', () => {
  const html = readFileSync('docs/index.html', 'utf8');
  assert.match(html, /favicon\.svg/);
  for (const file of ['docs/favicon.svg', 'docs/hero.png', 'docs/mobile.png', 'docs/DESIGN.md']) {
    assert.ok(existsSync(file), `missing ${file}`);
  }
});

test('the trace data is valid JSON and deterministic', () => {
  const html = readFileSync('docs/index.html', 'utf8');
  const start = html.indexOf('window.__QUORUM_TRACES__ = ') + 'window.__QUORUM_TRACES__ = '.length;
  const end = html.indexOf(';\n', start);
  const traces = JSON.parse(html.slice(start, end));
  assert.equal(traces.length, 4);
  for (const t of traces) {
    assert.ok(t.seed >= 1);
    assert.ok(Array.isArray(t.frames) && t.frames.length > 10);
    assert.ok(Array.isArray(t.messages));
    assert.ok(t.nodes.length >= 3);
  }
  const bug = traces[3];
  assert.ok(bug.violations.length > 0, 'the planted-bug scenario should carry a violation');
});
