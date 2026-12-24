import { beforeAll, expect, mock, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import benchmarks from '../src/data/benchmarks.json';
import { site } from '../src/data/site';
import { copyCommand } from '../src/lib/copy';

// HTML tests read the built home page. Run `bun run build` first.
const built = join(import.meta.dir, '../dist/index.html');
let html = '';
beforeAll(() => {
  if (!existsSync(built)) throw new Error('dist/index.html is missing. Run: bun run build');
  html = readFileSync(built, 'utf8');
});

const node = {} as Node;

test('copyCommand reports copied only when the clipboard accepted it', async () => {
  const select = mock((_target: Node) => {});
  expect(await copyCommand('x', node, { write: async () => {}, select })).toBe('copied');
  expect(select).toHaveBeenCalledTimes(0);
  const denied = async () => {
    throw new Error('denied');
  };
  expect(await copyCommand('x', node, { write: denied, select })).toBe('selected');
  expect(select).toHaveBeenCalledTimes(1);
  expect(select).toHaveBeenCalledWith(node);
});

test('the page has one h1, the headline, and its own browser title', () => {
  expect(html.match(/<h1[\s>]/g)).toHaveLength(1);
  expect(html).toContain('Jobs, schedules, and pub/sub in one binary.');
  expect(html).toContain('<title>xqueue: job queue, workflows, and relay in Rust</title>');
});

test('install command covers Linux/macOS and links to Windows and source build', () => {
  const installBlock = html.match(/<figure[^>]*data-install[\s\S]*?<\/figure>/)?.[0] ?? '';
  expect(installBlock).toContain('/install.sh');
  expect(installBlock).toContain('Linux or macOS');
  expect(installBlock).toContain('href="/installation/#windows"');
  expect(installBlock).toContain('href="/installation/#build-from-source"');
});

test('all four code panels are visible without JavaScript', () => {
  const panels = html.match(/<div[^>]*role="tabpanel"[^>]*>/g) ?? [];
  expect(panels).toHaveLength(4);
  for (const panel of panels) expect(panel).not.toMatch(/\shidden[\s>=]/);
});

test('metrics come from benchmarks.json and link to the full table', () => {
  for (const { value, label } of benchmarks.headline) {
    expect(html).toContain(value);
    expect(html).toContain(label);
  }
  expect(html).toContain('href="/benchmarks/"');
});

test('the home links every capability to its page', () => {
  for (const page of ['queues', 'workers', 'flows-and-cron', 'workflows', 'relay', 'mcp']) {
    expect(html).toMatch(new RegExp(`<h3[^>]*><a href="/${page}/"`));
  }
});

test('the footer shows the workspace version', () => {
  expect(html).toContain(`v${site.version}`);
});
