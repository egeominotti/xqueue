import { afterAll, beforeAll, expect, test } from 'bun:test';
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const WEBSITE = join(import.meta.dir, '..');
const unset = mkdtempSync(join(tmpdir(), 'xqueue-site-unset-'));
const slashed = mkdtempSync(join(tmpdir(), 'xqueue-site-slash-'));
const subpath = mkdtempSync(join(tmpdir(), 'xqueue-site-subpath-'));

/** Build the site into `outDir`, so `dist/` is left alone. */
async function build(outDir: string, siteUrl?: string, siteBase?: string): Promise<void> {
  const env = Object.fromEntries(
    Object.entries(process.env).filter(
      ([key, value]) => value !== undefined && key !== 'SITE_URL' && key !== 'SITE_BASE',
    ),
  ) as Record<string, string>;
  if (siteUrl) env.SITE_URL = siteUrl;
  if (siteBase) env.SITE_BASE = siteBase;
  const child = Bun.spawn([process.execPath, 'x', 'astro', 'build', '--outDir', outDir], {
    cwd: WEBSITE,
    env,
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (code !== 0) throw new Error(`astro build failed (${code}):\n${stdout}\n${stderr}`);
}

beforeAll(async () => {
  await build(unset);
  await build(slashed, 'https://docs.example.test/');
  await build(subpath, 'https://egeominotti.github.io/xqueue/', '/xqueue');
}, 300_000);

afterAll(() => {
  rmSync(unset, { recursive: true, force: true });
  rmSync(slashed, { recursive: true, force: true });
  rmSync(subpath, { recursive: true, force: true });
});

const page = (outDir: string) => readFileSync(join(outDir, 'queues', 'index.html'), 'utf8');

test('without SITE_URL there is no canonical tag, no og:image, and no sitemap', () => {
  const html = page(unset);
  expect(html).not.toContain('rel="canonical"');
  expect(html).not.toContain('og:image');
  expect(existsSync(join(unset, 'sitemap-index.xml'))).toBe(false);
});

test('a trailing slash in SITE_URL does not produce a double slash', () => {
  const html = page(slashed);
  expect(html).toContain('<link rel="canonical" href="https://docs.example.test/queues/"');
  expect(html).toContain('content="https://docs.example.test/og.png"');
  expect(html).not.toMatch(/https:\/\/docs\.example\.test\/\//);
  expect(existsSync(join(slashed, 'sitemap-index.xml'))).toBe(true);
  expect(readFileSync(join(slashed, 'sitemap-0.xml'), 'utf8')).toContain('<loc>https://docs.example.test/queues/</loc>');
});

test('GitHub Pages SITE_BASE prefixes internal links, canonical, and og:image cleanly', () => {
  const home = readFileSync(join(subpath, 'index.html'), 'utf8');
  const html = page(subpath);
  expect(home).toContain('href="/xqueue/quickstart/"');
  expect(html).toContain('<link rel="canonical" href="https://egeominotti.github.io/xqueue/queues/"');
  expect(html).toContain('content="https://egeominotti.github.io/xqueue/og.png"');
  expect(html).toContain('href="/xqueue/workers/"');
});
