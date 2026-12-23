import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import benchmarks from '../src/data/benchmarks.json';
import { region } from '../src/lib/region';
import { rehypeWholeWords } from '../src/lib/rehype-whole-words.mjs';
import { parseVersion } from '../src/lib/version';

/** Rows of the table under "## Benchmarks" in the root README, as [benchmark, result]. */
function readmeBenchmarkRows(): string[][] {
  const readme = readFileSync(join(import.meta.dir, '../../README.md'), 'utf8');
  const section = readme.split('## Benchmarks')[1]?.split('\n## ')[0] ?? '';
  return section
    .split('\n')
    .filter((line) => line.startsWith('| '))
    .map((line) => line.split('|').slice(1, 3).map((cell) => cell.trim()))
    .filter(([name]) => name !== 'Benchmark' && !name?.startsWith(':'));
}

test('region returns dedented lines and rejects a missing or empty region', () => {
  expect(region('a\n  // #region docs\n  x();\n\n    y();\n  // #endregion\nb')).toBe('x();\n\n  y();');
  expect(region('# #region docs\nxqueue ping\n# #endregion')).toBe('xqueue ping');
  expect(region('// #region other\nz\n// #endregion', 'other')).toBe('z');
  expect(() => region('no markers')).toThrow('docs');
  expect(() => region('// #region docs\n// #endregion')).toThrow('docs');
  expect(() => region('// #region docs\nx')).toThrow('docs');
});

test('parseVersion reads the workspace version and rejects a missing one', () => {
  expect(parseVersion('[workspace.package]\nversion = "0.1.2"\n')).toBe('0.1.2');
  expect(() => parseVersion('[package]\nname = "x"')).toThrow();
  expect(() => parseVersion('[workspace.package]\nedition = "2024"\n[other]\nversion = "9.9.9"')).toThrow();
});

test('benchmarks.json matches the README table exactly', () => {
  const rows = readmeBenchmarkRows();
  expect(rows.length).toBeGreaterThan(5);
  expect(benchmarks.rows.map((row) => [row.benchmark, row.result])).toEqual(rows);
});

test('every headline number appears in the row it cites', () => {
  for (const headline of benchmarks.headline) {
    const row = benchmarks.rows.find((candidate) => candidate.id === headline.rowId);
    expect(row?.result).toContain(headline.value);
  }
});

test('rehypeWholeWords keeps short words whole in inline code only', () => {
  const code = (value: string) => ({ type: 'element', tagName: 'code', children: [{ type: 'text', value }] });
  const inline = code('push --limit https://example.com/a/long/address');
  const block = { type: 'element', tagName: 'pre', children: [code('push --limit')] };
  rehypeWholeWords()({ type: 'root', children: [inline, block] });
  expect(inline.children.map((child) => ('tagName' in child ? child.tagName : child.value))).toEqual([
    'span', ' ', 'span', ' ', 'https://example.com/a/long/address',
  ]);
  expect(block.children[0]?.children).toHaveLength(1);
});

test('the 404 page is its own page, not the home', () => {
  const source = readFileSync(join(import.meta.dir, '../src/content/docs/404.mdx'), 'utf8');
  expect(source).toContain('title: Page not found');
  expect(source).not.toMatch(/^hero:/m);
});
