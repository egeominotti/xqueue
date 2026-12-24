/**
 * Render public/og.png (1200x630) from an SVG with sharp. Run: bun scripts/og.ts
 *
 * The renderer cannot load web fonts (on macOS it ignores fontconfig and falls back to system
 * fonts), so text is drawn as glyph paths taken from the self-hosted Inter files with
 * fontkitten, which Astro already installs. No kerning; tracking follows the site headings.
 */
import { readFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { create } from 'fontkitten';
import sharp from 'sharp';

const WEBSITE = resolve(import.meta.dir, '..');
const inter = (weight: number) =>
  create(readFileSync(join(WEBSITE, `node_modules/@fontsource/inter/files/inter-latin-${weight}-normal.woff`)));

interface Run {
  text: string;
  x: number;
  y: number;
  size: number;
  weight: 400 | 600;
  fill: string;
  /** Letter spacing in em. */
  tracking?: number;
}

/** One SVG group with a path per glyph, baseline at `y`. */
function text({ text, x, y, size, weight, fill, tracking = 0 }: Run): string {
  const font = inter(weight);
  const scale = size / font.unitsPerEm;
  let advance = 0;
  const paths = font.glyphsForString(text).map((glyph) => {
    const path = `<path transform="translate(${advance.toFixed(1)} 0)" d="${glyph.path.toSVG()}"/>`;
    advance += glyph.advanceWidth + tracking * font.unitsPerEm;
    return path;
  });
  return `<g transform="translate(${x} ${y}) scale(${scale} ${-scale})" fill="${fill}">${paths.join('')}</g>`;
}

// The logo mark, without its outer <svg>, scaled from its 144-unit box.
const mark = readFileSync(join(WEBSITE, 'src/assets/mark-dark.svg'), 'utf8')
  .replace(/^[\s\S]*?<svg[^>]*>/, '')
  .replace(/<\/svg>\s*$/, '');

const heading = { size: 76, weight: 600, fill: '#FAFAFA', tracking: -0.032 } as const;
const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="630" viewBox="0 0 1200 630">
  <rect width="1200" height="630" fill="#09090B"/>
  <g transform="translate(152 152) scale(0.778)">${mark}</g>
  ${text({ text: 'xqueue', x: 232, y: 170, size: 52, weight: 600, fill: '#FAFAFA', tracking: -0.032 })}
  ${text({ text: 'Jobs, schedules, and', x: 96, y: 356, ...heading })}
  ${text({ text: 'pub/sub in one binary.', x: 96, y: 446, ...heading })}
  ${text({ text: 'A fast broker written in Rust. In memory, on SQLite, or on PostgreSQL.', x: 96, y: 526, size: 30, weight: 400, fill: '#A1A1AA' })}
</svg>`;

await sharp(Buffer.from(svg)).png({ compressionLevel: 9 }).toFile(join(WEBSITE, 'public/og.png'));
console.log('wrote public/og.png');
