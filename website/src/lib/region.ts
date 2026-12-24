/**
 * Extract the lines between `#region <name>` and `#endregion` comments, dedented.
 * Throws when the region is missing or empty, so a broken sample fails the build.
 */
export function region(source: string, name = 'docs'): string {
  const lines = source.split('\n');
  const start = lines.findIndex((line) => line.trim().replace(/^(\/\/|#)\s*/, '') === `#region ${name}`);
  const length = lines.slice(start + 1).findIndex((line) => /^\s*(\/\/|#)\s*#endregion/.test(line));
  const body = start < 0 || length < 0 ? [] : lines.slice(start + 1, start + 1 + length);
  const filled = body.filter((line) => line.trim() !== '');
  if (filled.length === 0) throw new Error(`Missing or empty region "${name}"`);
  const indent = Math.min(...filled.map((line) => line.length - line.trimStart().length));
  return body.map((line) => line.slice(indent)).join('\n').trim();
}
