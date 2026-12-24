const BASE = (import.meta.env.BASE_URL || '/').replace(/\/$/, '');

/** Prefix an internal root-relative path with Astro's configured `base`. */
export function withBase(path: string): string {
  if (!BASE || !path.startsWith('/') || path.startsWith('//')) return path;
  if (path === BASE || path.startsWith(`${BASE}/`)) return path;
  return `${BASE}${path}`;
}
