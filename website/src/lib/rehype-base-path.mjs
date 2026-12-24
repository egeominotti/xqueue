/** Prefix root-relative links in Markdown/MDX when Astro builds under a subpath `base`. */
export function rehypeBasePath(base) {
  const prefix = (base || '').replace(/\/$/, '');
  if (!prefix || prefix === '/') return () => {};
  return (tree) => visit(tree, prefix);
}

function visit(node, prefix) {
  if (node.type === 'element' && node.tagName === 'a') {
    const href = node.properties?.href;
    if (
      typeof href === 'string' &&
      href.startsWith('/') &&
      !href.startsWith('//') &&
      href !== prefix &&
      !href.startsWith(`${prefix}/`)
    ) {
      node.properties.href = `${prefix}${href}`;
    }
  }
  for (const child of node.children ?? []) visit(child, prefix);
}
