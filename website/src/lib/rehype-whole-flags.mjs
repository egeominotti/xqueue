/**
 * Keep words such as `--limit` or `x86-64` whole inside inline code. Browsers may break a
 * line after a hyphen; each short hyphenated word is wrapped in a span that does not wrap.
 * The text itself is unchanged, so copy and search still work.
 */
const MAX_WORD = 26;

export function rehypeWholeFlags() {
  return (tree) => visit(tree, false);
}

function visit(node, inPre) {
  if (node.tagName === 'code' && !inPre) {
    node.children = node.children.flatMap((child) => (child.type === 'text' ? split(child.value) : [child]));
    return;
  }
  for (const child of node.children ?? []) visit(child, inPre || node.tagName === 'pre');
}

function split(value) {
  return value
    .split(/(\s+)/)
    .filter((word) => word !== '')
    .map((word) =>
      word.includes('-') && word.length <= MAX_WORD
        ? {
            type: 'element',
            tagName: 'span',
            properties: { className: ['whole'] },
            children: [{ type: 'text', value: word }],
          }
        : { type: 'text', value: word },
    );
}
