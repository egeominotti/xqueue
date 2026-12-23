/**
 * Keep short words such as `--limit`, `default` or `524288` whole inside inline code, so a
 * line never breaks in the middle of one. Longer words, such as URLs, may still break.
 * The text itself is unchanged, so copy and search still work.
 */
const MAX_WORD = 26;

export function rehypeWholeWords() {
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
      word.trim() !== '' && word.length <= MAX_WORD
        ? {
            type: 'element',
            tagName: 'span',
            properties: { className: ['whole'] },
            children: [{ type: 'text', value: word }],
          }
        : { type: 'text', value: word },
    );
}
