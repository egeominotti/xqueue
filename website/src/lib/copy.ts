/** What the page needs from the browser to copy a command. */
export interface CopyEnv {
  /** Write text to the clipboard. Rejects when access is denied or unavailable. */
  write(text: string): Promise<void>;
  /** Select the node's text, so the reader can copy it by hand. */
  select(target: Node): void;
}

/**
 * Copy `text` to the clipboard. Reports `copied` only when the clipboard accepted it;
 * otherwise selects `target` and reports `selected`.
 */
export async function copyCommand(text: string, target: Node, env: CopyEnv): Promise<'copied' | 'selected'> {
  try {
    await env.write(text);
    return 'copied';
  } catch {
    env.select(target);
    return 'selected';
  }
}
