import { afterAll, beforeAll, expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { dirname, delimiter, join } from 'node:path';
import { parseVersion } from '../src/lib/version';
import { type Broker, runExample, startBroker, XQUEUE_MCP } from './broker';

const WEBSITE = join(import.meta.dir, '..');
const read = (path: string) => readFileSync(join(WEBSITE, path), 'utf8');

let broker: Broker;
beforeAll(async () => {
  broker = await startBroker();
});
afterAll(() => broker?.stop());

test('ping-frame.ts speaks the wire protocol without the SDK', async () => {
  const result = await runExample('ping-frame.ts', broker);
  expect(result.stderr).toBe('');
  expect(result.stdout.trim()).toBe('pong');
  expect(result.code).toBe(0);
});

interface McpServer {
  command: string;
  args?: string[];
  env?: Record<string, string>;
}

/** Start xqueue-mcp exactly as mcp-config.json says, send JSON-RPC lines, return the replies. */
async function mcp(messages: object[], extraEnv: Record<string, string> = {}): Promise<any[]> {
  const server: McpServer = JSON.parse(read('examples/mcp-config.json')).mcpServers.xqueue;
  const configured = Object.fromEntries(
    Object.entries(server.env ?? {}).map(([key, value]) => [key, value.replace(/\b6789\b/, String(broker.tcpPort))]),
  );
  const inherited = Object.entries(process.env).filter(
    ([key, value]) => value !== undefined && !/^(XQUEUE_|TCP_|AUTH_TOKENS)/.test(key),
  ) as [string, string][];
  const child = Bun.spawn([server.command, ...(server.args ?? [])], {
    env: {
      ...Object.fromEntries(inherited),
      PATH: `${dirname(XQUEUE_MCP)}${delimiter}${process.env.PATH ?? ''}`,
      ...configured,
      ...extraEnv,
    },
    stdin: 'pipe',
    stdout: 'pipe',
    stderr: 'pipe',
    timeout: 15_000,
  });
  child.stdin.write(messages.map((message) => `${JSON.stringify(message)}\n`).join(''));
  await child.stdin.end();
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  expect(stderr).toBe('');
  expect(code).toBe(0);
  return stdout.trim().split('\n').map((line) => JSON.parse(line));
}

const initialize = {
  jsonrpc: '2.0',
  id: 1,
  method: 'initialize',
  params: { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 'docs-test', version: '1' } },
};
const initialized = { jsonrpc: '2.0', method: 'notifications/initialized' };

test('the documented MCP command starts a server that lists its tools', async () => {
  const replies = await mcp([initialize, initialized, { jsonrpc: '2.0', id: 2, method: 'tools/list' }]);
  expect(replies[0].result.serverInfo.name).toBe('xqueue-mcp');
  const tools: { name: string }[] = replies[1].result.tools;
  expect(tools.length).toBeGreaterThan(0);
  expect(read('src/content/docs/mcp.mdx')).toContain(`${tools.length} tools`);
});

test('the confirmation guard refuses a destructive call until confirm repeats the target', async () => {
  const drain = (args: object, id: number) => ({
    jsonrpc: '2.0',
    id,
    method: 'tools/call',
    params: { name: 'xqueue_drain_queue', arguments: { queue: 'emails', ...args } },
  });
  const [, refused, accepted] = await mcp([initialize, drain({}, 2), drain({ confirm: 'emails' }, 3)], {
    XQUEUE_MCP_CONFIRM: 'destructive',
  });
  expect(refused.result.isError).toBe(true);
  expect(refused.result.structuredContent.confirmationRequired).toBe(true);
  expect(accepted.result.isError).toBe(false);
});

test('SDK install samples pin the released version and real repository paths', () => {
  const version = parseVersion(readFileSync(join(WEBSITE, '../Cargo.toml'), 'utf8'));
  const typescript = read('examples/sdks-typescript.sh');
  expect(typescript).toContain(`--branch v${version} `);
  expect(typescript).toContain('npm install ../xqueue/sdk/typescript');
  expect(JSON.parse(read('../sdk/typescript/package.json')).name).toBe('xqueue-client');
  const rust = read('examples/sdks-rust.toml');
  expect(rust).toContain('path = "../xqueue/crates/xqueue-client"');
  expect(existsSync(join(WEBSITE, '../crates/xqueue-client/Cargo.toml'))).toBe(true);
});
