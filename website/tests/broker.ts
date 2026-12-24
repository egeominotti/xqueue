/** Test helpers: run documentation samples against a real xqueue broker. */
import { type ChildProcess, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { basename, delimiter, join, resolve } from 'node:path';

const WEBSITE = resolve(import.meta.dir, '..');
const TARGET = resolve(WEBSITE, '../target');

function binary(name: string, override: string | undefined): string {
  const candidates = [override, join(TARGET, 'release', name), join(TARGET, 'debug', name)];
  const found = candidates.find((path) => path && existsSync(path));
  if (!found) throw new Error(`${name} not found. Run: cargo build --bin xqueue --bin xqueue-mcp`);
  return found;
}

export const XQUEUE = binary('xqueue', process.env.XQUEUE_BIN);
export const XQUEUE_MCP = binary('xqueue-mcp', process.env.XQUEUE_MCP_BIN);

/** Ports and working directory a sample runs with. */
export interface Target {
  tcpPort: number;
  httpPort: number;
  dir: string;
}

export interface Broker extends Target {
  stop(): Promise<void>;
}

export interface Result {
  code: number;
  stdout: string;
  stderr: string;
}

async function freePort(): Promise<number> {
  return new Promise((done, fail) => {
    const server = createServer();
    server.on('error', fail);
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      const port = typeof address === 'object' && address ? address.port : 0;
      server.close(() => done(port));
    });
  });
}

/** Free ports and a temporary directory, for samples that start their own broker. */
export async function freeTarget(): Promise<Target> {
  const dir = mkdtempSync(join(tmpdir(), 'xqueue-docs-'));
  mkdirSync(join(dir, 'bin'));
  symlinkSync(XQUEUE, join(dir, 'bin', 'xqueue'));
  symlinkSync(XQUEUE_MCP, join(dir, 'bin', 'xqueue-mcp'));
  return { tcpPort: await freePort(), httpPort: await freePort(), dir };
}

/** Environment without any xqueue settings leaking in from the developer's shell. */
function environment(target: Target, extra: Record<string, string> = {}): Record<string, string> {
  const inherited = Object.entries(process.env).filter(
    ([key, value]) =>
      value !== undefined && !/^(XQUEUE_|TCP_|HTTP_|TLS_|S3_|AUTH_TOKENS|DATA_PATH|HOST$|RATE_LIMIT_|CORS_)/.test(key),
  ) as [string, string][];
  return {
    ...Object.fromEntries(inherited),
    PATH: `${join(target.dir, 'bin')}${delimiter}${process.env.PATH ?? ''}`,
    XQUEUE_TCP_PORT: String(target.tcpPort),
    XQUEUE_HTTP_PORT: String(target.httpPort),
    ...extra,
  };
}

async function stopProcess(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  const exited = new Promise<void>((done) => child.once('exit', () => done()));
  child.kill('SIGTERM');
  const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
  await exited;
  clearTimeout(timer);
}

/** Start a broker on free ports. Uses memory storage unless `env` says otherwise. */
export async function startBroker(env: Record<string, string> = {}): Promise<Broker> {
  const target = await freeTarget();
  const child = spawn(XQUEUE, ['start'], {
    cwd: target.dir,
    env: environment(target, { XQUEUE_HOST: '127.0.0.1', XQUEUE_STORAGE_DRIVER: 'memory', ...env }),
    stdio: 'ignore',
  });
  const stop = async () => {
    await stopProcess(child);
    rmSync(target.dir, { recursive: true, force: true });
  };
  const deadline = Date.now() + 10_000;
  while (Date.now() < deadline && child.exitCode === null) {
    const healthy = await fetch(`http://127.0.0.1:${target.httpPort}/health`).then((r) => r.ok, () => false);
    if (healthy) return { ...target, stop };
    await Bun.sleep(50);
  }
  await stop();
  throw new Error(`Broker did not become healthy on port ${target.httpPort}`);
}

/**
 * Run a sample from examples/ (`.ts` or `.sh`). Samples show the default ports; the copy
 * that runs has 6789 and 6790 replaced by the target's ports.
 */
export async function runExample(file: string, target: Target, timeoutMs = 20_000): Promise<Result> {
  const scratch = join(WEBSITE, '.examples-tmp', String(target.tcpPort));
  mkdirSync(scratch, { recursive: true });
  const copy = join(scratch, basename(file));
  const source = readFileSync(join(WEBSITE, 'examples', file), 'utf8');
  writeFileSync(copy, source.replace(/\b6789\b/g, String(target.tcpPort)).replace(/\b6790\b/g, String(target.httpPort)));
  const command = file.endsWith('.sh') ? ['sh', '-eu', copy] : [process.execPath, copy];
  try {
    const child = Bun.spawn(command, {
      cwd: target.dir,
      env: environment(target),
      stdout: 'pipe',
      stderr: 'pipe',
      timeout: timeoutMs,
    });
    const [stdout, stderr, code] = await Promise.all([
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
      child.exited,
    ]);
    return { code, stdout, stderr };
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}
