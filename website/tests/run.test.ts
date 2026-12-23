import { afterAll, beforeAll, expect, test } from 'bun:test';
import { spawnSync } from 'node:child_process';
import { readFileSync, rmSync, writeFileSync } from 'node:fs';
import { connect } from 'node:net';
import { join, resolve } from 'node:path';
import { type Broker, type Target, XQUEUE, freeTarget, runExample, startBroker } from './broker';

const WEBSITE = resolve(import.meta.dir, '..');

/** True when something still accepts connections on the port. */
function listening(port: number): Promise<boolean> {
  return new Promise((done) => {
    const socket = connect({ host: '127.0.0.1', port });
    socket.once('connect', () => {
      socket.destroy();
      done(true);
    });
    socket.once('error', () => done(false));
  });
}

/** Stop whatever still listens on the target's ports. Returns those ports. */
async function stopLeftovers(target: Target): Promise<number[]> {
  const left = [];
  for (const port of [target.tcpPort, target.httpPort]) {
    if (await listening(port)) {
      left.push(port);
      spawnSync('sh', ['-c', `kill $(lsof -ti tcp:${port} -sTCP:LISTEN) 2>/dev/null`]);
    }
  }
  return left;
}

/** Targets for samples that start their own broker. afterAll cleans them even after a timeout. */
const owned: Target[] = [];
async function ownTarget(): Promise<Target> {
  const target = await freeTarget();
  owned.push(target);
  return target;
}

let broker: Broker;
beforeAll(async () => {
  broker = await startBroker();
});
afterAll(async () => {
  await broker?.stop();
  for (const target of owned) {
    await stopLeftovers(target);
    rmSync(target.dir, { recursive: true, force: true });
  }
});

test('a job pushed to SQLite survives a broker restart', async () => {
  const target = await ownTarget();
  const result = await runExample('storage.sh', target);
  expect(result.stdout).toContain('waiting after restart: 1');
  expect(result.code).toBe(0);
  expect(await stopLeftovers(target)).toEqual([]);
}, 30_000);

test('storage.sh stops its broker when it is interrupted', async () => {
  const target = await ownTarget();
  const copy = join(target.dir, 'storage.sh');
  const source = readFileSync(join(WEBSITE, 'examples', 'storage.sh'), 'utf8');
  writeFileSync(copy, source);
  const child = Bun.spawn(['sh', '-eu', copy], {
    cwd: target.dir,
    env: {
      HOME: process.env.HOME ?? target.dir,
      PATH: `${join(target.dir, 'bin')}:${process.env.PATH ?? ''}`,
      XQUEUE_TCP_PORT: String(target.tcpPort),
      XQUEUE_HTTP_PORT: String(target.httpPort),
    },
    stdout: 'ignore',
    stderr: 'ignore',
  });
  const deadline = Date.now() + 10_000;
  let started = false;
  while (Date.now() < deadline && !started) {
    started = await listening(target.httpPort);
    if (!started) await Bun.sleep(20);
  }
  child.kill('SIGTERM');
  const code = await child.exited;
  expect(started).toBe(true);
  expect(code).not.toBe(0);
  expect(await stopLeftovers(target)).toEqual([]);
}, 30_000);

test('a protected broker rejects a missing token and accepts a valid one', async () => {
  const target = await ownTarget();
  const result = await runExample('configuration.sh', target);
  expect(result.stdout).toContain('without token: 401');
  expect(result.stdout).toContain('with token: 200');
  expect(result.code).toBe(0);
  expect(await stopLeftovers(target)).toEqual([]);
}, 30_000);

test('cli.sh pushes, inspects, pauses, resumes, and completes a job', async () => {
  const result = await runExample('cli.sh', broker);
  expect(result.stderr).toBe('');
  expect(result.stdout).toContain('"state": "completed"');
  expect(result.code).toBe(0);
});

/** Each `xqueue <command>` named in the first column of the CLI page's tables. */
function documentedCommands(): string[] {
  const page = readFileSync(join(WEBSITE, 'src/content/docs/cli.mdx'), 'utf8');
  const commands = [...page.matchAll(/^\| `xqueue ([a-z-]+)[^`]*` \|/gm)].map((match) => match[1]);
  return [...new Set(commands)];
}

function helpFor(command: string) {
  return spawnSync(XQUEUE, [command, '--help'], { encoding: 'utf8' });
}

test('every documented CLI command exists', () => {
  const commands = documentedCommands();
  expect(commands.length).toBeGreaterThan(15);
  for (const command of commands) {
    const help = helpFor(command);
    expect({ command, code: help.status }).toEqual({ command, code: 0 });
  }
});

test('the CLI page documents every command the binary has', () => {
  const help = spawnSync(XQUEUE, ['--help'], { encoding: 'utf8' }).stdout;
  const section = help.slice(help.indexOf('Commands:'), help.indexOf('Options:'));
  const actual = [...section.matchAll(/^ {2}([a-z-]+)/gm)].map((match) => match[1]).filter((c) => c !== 'help');
  expect(documentedCommands().sort()).toEqual(actual.sort());
});
