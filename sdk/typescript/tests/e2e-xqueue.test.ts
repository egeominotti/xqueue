import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { type ChildProcess, spawn } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  AuthError,
  BrokerAdmin,
  ConnectionPool,
  FlowProducer,
  Queue,
  QueueEvents,
  RelayClient,
  UnrecoverableError,
  Worker,
  XQueue,
} from '../src/index.js';

const RELEASE_BIN = resolve(import.meta.dir, '../../../target/release/xqueue');
const DEBUG_BIN = resolve(import.meta.dir, '../../../target/debug/xqueue');
const XQUEUE_BIN = process.env.XQUEUE_BIN || (existsSync(RELEASE_BIN) ? RELEASE_BIN : DEBUG_BIN);

async function freePort(): Promise<number> {
  return await new Promise((resolvePort, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close(() => resolvePort(port));
    });
  });
}

async function waitForServer(port: number, token?: string): Promise<void> {
  const admin = new BrokerAdmin({ host: '127.0.0.1', port, token });
  const deadline = performance.now() + 10_000;
  try {
    while (performance.now() < deadline) {
      if (await admin.ping()) return;
      await Bun.sleep(50);
    }
    throw new Error(`xqueue server on port ${port} did not become ready`);
  } finally {
    admin.close();
  }
}

function startXQueue(tcpPort: number, httpPort: number, dataDir: string, authToken?: string): ChildProcess {
  const env: Record<string, string> = {
    ...(process.env as Record<string, string>),
    TCP_PORT: String(tcpPort),
    HTTP_PORT: String(httpPort),
    DATA_PATH: join(dataDir, 'xqueue.db'),
    HOST: '127.0.0.1',
  };
  if (authToken) env.AUTH_TOKENS = authToken;
  else delete env.AUTH_TOKENS;
  return spawn(XQUEUE_BIN, ['start'], { env, stdio: 'ignore' });
}

async function stopProcess(proc: ChildProcess | undefined): Promise<void> {
  if (!proc || proc.exitCode !== null) return;
  proc.kill('SIGTERM');
  await new Promise<void>((res) => {
    const timer = setTimeout(() => {
      try {
        proc.kill('SIGKILL');
      } catch {}
      res();
    }, 3000);
    proc.once('exit', () => {
      clearTimeout(timer);
      res();
    });
  });
}

describe('xqueue-client E2E against real xqueue binary', () => {
  let tcpPort = 0;
  let httpPort = 0;
  let tmpDir = '';
  let serverProc: ChildProcess | undefined;
  let conn: { host: string; port: number };

  beforeAll(async () => {
    tmpDir = mkdtempSync(join(tmpdir(), 'xqueue-ts-e2e-'));
    tcpPort = await freePort();
    httpPort = await freePort();
    conn = { host: '127.0.0.1', port: tcpPort };
    serverProc = startXQueue(tcpPort, httpPort, tmpDir);
    await waitForServer(tcpPort);
  });

  afterAll(async () => {
    await stopProcess(serverProc);
    if (tmpDir) rmSync(tmpDir, { recursive: true, force: true });
  });

  test('Hello v3, Queue CRUD, int64 float64 guard, customId idempotency, and BrokerAdmin', async () => {
    const admin = new BrokerAdmin(conn);
    const queue = new Queue('e2e-basic', { connection: conn });
    try {
      const hello = await admin.hello();
      expect(hello.protocolVersion).toBe(3);
      expect(hello.capabilities).toContain('separate-job-name');

      const added = await queue.add(
        'send-email',
        { name: 'user-field', epochMs: 9_999_999_999_999, emoji: '🚀' },
        { jobId: 'idem-1' }
      );
      const dup = await queue.add('send-email', { name: 'changed' }, { jobId: 'idem-1' });
      expect(dup.id).toBe(added.id);

      const fetched = await queue.getJob(added.id);
      expect(fetched?.name).toBe('send-email');
      expect(fetched?.data).toEqual({
        name: 'user-field',
        epochMs: 9_999_999_999_999,
        emoji: '🚀',
      });
      expect(await queue.getJob('missing-job-id')).toBeNull();
      expect(await admin.getJobByCustomId('missing-custom')).toBeNull();

      const bulk = await queue.addBulk([
        { name: 'b1', data: 42, opts: { jobId: 'bulk-c1' } },
        { name: 'b2', data: { k: 'v' }, opts: { jobId: 'bulk-c2' } },
      ]);
      expect(bulk.length).toBe(2);
      const byCustom = await admin.getJobByCustomId('bulk-c1');
      expect(byCustom?.id).toBe(bulk[0].id);

      const stats = await admin.getStats();
      expect(stats.waiting).toBeGreaterThanOrEqual(3);
      expect(await admin.listQueues()).toContain('e2e-basic');
    } finally {
      queue.close();
      admin.close();
    }
  });

  test('Worker processing, processedBy, streaming, UnrecoverableError, KeepJobs, and custom backoffStrategy', async () => {
    const queue = new Queue('e2e-worker', { connection: conn });
    const job = await queue.add('stream-task', { prompt: 'hi' });
    const poison = await queue.add('poison', {}, { attempts: 5 });

    let completedCount = 0;
    const worker = new Worker(
      'e2e-worker',
      async (j) => {
        if (j.name === 'poison') throw new UnrecoverableError('stop now');
        await j.updateProgress(50);
        await j.log('halfway');
        await j.stream('Hel', { event: 'token' });
        await j.stream('lo', { event: 'token' });
        return { by: j.processedBy };
      },
      { connection: conn, name: 'worker-e2e-1', pollTimeout: 200 }
    );
    worker.on('error', () => {});
    worker.on('completed', () => {
      completedCount++;
    });

    try {
      const result = (await queue.waitForJob(job.id, 10_000)) as { by: string };
      expect(result).toEqual({ by: 'worker-e2e-1' });
      expect(completedCount).toBe(1);

      const doneJob = await queue.getJob(job.id);
      expect(doneJob?.processedBy).toBe('worker-e2e-1');
      expect(doneJob?.returnvalue).toEqual({ by: 'worker-e2e-1' });

      const snap = await queue.getJobStream(job.id, { afterSeq: 0 });
      expect(snap.closed).toBe(true);
      expect(snap.chunks.map((c) => c.data)).toEqual(['Hel', 'lo']);

      const streamed: unknown[] = [];
      for await (const ev of queue.streamJob(job.id, { afterSeq: 0 })) {
        streamed.push(ev.type === 'chunk' ? ev.data : ev.state);
      }
      expect(streamed).toEqual(['Hel', 'lo', 'completed']);

      // Wait for poison job to hit DLQ
      const deadline = performance.now() + 5_000;
      while (performance.now() < deadline && (await queue.getDlq()).length === 0) {
        await Bun.sleep(50);
      }
      expect((await queue.getDlq()).length).toBe(1);
      expect(await queue.getJobState(poison.id)).toBe('failed');
    } finally {
      await worker.close();
      queue.close();
    }
  });

  test('FlowProducer atomic PUSHF executes child before parent and exposes childrenValues', async () => {
    const flow = new FlowProducer({ connection: conn });
    const queue = new Queue('e2e-flow', { connection: conn });
    const order: string[] = [];
    const worker = new Worker(
      'e2e-flow',
      async (j) => {
        order.push(j.name ?? '');
        if (j.name === 'parent') {
          const children = await j.getChildrenValues();
          return { children: Object.values(children) };
        }
        return 'child-val';
      },
      { connection: conn, pollTimeout: 200 }
    );
    worker.on('error', () => {});
    try {
      const tree = await flow.add({
        name: 'parent',
        queueName: 'e2e-flow',
        data: { role: 'p' },
        opts: { jobId: 'e2e-p1' },
        children: [{ name: 'child', queueName: 'e2e-flow', data: { role: 'c' }, opts: { jobId: 'e2e-c1' } }],
      });
      const res = await queue.waitForJob(tree.job.id, 10_000);
      expect(order).toEqual(['child', 'parent']);
      expect(res).toEqual({ children: ['child-val'] });
    } finally {
      await worker.close();
      flow.close();
      queue.close();
    }
  });

  test('QueueEvents receives live waiting, active, and completed events over SubscribeEvents', async () => {
    const queue = new Queue('e2e-events', { connection: conn });
    const events = new QueueEvents('e2e-events', { connection: conn });
    const seen: string[] = [];
    events.on('waiting', ({ jobId }) => seen.push(`waiting:${jobId}`));
    events.on('active', ({ jobId }) => seen.push(`active:${jobId}`));
    events.on('completed', ({ jobId }) => seen.push(`completed:${jobId}`));
    await events.waitUntilReady();

    const worker = new Worker('e2e-events', async () => 'evt-ok', {
      connection: conn,
      pollTimeout: 200,
    });
    worker.on('error', () => {});
    try {
      const job = await queue.add('ev-job', { ok: true });
      await queue.waitForJob(job.id, 10_000);
      const deadline = performance.now() + 5_000;
      while (performance.now() < deadline && !seen.includes(`completed:${job.id}`)) {
        await Bun.sleep(25);
      }
      expect(seen).toContain(`waiting:${job.id}`);
      expect(seen).toContain(`active:${job.id}`);
      expect(seen).toContain(`completed:${job.id}`);
    } finally {
      events.close();
      await worker.close();
      queue.close();
    }
  });

  test('RelayClient live pub/sub, wildcards, retained messages, and inspection RPCs', async () => {
    const pub = new RelayClient({ connection: conn, namespace: 'e2e-ns', name: 'pub' });
    const subClient = new RelayClient({ connection: conn, namespace: 'e2e-ns', name: 'sub' });
    try {
      await Promise.all([pub.waitUntilReady(), subClient.waitUntilReady()]);

      // Publish retained message first
      await pub.publish('orders.status', { state: 'ready' }, { retain: 60_000 });

      const received: Array<{ topic: string; data: unknown; retained: boolean }> = [];
      const subExact = await subClient.subscribe('orders.status', (msg) => {
        received.push({ topic: msg.topic, data: msg.data, retained: msg.retained });
      });
      expect(received).toEqual([{ topic: 'orders.status', data: { state: 'ready' }, retained: true }]);

      const wildReceived: string[] = [];
      const subWild = await subClient.subscribe('orders.*', (msg) => {
        wildReceived.push(`${msg.topic}:${JSON.stringify(msg.data)}`);
      });

      const pubRes = await pub.publish('orders.created', { id: 7 });
      expect(pubRes.endpoints).toBeGreaterThanOrEqual(1);

      const deadline = performance.now() + 5_000;
      while (performance.now() < deadline && wildReceived.length === 0) {
        await Bun.sleep(25);
      }
      expect(wildReceived).toEqual(['orders.created:{"id":7}']);

      const counts = await pub.getCounts();
      expect(counts.nodes).toBeGreaterThanOrEqual(2);
      expect(counts.retained).toBeGreaterThanOrEqual(1);
      expect(await pub.getNamespaces()).toContain('e2e-ns');

      expect(await pub.deleteRetained('orders.status')).toBe(true);
      await subExact.unsubscribe();
      await subWild.unsubscribe();
    } finally {
      await Promise.all([pub.close(), subClient.close()]);
    }
  });

  test('XQueue Simple Mode + ConnectionPool + Auth handshake', async () => {
    const app = new XQueue<{ n: number }, number>('e2e-simple', {
      connection: conn,
      pollTimeout: 200,
      processor: async (j) => j.data.n * 3,
    });
    const pool = new ConnectionPool(2, conn);
    try {
      app.use(async (job, next) => (await next()) + 1);
      const job = await app.add('triple-plus-one', { n: 10 });
      const res = await app.queue.waitForJob(job.id, 10_000);
      expect(res).toBe(31);
      expect(await pool.ping()).toBe(true);
    } finally {
      pool.close();
      await app.close();
    }

    // Separate token-authenticated server
    const authDir = mkdtempSync(join(tmpdir(), 'xqueue-ts-auth-'));
    const authTcp = await freePort();
    const authHttp = await freePort();
    const authProc = startXQueue(authTcp, authHttp, authDir, 'secret-e2e-token');
    try {
      await waitForServer(authTcp, 'secret-e2e-token');
      const good = new BrokerAdmin({ host: '127.0.0.1', port: authTcp, token: 'secret-e2e-token' });
      const bad = new BrokerAdmin({ host: '127.0.0.1', port: authTcp, token: 'wrong-token' });
      try {
        expect(await good.ping()).toBe(true);
        await expect(bad.connect()).rejects.toBeInstanceOf(AuthError);
      } finally {
        good.close();
        bad.close();
      }
    } finally {
      await stopProcess(authProc);
      rmSync(authDir, { recursive: true, force: true });
    }
  });

  test('KeepJobs, custom backoffStrategy (-1 / +delay), capability tags, and lockRenewalFailed', async () => {
    // KeepJobs removeOnComplete: 0 removes immediately
    const qKeep = new Queue('e2e-keep', { connection: conn });
    const j0 = await qKeep.add('ephemeral', { v: 1 }, { removeOnComplete: 0 });
    let keepDone = 0;
    const wKeep = new Worker('e2e-keep', async () => 'gone', { connection: conn, pollTimeout: 150 });
    wKeep.on('completed', () => keepDone++);
    try {
      const dl = performance.now() + 5_000;
      while (performance.now() < dl && keepDone === 0) await Bun.sleep(25);
      expect(await qKeep.getJobState(j0.id)).toBe('unknown');
    } finally {
      await wKeep.close();
      qKeep.close();
    }

    // Custom backoffStrategy returning -1 aborts retries immediately
    const qBackoff = new Queue('e2e-backoff', { connection: conn });
    const jAbort = await qBackoff.add(
      'abort-me',
      {},
      { attempts: 5, backoff: { type: 'custom-abort' } }
    );
    const wBackoff = new Worker(
      'e2e-backoff',
      async () => {
        throw new Error('fail-once');
      },
      {
        connection: conn,
        pollTimeout: 150,
        settings: { backoffStrategy: () => -1 },
      }
    );
    wBackoff.on('error', () => {});
    try {
      const dl = performance.now() + 5_000;
      while (performance.now() < dl && (await qBackoff.getJobState(jAbort.id)) !== 'failed') {
        await Bun.sleep(25);
      }
      expect((await qBackoff.getJob(jAbort.id))?.attempts).toBe(1);
    } finally {
      await wBackoff.close();
      qBackoff.close();
    }

    // Capability tags routing
    const qTags = new Queue('e2e-tags', { connection: conn });
    const jGpu = await qTags.add('gpu', { x: 1 }, { tags: ['gpu:h100', 'region:eu'] });
    const jCpu = await qTags.add('cpu', { x: 2 }, { tags: ['cpu:arm'] });
    const wTags = new Worker('e2e-tags', async () => 'gpu-ok', {
      connection: conn,
      pollTimeout: 150,
      tags: ['gpu:h100'],
    });
    try {
      expect(await qTags.waitForJob(jGpu.id, 5_000)).toBe('gpu-ok');
      expect(await qTags.getJobState(jCpu.id)).toBe('waiting');
    } finally {
      await wTags.close();
      qTags.close();
    }

    // lockRenewalFailed fires once per lost delivery
    const qLock = new Queue('e2e-lock', { connection: conn });
    const jLock = await qLock.add('slow-task', { n: 1 });
    let release!: () => void;
    const held = new Promise<void>((r) => {
      release = r;
    });
    const staleEvents: string[][] = [];
    const wLock = new Worker(
      'e2e-lock',
      async () => {
        await held;
        return 'ok';
      },
      {
        connection: conn,
        concurrency: 1,
        pollTimeout: 150,
        lockDuration: 120,
        heartbeatInterval: 320,
      }
    );
    wLock.on('error', () => {});
    wLock.on('lockRenewalFailed', (ids) => staleEvents.push([...ids]));
    try {
      const dl = performance.now() + 8_000;
      while (performance.now() < dl && staleEvents.length === 0) await Bun.sleep(25);
      await Bun.sleep(450);
      expect(staleEvents.length).toBe(1);
      expect(staleEvents[0]).toContain(jLock.id);
    } finally {
      release();
      await wLock.close(true);
      qLock.close();
    }
  });
});
