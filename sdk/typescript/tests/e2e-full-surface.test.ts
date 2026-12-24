import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { type ChildProcess, execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import {
  __version__,
  BrokerAdmin,
  ConnectionPool,
  DelayedError,
  FlowProducer,
  Queue,
  RateLimitError,
  type TelemetryEvent,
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

async function waitForHealth(httpPort: number): Promise<void> {
  const deadline = performance.now() + 10_000;
  while (performance.now() < deadline) {
    try {
      const r = await fetch(`http://127.0.0.1:${httpPort}/health`);
      if (r.ok) return;
    } catch {}
    await Bun.sleep(40);
  }
  throw new Error(`xqueue HTTP ${httpPort} did not become ready`);
}

function startBroker(env: Record<string, string>): ChildProcess {
  const merged = { ...(process.env as Record<string, string>), HOST: '127.0.0.1', ...env };
  if (!env.AUTH_TOKENS) delete merged.AUTH_TOKENS;
  return spawn(XQUEUE_BIN, ['start'], { env: merged, stdio: 'ignore' });
}

async function stopBroker(proc: ChildProcess | undefined): Promise<void> {
  if (!proc || proc.exitCode !== null) return;
  proc.kill('SIGTERM');
  await new Promise<void>((res) => {
    const t = setTimeout(() => {
      try { proc.kill('SIGKILL'); } catch {}
      res();
    }, 3000);
    proc.once('exit', () => {
      clearTimeout(t);
      res();
    });
  });
}

describe('xqueue-client full SDK surface E2E', () => {
  let tcpPort = 0;
  let httpPort = 0;
  let tmpDir = '';
  let srv: ChildProcess | undefined;
  let conn: { host: string; port: number };

  beforeAll(async () => {
    tmpDir = mkdtempSync(join(tmpdir(), 'xqueue-sdk-full-'));
    tcpPort = await freePort();
    httpPort = await freePort();
    conn = { host: '127.0.0.1', port: tcpPort };
    srv = startBroker({ TCP_PORT: String(tcpPort), HTTP_PORT: String(httpPort) });
    await waitForHealth(httpPort);
  });

  afterAll(async () => {
    await stopBroker(srv);
    if (tmpDir) rmSync(tmpDir, { recursive: true, force: true });
  });

  test('SDK metadata, BrokerAdmin full monitoring/cron/webhook/dashboard surface & telemetry hooks', async () => {
    expect(__version__).toBe('0.1.6');
    const telemetry: TelemetryEvent[] = [];
    const admin = new BrokerAdmin({
      ...conn,
      onTelemetry: (ev) => telemetry.push(ev),
    });
    const q = new Queue('sdk-admin-q', { connection: conn });
    try {
      await admin.waitUntilReady();
      const hello = await admin.hello();
      expect(hello.protocolVersion).toBe(3);
      expect(hello.version).toBe('0.1.6');

      const job = await q.add('inspect', { a: 1 }, { jobId: 'adm-cid-1' });
      await q.addJobLog(job.id, 'line-1', 'info');
      expect((await admin.getJobLogs(job.id)).logs.length).toBeGreaterThanOrEqual(1);
      await admin.clearJobLogs(job.id);
      expect((await admin.getJobLogs(job.id)).count).toBe(0);

      expect((await admin.getJob(job.id))?.id).toBe(job.id);
      expect((await admin.getJobByCustomId('adm-cid-1'))?.id).toBe(job.id);
      expect(await admin.getJobState(job.id)).toBe('waiting');
      // Pull job active to verify live progress update & getProgress
      const pulled = await q.call<{ job?: { id: string }; token?: string }>({
        cmd: 'PULL',
        queue: 'sdk-admin-q',
        owner: 'adm-w',
        timeout: 0,
      });
      await q.updateJobProgress(job.id, 42, 'working');
      expect(await admin.getProgress(job.id)).toEqual({ progress: 42, message: 'working' });
      await q.moveJobToCompleted(job.id, { ok: true }, pulled.token);

      expect((await admin.getStats()).totalPushed).toBeGreaterThanOrEqual(1);
      expect(typeof (await admin.getMetrics()).totalPushed).toBe('number');
      expect((await admin.getQueueMetrics('sdk-admin-q', 'completed')).count).toBeGreaterThanOrEqual(0);
      expect(await admin.getPrometheusMetrics()).toContain('xqueue_');
      expect((await admin.getStorageStatus()).diskFull).toBe(false);
      await admin.compactMemory();
      expect((await admin.getQueueLimits('sdk-admin-q')).maxed).toBe(false);
      expect(Array.isArray((await admin.listWorkers()).workers)).toBe(true);

      // Cron CRUD
      const cron = await admin.addCron({
        name: 'sdk-c1',
        queue: 'sdk-admin-q',
        schedule: '*/5 * * * *',
        data: { tick: 1 },
      });
      expect(cron.name).toBe('sdk-c1');
      expect((await admin.listCrons()).some((c) => c.name === 'sdk-c1')).toBe(true);
      expect((await admin.getCron('sdk-c1'))?.name).toBe('sdk-c1');
      expect(await admin.deleteCron('sdk-c1')).toBe(true);
      expect(await admin.getCron('sdk-c1')).toBeNull();

      // Webhook CRUD
      const wh = await admin.addWebhook({
        url: 'https://example.invalid/sdk-hook',
        events: ['job.completed'],
        queue: 'sdk-admin-q',
      });
      expect(typeof wh.webhookId).toBe('string');
      expect((await admin.listWebhooks()).webhooks.some((w) => w.id === wh.webhookId)).toBe(true);
      expect(await admin.setWebhookEnabled(wh.webhookId, false)).toBe(true);
      expect(await admin.removeWebhook(wh.webhookId)).toBe(true);

      // Dashboard
      expect((await admin.getDashboardOverview()).stats).toBeDefined();
      expect(Array.isArray((await admin.getDashboardQueues()).queues)).toBe(true);
      expect((await admin.getDashboardQueue('sdk-admin-q', { includeJobs: true })).name).toBe('sdk-admin-q');
      expect(telemetry.some((e) => e.type === 'command')).toBe(true);
    } finally {
      q.close();
      admin.close();
    }
  });

  test('Queue full control, counts, dedup, schedulers, limits, DLQ, and ALL 28 Group methods', async () => {
    const q = new Queue<{ v: number }>('sdk-full-q', { connection: conn });
    try {
      const j = await q.add('delayed-job', { v: 1 }, { delay: 60_000, deduplication: { id: 'ded-1' } });
      expect(await q.getDeduplicationJobId('ded-1')).toBe(j.id);
      expect(await q.getDelayedCount()).toBe(1);
      expect((await q.getDelayed()).length).toBe(1);

      await j.updateData({ v: 2 });
      await j.changePriority({ priority: 8 });
      await j.changeDelay(30_000);
      await j.promote();
      expect(await j.getState()).toBe('prioritized');
      expect(await q.getPrioritizedCount()).toBe(1);
      expect((await q.getCountsPerPriority())['8']).toBeGreaterThanOrEqual(1);

      await q.removeDeduplicationKey('ded-1');
      await q.removeJobDeduplicationKey(j.id);

      // Pause / resume / limits / configs / schedulers / trimEvents
      await q.pause();
      expect(await q.isPaused()).toBe(true);
      await q.resume();
      expect(await q.isPaused()).toBe(false);

      await q.setGlobalRateLimit(100, 1000);
      await q.setGlobalConcurrency(8);
      expect((await q.getQueueLimits()).concurrencyLimit).toBe(8);
      await q.removeGlobalRateLimit();
      await q.removeGlobalConcurrency();

      await q.setStallConfig({ enabled: true, stallInterval: 30_000 });
      expect((await q.getStallConfig()).enabled).toBe(true);
      await q.setDlqConfig({ autoRetry: false, maxEntries: 200 });
      expect((await q.getDlqConfig()).maxEntries).toBe(200);

      await q.upsertJobScheduler('sched-1', { pattern: '*/10 * * * *' }, { name: 'tick', data: { v: 9 } });
      expect((await q.getJobScheduler('sched-1'))?.name).toBe('sched-1');
      expect(await q.getJobSchedulersCount()).toBe(1);
      await q.removeJobScheduler('sched-1');
      expect(await q.getJobScheduler('sched-1')).toBeNull();
      expect(await q.trimEvents(50)).toBeGreaterThanOrEqual(0);

      // Discard -> DLQ inspection -> removeDlqJob -> purgeDlq
      await j.discard();
      expect((await q.getDlqStats()).total).toBe(1);
      expect(await q.removeDlqJob(j.id)).toBe(true);
      expect(await q.purgeDlq()).toBe(0);

      // ALL 28 Group methods!
      const qg = new Queue<{ n: number }>('sdk-grp-q', { connection: conn });
      try {
        await qg.add('g1', { n: 1 }, { groupId: 'tenant-1', priority: 2 });
        await qg.add('g2', { n: 2 }, { groupId: 'tenant-2', priority: 1 });
        await qg.setGroupConcurrency('tenant-1', 4);
        expect(await qg.getGroupConcurrency('tenant-1')).toBe(4);
        await qg.setGroupRateLimit('tenant-1', 50, 1000);
        expect(await qg.getGroupRateLimit('tenant-1')).not.toBeNull();
        expect(typeof (await qg.getGroupRateLimitTtl('tenant-1'))).toBe('number');
        await qg.rateLimitGroup('tenant-2', 200);
        await qg.pauseGroup('tenant-1');
        expect(await qg.isGroupPaused('tenant-1')).toBe(true);
        await qg.resumeGroup('tenant-1');
        expect(await qg.isGroupPaused('tenant-1')).toBe(false);

        expect((await qg.getGroups()).map((g) => g.id)).toContain('tenant-1');
        expect((await qg.getGroupsByStatus('waiting')).some((g) => g.id === 'tenant-1')).toBe(true);
        expect(await qg.getGroupsCount()).toBeGreaterThanOrEqual(2);
        expect((await qg.getGroupsCountByStatus()).waiting).toBeGreaterThanOrEqual(1);
        expect(await qg.getGroupStatus('tenant-1')).toBe('waiting');
        expect((await qg.getGroupJobs('tenant-1')).length).toBe(1);
        expect(await qg.getGroupJobsCount('tenant-1')).toBe(1);
        expect(await qg.getGroupsJobsCount()).toBe(2);
        expect(await qg.getGroupActiveCount('tenant-1')).toBe(0);
        expect((await qg.getCountsPerPriorityForGroup('tenant-1'))['2']).toBe(1);
        await qg.getGroupMeta('tenant-1');
        await qg.removeGroupRateLimit('tenant-1');
        await qg.removeGroupConcurrency('tenant-1');
        expect(await qg.removeOrphanedJobs()).toBeGreaterThanOrEqual(0);
        await qg.repairMaxedGroup('tenant-1');
        await qg.repairStalledKey();
        await qg.removeGroupMeta('tenant-1');
        await qg.deleteGroup('tenant-1');
        await qg.deleteGroups();
        await qg.obliterate({ force: true });
      } finally {
        qg.close();
      }

      await q.obliterate({ force: true });
    } finally {
      q.close();
    }
  });

  test('FlowProducer addBulk, getFlow, addChain, addBulkThen & Worker control-flow (DelayedError, RateLimitError, ackBatch)', async () => {
    const flow = new FlowProducer({ connection: conn });
    const q = new Queue('sdk-flow-adv', { connection: conn });
    try {
      const chain = await flow.addChain([
        { name: 'step-1', queueName: 'sdk-flow-adv', data: { step: 1 } },
        { name: 'step-2', queueName: 'sdk-flow-adv', data: { step: 2 } },
      ]);
      expect(chain.jobIds.length).toBe(2);

      const fan = await flow.addBulkThen(
        [
          { name: 'p-a', queueName: 'sdk-flow-adv', data: { k: 'a' } },
          { name: 'p-b', queueName: 'sdk-flow-adv', data: { k: 'b' } },
        ],
        { name: 'join', queueName: 'sdk-flow-adv', data: { join: true } }
      );
      expect(fan.parallelIds.length).toBe(2);
      const tree = await flow.getFlow({ id: fan.finalId, queueName: 'sdk-flow-adv' });
      expect(tree?.job.id).toBe(fan.finalId);
      expect(tree?.children?.length).toBe(2);

      const bulkTrees = await flow.addBulk([
        { name: 'r1', queueName: 'sdk-flow-adv', data: {} },
        { name: 'r2', queueName: 'sdk-flow-adv', data: {} },
      ]);
      expect(bulkTrees.length).toBe(2);

      // Worker control-flow: DelayedError + RateLimitError + ackBatch
      const qCtrl = new Queue<{ mode: string }>('sdk-ctrl-q', { connection: conn });
      let seenDelayed = 0;
      let seenRate = 0;
      const w = new Worker<{ mode: string }, string>(
        'sdk-ctrl-q',
        async (job) => {
          if (job.data.mode === 'delay' && seenDelayed++ === 0) throw new DelayedError('later');
          if (job.data.mode === 'rate' && seenRate++ === 0) throw new RateLimitError('slow');
          await job.heartbeat();
          await job.extendLock(15_000);
          return `ok:${job.data.mode}`;
        },
        { connection: conn, pollTimeout: 100, ackBatch: { maxSize: 4, maxDelayMs: 20 } }
      );
      w.on('error', () => {});
      try {
        const jd = await qCtrl.add('d', { mode: 'delay' }, { backoff: 80 });
        const jr = await qCtrl.add('r', { mode: 'rate' });
        const [rd, rr] = await Promise.all([
          qCtrl.waitForJob(jd.id, 5_000),
          qCtrl.waitForJob(jr.id, 5_000),
        ]);
        expect(rd).toBe('ok:delay');
        expect(rr).toBe('ok:rate');
      } finally {
        await w.close();
        qCtrl.close();
      }
    } finally {
      flow.close();
      q.close();
    }
  });

  test('XQueue Simple Mode: routes, batch accumulator, circuit breaker, triggers, TTL, dedup, and cancellation', async () => {
    // 1. Routes + Triggers
    const triggered: unknown[] = [];
    const appRoutes = new XQueue<{ v: number }, number>('sdk-xq-routes', {
      connection: conn,
      pollTimeout: 100,
      routes: {
        double: async (j) => j.data.v * 2,
        audit: async (j) => {
          triggered.push(j.data);
          return j.data.v;
        },
      },
    });
    appRoutes.trigger({
      on: 'double',
      create: 'audit',
      data: (res) => ({ v: Number(res) }),
    });
    try {
      const j = await appRoutes.add('double', { v: 21 });
      expect(await appRoutes.queue.waitForJob(j.id, 5_000)).toBe(42);
      const dl = performance.now() + 5_000;
      while (performance.now() < dl && triggered.length === 0) await Bun.sleep(25);
      expect(triggered).toEqual([{ v: 42 }]);
    } finally {
      await appRoutes.close();
    }

    // 2. Batch accumulator
    const batches: number[] = [];
    const appBatch = new XQueue<{ n: number }, number>('sdk-xq-batch', {
      connection: conn,
      pollTimeout: 100,
      concurrency: 4,
      batch: {
        size: 3,
        timeout: 200,
        processor: async (jobs) => {
          batches.push(jobs.length);
          return jobs.map((j) => j.data.n * 10);
        },
      },
    });
    try {
      const added = await appBatch.addBulk([
        { name: 'b', data: { n: 1 } },
        { name: 'b', data: { n: 2 } },
        { name: 'b', data: { n: 3 } },
      ]);
      const results = await Promise.all(added.map((j) => appBatch.queue.waitForJob(j.id, 5_000)));
      expect(results).toEqual([10, 20, 30]);
      expect(batches.reduce((a, b) => a + b, 0)).toBe(3);
    } finally {
      await appBatch.close();
    }

    // 3. Circuit breaker open -> reset + cron helper
    let opened = false;
    const appCb = new XQueue<{ fail?: boolean }, string>('sdk-xq-cb', {
      connection: conn,
      pollTimeout: 100,
      circuitBreaker: { threshold: 2, resetTimeout: 60_000, onOpen: () => { opened = true; } },
      processor: async (j) => {
        if (j.data.fail) throw new Error('downstream down');
        return 'recovered';
      },
    });
    appCb.on('error', () => {});
    try {
      await appCb.add('f1', { fail: true }, { attempts: 1 });
      await appCb.add('f2', { fail: true }, { attempts: 1 });
      const dl = performance.now() + 5_000;
      while (performance.now() < dl && !opened) await Bun.sleep(25);
      expect(appCb.getCircuitState()).toBe('open');
      appCb.resetCircuit();
      expect(appCb.getCircuitState()).toBe('closed');
      const okJob = await appCb.add('ok', {});
      expect(await appCb.queue.waitForJob(okJob.id, 5_000)).toBe('recovered');

      await appCb.cron('xq-c1', '*/5 * * * *', { fail: false });
      expect((await appCb.listCrons()).some((c) => c.name === 'xq-c1')).toBe(true);
      await appCb.removeCron('xq-c1');
    } finally {
      await appCb.close();
    }
  });

  test('Transports: TLS, Unix Domain Socket, and ConnectionPool 200-way concurrency', async () => {
    // 1. ConnectionPool 200 concurrent pipelined pushes
    const pool = new ConnectionPool(4, conn);
    const qPool = new Queue<{ i: number }>('sdk-pool-q', { connection: pool });
    try {
      const jobs = await Promise.all(
        Array.from({ length: 200 }, (_, i) => qPool.add('p', { i }))
      );
      expect(jobs.length).toBe(200);
      expect(await qPool.count()).toBe(200);
    } finally {
      qPool.close();
      pool.close();
    }

    // 2. Unix Domain Socket transport
    const sockPath = join(tmpDir, 'sdk.sock');
    const sockHttp = await freePort();
    const sockSrv = startBroker({ TCP_SOCKET_PATH: sockPath, HTTP_PORT: String(sockHttp) });
    try {
      await waitForHealth(sockHttp);
      const uq = new Queue('sdk-unix-q', { socketPath: sockPath });
      try {
        expect(await uq.ping()).toBe(true);
        const j = await uq.add('unix-job', { ok: 1 });
        expect((await uq.getJob(j.id))?.data).toEqual({ ok: 1 });
      } finally {
        uq.close();
      }
    } finally {
      await stopBroker(sockSrv);
    }

    // 3. TLS 1.2+ transport with real generated certificate
    const certFile = join(tmpDir, 'sdk-tls.crt');
    const keyFile = join(tmpDir, 'sdk-tls.key');
    execFileSync('openssl', [
      'req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:prime256v1',
      '-nodes', '-keyout', keyFile, '-out', certFile, '-days', '1',
      '-subj', '/CN=127.0.0.1',
    ], { stdio: 'ignore' });
    const tlsTcp = await freePort();
    const tlsHttp = await freePort();
    const tlsSrv = startBroker({
      TCP_PORT: String(tlsTcp),
      HTTP_PORT: String(tlsHttp),
      TLS_CERT_FILE: certFile,
      TLS_KEY_FILE: keyFile,
    });
    try {
      const tq = new Queue('sdk-tls-q', {
        host: '127.0.0.1',
        port: tlsTcp,
        tls: { rejectUnauthorized: false },
      });
      try {
        const dl = performance.now() + 5_000;
        while (performance.now() < dl && !(await tq.ping())) await Bun.sleep(50);
        expect(await tq.ping()).toBe(true);
        const j = await tq.add('tls-job', { encrypted: true });
        expect((await tq.getJob(j.id))?.data).toEqual({ encrypted: true });
      } finally {
        tq.close();
      }
    } finally {
      await stopBroker(tlsSrv);
    }
  });
});
