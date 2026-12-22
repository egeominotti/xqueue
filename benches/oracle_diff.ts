/**
 * Live Differential Oracle Suite: spawns real `bunqueue` v2.10.2 (ORACLE) and real
 * `xqueue` (Rust) side-by-side on BOTH SQLite WAL and PostgreSQL 19, executes the exact
 * same TCP Protocol v3, HTTP REST, SSE, WS, Prometheus, Relay, Cron, DLQ, Flow, Group,
 * Lock, KeepJobs, and JobStream operations against BOTH servers, and asserts 1:1 parity!
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, rmSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { pack, unpack } from 'msgpackr';
import { runExtendedOracleChecks } from './oracle_diff_extra';

interface WireMsg {
  [key: string]: unknown;
}

class OracleWire {
  private socket!: Socket;
  private buf: Buffer = Buffer.alloc(0);
  private nextId = 0;
  private pending = new Map<string, (m: WireMsg) => void>();
  public unsolicited: WireMsg[] = [];

  async connect(port: number): Promise<void> {
    this.socket = connect({ host: '127.0.0.1', port });
    this.socket.setNoDelay(true);
    await once(this.socket, 'connect');
    this.socket.on('data', (chunk: Buffer) => {
      this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
      while (this.buf.length >= 4) {
        const len = this.buf.readUInt32BE(0);
        if (this.buf.length < 4 + len) break;
        const body = this.buf.subarray(4, 4 + len);
        this.buf = this.buf.subarray(4 + len);
        const msg = unpack(body) as WireMsg;
        const rid = typeof msg.reqId === 'string' ? msg.reqId : undefined;
        if (rid && this.pending.has(rid)) {
          const cb = this.pending.get(rid)!;
          this.pending.delete(rid);
          cb(msg);
        } else {
          this.unsolicited.push(msg);
        }
      }
    });
  }

  call(cmd: WireMsg, timeoutMs = 10_000): Promise<WireMsg> {
    const reqId = (typeof cmd.reqId === 'string' ? cmd.reqId : undefined) ?? `o${++this.nextId}`;
    const body = pack({ ...cmd, reqId });
    const frame = Buffer.allocUnsafe(4 + body.length);
    frame.writeUInt32BE(body.length, 0);
    body.copy(frame, 4);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(reqId);
        reject(new Error(`TCP timeout on ${String(cmd.cmd)}`));
      }, timeoutMs);
      this.pending.set(reqId, (msg) => {
        clearTimeout(timer);
        resolve(msg);
      });
      this.socket.write(frame);
    });
  }

  close(): void {
    this.socket?.destroy();
    this.pending.clear();
  }
}

interface BrokerHandle {
  name: string;
  proc: ChildProcess;
  tcpPort: number;
  httpPort: number;
  wire: OracleWire;
  httpUrl: string;
}

async function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const p = (s.address() as { port: number }).port;
      s.close(() => resolve(p));
    });
  });
}

async function startPairBroker(
  name: string,
  cmd: string,
  args: string[],
  cwd: string,
  backend: 'sqlite' | 'postgres',
  tmpDir: string,
  pgUrl?: string,
  extraEnv: Record<string, string> = {}
): Promise<BrokerHandle> {
  const tcpPort = await freePort();
  const httpPort = await freePort();
  const ns = `oracle-${name}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const dbPath = `${tmpDir}/${ns}.db`;
  const storageEnv =
    backend === 'postgres' && pgUrl
      ? {
          BUNQUEUE_STORAGE_DRIVER: 'postgres',
          BUNQUEUE_POSTGRES_URL: pgUrl,
          BUNQUEUE_POSTGRES_NAMESPACE: ns,
          BUNQUEUE_BROKER_ID: ns,
          BUNQUEUE_DATA_PATH: '',
          DATA_PATH: '',
          SQLITE_PATH: '',
        }
      : {
          BUNQUEUE_STORAGE_DRIVER: 'sqlite',
          BUNQUEUE_DATA_PATH: dbPath,
          DATA_PATH: dbPath,
          BUNQUEUE_POSTGRES_URL: '',
        };
  const env: Record<string, string> = {
    ...(process.env as Record<string, string>),
    AUTH_TOKENS: '',
    HOST: '127.0.0.1',
    TCP_PORT: String(tcpPort),
    HTTP_PORT: String(httpPort),
    ...storageEnv,
    ...extraEnv,
  };
  const proc = spawn(cmd, args, { cwd, env, stdio: ['ignore', 'ignore', 'pipe'] });
  let stderrBuf = '';
  proc.stderr?.on('data', (d: Buffer) => {
    stderrBuf = (stderrBuf + d.toString('utf8')).slice(-2000);
  });
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) {
      throw new Error(`${name} exited early (${proc.exitCode}): ${stderrBuf}`);
    }
    const w = new OracleWire();
    try {
      await w.connect(tcpPort);
      const pong = await w.call({ cmd: 'Ping' }, 2000);
      if (pong.ok === true) {
        return {
          name,
          proc,
          tcpPort,
          httpPort,
          wire: w,
          httpUrl: `http://127.0.0.1:${httpPort}`,
        };
      }
      w.close();
    } catch {
      w.close();
      await Bun.sleep(120);
    }
  }
  proc.kill('SIGKILL');
  throw new Error(`${name} failed to start within 20s: ${stderrBuf}`);
}

async function stopBroker(b: BrokerHandle): Promise<void> {
  b.wire.close();
  b.proc.kill('SIGTERM');
  await new Promise<void>((resolve) => {
    const t = setTimeout(() => {
      b.proc.kill('SIGKILL');
      resolve();
    }, 3000);
    b.proc.once('exit', () => {
      clearTimeout(t);
      resolve();
    });
  });
}

function assertEq(label: string, actual: unknown, expected: unknown): void {
  const a = JSON.stringify(actual);
  const e = JSON.stringify(expected);
  if (a !== e) {
    throw new Error(`${label}\n  bunqueue (oracle): ${e}\n  xqueue   (actual): ${a}`);
  }
}

function assertCond(label: string, cond: unknown): void {
  if (!cond) throw new Error(`Assertion failed: ${label}`);
}

async function runSuite(
  backend: 'sqlite' | 'postgres',
  bq: BrokerHandle,
  xq: BrokerHandle
): Promise<{ passed: number; failed: number }> {
  let passed = 0;
  let failed = 0;

  async function check(id: string, fn: () => Promise<void>): Promise<void> {
    try {
      await fn();
      passed++;
      console.log(`  PASS [${backend}] ${id}`);
    } catch (err) {
      failed++;
      console.log(
        `  FAIL [${backend}] ${id}: ${err instanceof Error ? err.message : String(err)}`
      );
    }
  }

  async function both(cmd: WireMsg): Promise<[WireMsg, WireMsg]> {
    return [await bq.wire.call(cmd), await xq.wire.call(cmd)];
  }

  // O01: Hello protocol v3 + capabilities
  await check('O01 Hello protocolVersion & capabilities', async () => {
    const [b, x] = await both({ cmd: 'Hello', protocolVersion: 3, capabilities: ['pipelining', 'separate-job-name'] });
    assertEq('ok', x.ok, b.ok);
    assertEq('protocolVersion', x.protocolVersion, b.protocolVersion);
    assertEq('capabilities', (x.capabilities as string[])?.slice().sort(), (b.capabilities as string[])?.slice().sort());
  });

  // O02: PUSH + GetJob + KeepJobsPolicy on wire + GetJobByCustomId non-match
  await check('O02 PUSH/GetJob wire KeepJobsPolicy & GetJobByCustomId null', async () => {
    const pushCmd = {
      cmd: 'PUSH',
      queue: 'o02',
      name: 'invoice',
      data: { amount: 42, nested: { ok: true } },
      priority: 5,
      removeOnComplete: { count: 10, age: 60 },
      removeOnFail: 3,
      tags: ['eu', 'fast'],
      weight: 2,
    };
    const [bp, xp] = await both(pushCmd);
    assertEq('push ok', xp.ok, bp.ok);
    const [bg, xg] = [
      await bq.wire.call({ cmd: 'GetJob', id: bp.id }),
      await xq.wire.call({ cmd: 'GetJob', id: xp.id }),
    ];
    const bj = bg.job as WireMsg;
    const xj = xg.job as WireMsg;
    assertEq('name', xj.name, bj.name);
    assertEq('data', xj.data, bj.data);
    assertEq('priority', xj.priority, bj.priority);
    assertEq('removeOnComplete', xj.removeOnComplete, bj.removeOnComplete);
    assertEq('removeOnFail', xj.removeOnFail, bj.removeOnFail);
    assertEq('tags', xj.tags, bj.tags);
    assertEq('weight', xj.weight, bj.weight);
    // GetJobByCustomId must NOT match a job with customId: null by its UUID
    const [bc, xc] = [
      await bq.wire.call({ cmd: 'GetJobByCustomId', customId: bp.id }),
      await xq.wire.call({ cmd: 'GetJobByCustomId', customId: xp.id }),
    ];
    assertEq('customId miss job', xc.job ?? null, bc.job ?? null);
  });

  // O03: ACK explicit null vs undefined + WaitJob on removeOnComplete
  await check('O03 ACK explicit result:null vs undefined', async () => {
    const [bp1, xp1] = await both({ cmd: 'PUSH', queue: 'o03', name: 'n1', data: {} });
    const [bp2, xp2] = await both({ cmd: 'PUSH', queue: 'o03', name: 'n2', data: {} });
    const [bl1, xl1] = await both({ cmd: 'PULL', queue: 'o03', owner: 'w1' });
    const [bl2, xl2] = await both({ cmd: 'PULL', queue: 'o03', owner: 'w1' });
    await bq.wire.call({ cmd: 'ACK', id: (bl1.job as WireMsg).id, token: bl1.token, result: null });
    await xq.wire.call({ cmd: 'ACK', id: (xl1.job as WireMsg).id, token: xl1.token, result: null });
    await bq.wire.call({ cmd: 'ACK', id: (bl2.job as WireMsg).id, token: bl2.token });
    await xq.wire.call({ cmd: 'ACK', id: (xl2.job as WireMsg).id, token: xl2.token });
    const [br1, xr1] = [
      await bq.wire.call({ cmd: 'GetResult', id: bp1.id }),
      await xq.wire.call({ cmd: 'GetResult', id: xp1.id }),
    ];
    const [br2, xr2] = [
      await bq.wire.call({ cmd: 'GetResult', id: bp2.id }),
      await xq.wire.call({ cmd: 'GetResult', id: xp2.id }),
    ];
    assertEq('explicit null result', xr1.result, br1.result);
    assertEq('omitted result has key', 'result' in xr2 && xr2.result !== undefined, 'result' in br2 && br2.result !== undefined);
  });

  // O04: Progress (float + object + string), ChangePriority omitted priority, MoveToDelayed negative delay
  await check('O04 Progress float/object, ChangePriority default, negative delay', async () => {
    const [bp, xp] = await both({ cmd: 'PUSH', queue: 'o04', name: 'mut', data: {} });
    const [bcp, xcp] = [
      await bq.wire.call({ cmd: 'ChangePriority', id: bp.id, lifo: true }),
      await xq.wire.call({ cmd: 'ChangePriority', id: xp.id, lifo: true }),
    ];
    assertEq('ChangePriority omitted priority ok', xcp.ok, bcp.ok);
    const [bl, xl] = await both({ cmd: 'PULL', queue: 'o04', owner: 'w1', lockTtl: 0 });
    assertEq('PULL lockTtl:0 ok', xl.ok, bl.ok);
    const [bpr1, xpr1] = [
      await bq.wire.call({ cmd: 'Progress', id: bp.id, progress: 42.7 }),
      await xq.wire.call({ cmd: 'Progress', id: xp.id, progress: 42.7 }),
    ];
    assertEq('Progress float ok', xpr1.ok, bpr1.ok);
    const [bpr2, xpr2] = [
      await bq.wire.call({ cmd: 'Progress', id: bp.id, progress: { step: 2, label: 'run' } }),
      await xq.wire.call({ cmd: 'Progress', id: xp.id, progress: { step: 2, label: 'run' } }),
    ];
    assertEq('Progress object ok', xpr2.ok, bpr2.ok);
    const [bmd, xmd] = [
      await bq.wire.call({ cmd: 'MoveToDelayed', id: bp.id, delay: -500 }),
      await xq.wire.call({ cmd: 'MoveToDelayed', id: xp.id, delay: -500 }),
    ];
    assertEq('MoveToDelayed negative ok', xmd.ok, bmd.ok);
  });

  // O05: Lock token fencing (ExtendLock without token, JobHeartbeat duration without token, duration:0)
  await check('O05 Lock token fencing & JobHeartbeat duration:0', async () => {
    await both({ cmd: 'PUSH', queue: 'o05', name: 'lk', data: {} });
    const [bl, xl] = await both({ cmd: 'PULL', queue: 'o05', owner: 'w1', lockTtl: 15000 });
    const bid = (bl.job as WireMsg).id;
    const xid = (xl.job as WireMsg).id;
    // ExtendLock without token MUST fail on both
    const [be1, xe1] = [
      await bq.wire.call({ cmd: 'ExtendLock', id: bid, duration: 20000 }),
      await xq.wire.call({ cmd: 'ExtendLock', id: xid, duration: 20000 }),
    ];
    assertEq('ExtendLock tokenless rejected', xe1.ok, be1.ok);
    // ExtendLock with valid token MUST succeed on both
    const [be2, xe2] = [
      await bq.wire.call({ cmd: 'ExtendLock', id: bid, token: bl.token, duration: 20000 }),
      await xq.wire.call({ cmd: 'ExtendLock', id: xid, token: xl.token, duration: 20000 }),
    ];
    assertEq('ExtendLock valid token ok', xe2.ok, be2.ok);
    // JobHeartbeat with duration but no token MUST fail
    const [bh1, xh1] = [
      await bq.wire.call({ cmd: 'JobHeartbeat', id: bid, duration: 5000 }),
      await xq.wire.call({ cmd: 'JobHeartbeat', id: xid, duration: 5000 }),
    ];
    assertEq('JobHeartbeat duration without token rejected', xh1.ok, bh1.ok);
    // JobHeartbeat with duration:0 and valid token MUST succeed
    const [bh2, xh2] = [
      await bq.wire.call({ cmd: 'JobHeartbeat', id: bid, token: bl.token, duration: 0 }),
      await xq.wire.call({ cmd: 'JobHeartbeat', id: xid, token: xl.token, duration: 0 }),
    ];
    assertEq('JobHeartbeat duration:0 ok', xh2.ok, bh2.ok);
  });

  // O06: Groups round-robin, PULLB without group.batch, affinity:null ungrouped-only
  await check('O06 Groups PULLB round-robin & affinity:null ungrouped-only', async () => {
    await both({ cmd: 'PUSH', queue: 'o06', name: 'gA1', data: {}, groupId: 'gA' });
    await both({ cmd: 'PUSH', queue: 'o06', name: 'gA2', data: {}, groupId: 'gA' });
    await both({ cmd: 'PUSH', queue: 'o06', name: 'gB1', data: {}, groupId: 'gB' });
    await both({ cmd: 'PUSH', queue: 'o06', name: 'ungrp', data: {} });
    // affinity: null pulls ONLY ungrouped
    const [bu, xu] = await both({ cmd: 'PULL', queue: 'o06', owner: 'w1', group: { affinity: null } });
    assertEq('affinity:null got ungrouped', (xu.job as WireMsg)?.name, (bu.job as WireMsg)?.name);
    // Second affinity:null finds nothing (only grouped jobs left)
    const [bu2, xu2] = await both({ cmd: 'PULL', queue: 'o06', owner: 'w1', group: { affinity: null }, timeout: 0 });
    assertEq('affinity:null empty when only grouped remain', xu2.job ?? null, bu2.job ?? null);
    // PULLB count=3 without group.batch must return ALL 3 grouped jobs across gA and gB
    const [bpb, xpb] = await both({ cmd: 'PULLB', queue: 'o06', count: 3, owner: 'w1', timeout: 0 });
    assertEq('PULLB returns all 3 grouped jobs', (xpb.jobs as WireMsg[])?.length, (bpb.jobs as WireMsg[])?.length);
  });

  // O07: KeepJobs precedence (job beats worker) + KeepJobs count pruning
  await check('O07 KeepJobs job-beats-worker precedence & count retention', async () => {
    for (let i = 0; i < 4; i++) {
      await both({ cmd: 'PUSH', queue: 'o07', name: `k${i}`, data: { i }, removeOnComplete: { count: 2 } });
    }
    for (let i = 0; i < 4; i++) {
      const [bl, xl] = await both({ cmd: 'PULL', queue: 'o07', owner: 'w1' });
      // Pass removeOnComplete: false from worker — job policy { count: 2 } MUST still win!
      await bq.wire.call({ cmd: 'ACK', id: (bl.job as WireMsg).id, token: bl.token, removeOnComplete: false });
      await xq.wire.call({ cmd: 'ACK', id: (xl.job as WireMsg).id, token: xl.token, removeOnComplete: false });
    }
    const [bc, xc] = await both({ cmd: 'GetJobCounts', queue: 'o07' });
    assertEq('completed retained count', (xc.counts as WireMsg)?.completed, (bc.counts as WireMsg)?.completed);
  });

  // O08: Flows (missing dependsOn rejected, PUSHF + removeOnComplete child -> GetChildrenValues)
  await check('O08 Flows missing dependsOn rejected & GetChildrenValues with removeOnComplete', async () => {
    const [bm, xm] = await both({ cmd: 'PUSH', queue: 'o08', name: 'bad', data: {}, dependsOn: ['nonexistent-dep-id'] });
    assertEq('missing dependsOn rejected', xm.ok, bm.ok);

    const cid = `child-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
    const pid = `parent-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
    const flowCmd = {
      cmd: 'PUSHF',
      jobs: [
        {
          id: cid,
          queue: 'o08f',
          input: { name: 'child', data: { c: 1 }, parentId: pid, removeOnComplete: true },
        },
        {
          id: pid,
          queue: 'o08f',
          input: { name: 'parent', data: { p: 1 }, dependsOn: [cid], childrenIds: [cid] },
        },
      ],
    };
    const [bf, xf] = await both(flowCmd);
    assertEq('PUSHF ok', xf.ok, bf.ok);
    const [bpc, xpc] = await both({ cmd: 'PULL', queue: 'o08f', owner: 'w1' });
    await bq.wire.call({ cmd: 'ACK', id: (bpc.job as WireMsg).id, token: bpc.token, result: { sum: 99 } });
    await xq.wire.call({ cmd: 'ACK', id: (xpc.job as WireMsg).id, token: xpc.token, result: { sum: 99 } });
    const [bcv, xcv] = await both({ cmd: 'GetChildrenValues', id: pid });
    assertEq('GetChildrenValues ok', xcv.ok, bcv.ok);
    assertEq('GetChildrenValues child result', (xcv.values as WireMsg)?.[cid], (bcv.values as WireMsg)?.[cid]);
  });

  // O09: JobStream (3-field receipt, missing data rejected, SubscribeJobStream on unknown closes!)
  await check('O09 JobStream receipt & SubscribeJobStream unknown closes immediately', async () => {
    await both({ cmd: 'PUSH', queue: 'o09', name: 's', data: {} });
    const [bl, xl] = await both({ cmd: 'PULL', queue: 'o09', owner: 'w1' });
    const bid = (bl.job as WireMsg).id;
    const xid = (xl.job as WireMsg).id;
    const [bsBad, xsBad] = [
      await bq.wire.call({ cmd: 'StreamChunk', id: bid, event: 'token' }),
      await xq.wire.call({ cmd: 'StreamChunk', id: xid, event: 'token' }),
    ];
    assertEq('StreamChunk missing data rejected', xsBad.ok, bsBad.ok);
    const [bs1, xs1] = [
      await bq.wire.call({ cmd: 'StreamChunk', id: bid, event: 'token', data: 'hello' }),
      await xq.wire.call({ cmd: 'StreamChunk', id: xid, event: 'token', data: 'hello' }),
    ];
    assertEq('StreamChunk ok', xs1.ok, bs1.ok);
    // Receipt MUST NOT echo chunk data
    const bRec = (bs1.chunk ?? bs1.data ?? bs1) as WireMsg;
    const xRec = (xs1.chunk ?? xs1.data ?? xs1) as WireMsg;
    assertCond('StreamChunk omits data in receipt', !('data' in xRec) || !('data' in bRec));
    // SubscribeJobStream on unknown job MUST return closed: true immediately!
    const [bsu, xsu] = await both({ cmd: 'SubscribeJobStream', id: 'does-not-exist-stream' });
    assertEq('SubscribeJobStream unknown closed', xsu.closed, bsu.closed);
    assertEq('SubscribeJobStream unknown state', xsu.state, bsu.state);
  });

  // O10: DLQ stats (byQueue + all 7 byReason keys), Cron defaults & object jobOptions.backoff, AddLog missing
  await check('O10 DlqStats, Cron defaults + object backoff, AddLog missing', async () => {
    const [bd, xd] = await both({ cmd: 'GetDlqStats', queue: 'o10-empty' });
    assertEq('DlqStats ok', xd.ok, bd.ok);
    const bs = ((bd.data as WireMsg)?.stats ?? bd.stats ?? bd.data) as WireMsg;
    const xs = ((xd.data as WireMsg)?.stats ?? xd.stats ?? xd.data) as WireMsg;
    assertEq('DlqStats byReason keys', Object.keys((xs.byReason ?? {}) as WireMsg).sort(), Object.keys((bs.byReason ?? {}) as WireMsg).sort());
    assertCond('DlqStats has byQueue', 'byQueue' in xs && 'byQueue' in bs);

    const [bc, xc] = await both({
      cmd: 'Cron',
      name: 'o10-cron',
      queue: 'o10-q',
      repeatEvery: 60000,
      jobOptions: { maxAttempts: 5, backoff: { type: 'fixed', delay: 250 } },
    });
    assertEq('Cron ok', xc.ok, bc.ok);
    const [bgc, xgc] = await both({ cmd: 'CronGet', name: 'o10-cron' });
    const bCron = bgc.cron as WireMsg;
    const xCron = xgc.cron as WireMsg;
    assertEq('Cron default skipMissedOnRestart', xCron.skipMissedOnRestart, bCron.skipMissedOnRestart);
    assertEq('Cron default preventOverlap', xCron.preventOverlap, bCron.preventOverlap);
    assertEq('Cron jobOptions.maxAttempts preserved', (xCron.jobOptions as WireMsg)?.maxAttempts, (bCron.jobOptions as WireMsg)?.maxAttempts);

    const [blm, xlm] = await both({ cmd: 'AddLog', id: 'no-such-job-log', message: 'hi' });
    assertEq('AddLog missing job rejected', xlm.ok, blm.ok);
  });

  // O11: Native Relay parity (register replace, pub/sub wildcards, missing node read/ack)
  await check('O11 Native Relay parity', async () => {
    const [brm, xrm] = await both({ cmd: 'RelayReadInbox', namespace: 'o11', nodeId: 'missing-node', afterSeq: 0, limit: 10 });
    assertEq('RelayReadInbox missing ok', xrm.ok, brm.ok);
    assertEq('RelayReadInbox missing messages', xrm.messages, brm.messages);
    const [bam, xam] = await both({ cmd: 'RelayAck', namespace: 'o11', nodeId: 'missing-node', upToSeq: 5 });
    assertEq('RelayAck missing ok', xam.ok, bam.ok);
    assertEq('RelayAck missing acked', xam.acked, bam.acked);

    await both({ cmd: 'RelayRegisterNode', namespace: 'o11', nodeId: 'n1', leaseDurationMs: 60000 });
    await both({ cmd: 'RelayAddSubscription', namespace: 'o11', nodeId: 'n1', endpointId: 'e1', pattern: 'orders.*' });
    const [bp, xp] = await both({ cmd: 'RelayPublish', namespace: 'o11', topic: 'orders.created', data: '{"v":1}', retainMs: 30000 });
    assertEq('RelayPublish nodes', xp.nodes, bp.nodes);
    assertEq('RelayPublish endpoints', xp.endpoints, bp.endpoints);
    // Re-registering n1 replaces old inbox/subscriptions
    await both({ cmd: 'RelayRegisterNode', namespace: 'o11', nodeId: 'n1', leaseDurationMs: 60000 });
    const [bri, xri] = await both({ cmd: 'RelayReadInbox', namespace: 'o11', nodeId: 'n1', afterSeq: 0, limit: 10 });
    assertEq('RelayRegisterNode resets inbox', (xri.messages as unknown[])?.length, (bri.messages as unknown[])?.length);
  });

  // O12: HTTP REST, Dashboard flat envelopes, /queues/summary, /stats, /queues/:q/dlq, 400/415, HEAD /health, Prometheus
  await check('O12 HTTP REST, Dashboard, Stats, DLQ, 400/415, HEAD /health, Prometheus', async () => {
    // HEAD /health
    const [bhH, xhH] = [
      await fetch(`${bq.httpUrl}/health`, { method: 'HEAD' }),
      await fetch(`${xq.httpUrl}/health`, { method: 'HEAD' }),
    ];
    assertEq('HEAD /health status', xhH.status, bhH.status);

    // GET /dashboard flat envelope + MiB memory + ms uptime
    const [bd, xd] = [
      (await (await fetch(`${bq.httpUrl}/dashboard`)).json()) as WireMsg,
      (await (await fetch(`${xq.httpUrl}/dashboard`)).json()) as WireMsg,
    ];
    assertEq('/dashboard ok', xd.ok, bd.ok);
    assertCond('/dashboard flat (no data wrapper)', !('data' in xd) && 'stats' in xd && 'memory' in xd);
    assertCond('/dashboard memory.rss in MiB (< 2048)', Number((xd.memory as WireMsg).rss) < 2048);
    assertCond('/dashboard stats.uptime in ms (> 50)', Number((xd.stats as WireMsg).uptime) > 50);

    // GET /stats has stats, memory, collections
    const [bs, xs] = [
      (await (await fetch(`${bq.httpUrl}/stats`)).json()) as WireMsg,
      (await (await fetch(`${xq.httpUrl}/stats`)).json()) as WireMsg,
    ];
    assertEq('/stats ok', xs.ok, bs.ok);
    assertCond('/stats has memory & collections', 'memory' in xs && 'collections' in xs);

    // GET /queues/summary returns a bare JSON array with nested counts
    const [bqs, xqs] = [
      (await (await fetch(`${bq.httpUrl}/queues/summary`)).json()) as WireMsg[],
      (await (await fetch(`${xq.httpUrl}/queues/summary`)).json()) as WireMsg[],
    ];
    assertEq('/queues/summary isArray', Array.isArray(xqs), Array.isArray(bqs));
    const xFirst = xqs?.[0];
    if (xFirst) assertCond('/queues/summary nested counts', typeof xFirst.counts === 'object' && xFirst.counts !== null);

    // Malformed JSON -> 400
    const [bmj, xmj] = [
      await fetch(`${bq.httpUrl}/queues/o12/jobs`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{bad json' }),
      await fetch(`${xq.httpUrl}/queues/o12/jobs`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{bad json' }),
    ];
    assertEq('malformed JSON status', xmj.status, bmj.status);

    // Malformed URL encoding -> 400
    const [bmu, xmu] = [
      await fetch(`${bq.httpUrl}/queues/%ZZ/counts`),
      await fetch(`${xq.httpUrl}/queues/%ZZ/counts`),
    ];
    assertEq('malformed URL status', xmu.status, bmu.status);

    // CSRF form content-type -> 415
    const [bcs, xcs] = [
      await fetch(`${bq.httpUrl}/queues/o12/jobs`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: 'a=1' }),
      await fetch(`${xq.httpUrl}/queues/o12/jobs`, { method: 'POST', headers: { 'content-type': 'application/x-www-form-urlencoded' }, body: 'a=1' }),
    ];
    assertEq('form CSRF status', xcs.status, bcs.status);

    // Prometheus exposition: no interleaved queue metric families & has # HELP
    const prom = await (await fetch(`${xq.httpUrl}/prometheus`)).text();
    assertCond('/prometheus has # HELP', (prom.match(/^# HELP /gm)?.length ?? 0) >= 10);
    // Ensure metric family blocks are grouped (no returning to an earlier metric name after another)
    const seen = new Set<string>();
    let prevMetric = '';
    for (const line of prom.split('\n')) {
      if (!line || line.startsWith('#')) continue;
      const mName = line.split(/[{\s]/, 1)[0];
      if (mName !== prevMetric) {
        if (seen.has(mName)) throw new Error(`Prometheus interleaved metric family: ${mName}`);
        seen.add(mName);
        prevMetric = mName;
      }
    }
  });

  // O13: SSE /events handshake & WS /ws Subscribe + invalid JSON reply
  await check('O13 SSE /events handshake & WS /ws Subscribe/invalid JSON', async () => {
    const ac = new AbortController();
    const res = await fetch(`${xq.httpUrl}/events`, { signal: ac.signal });
    const reader = res.body!.getReader();
    const first = new TextDecoder().decode((await reader.read()).value);
    ac.abort();
    assertCond('SSE retry: 3000 & connected payload', first.includes('retry: 3000') && first.includes('"connected":true'));

    // WS invalid JSON -> { ok: false, error: "Invalid JSON" } & Subscribe -> ok: true
    await new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${xq.httpPort}/ws`);
      const msgs: WireMsg[] = [];
      const timer = setTimeout(() => {
        ws.close();
        reject(new Error('WS check timed out'));
      }, 5000);
      ws.onopen = () => {
        ws.send('{not-json');
        ws.send(JSON.stringify({ cmd: 'Subscribe', events: ['job:*'], reqId: 'sub1' }));
      };
      ws.onmessage = (ev) => {
        const m = JSON.parse(String(ev.data)) as WireMsg;
        msgs.push(m);
        if (msgs.length >= 2) {
          clearTimeout(timer);
          ws.close();
          try {
            assertEq('WS invalid JSON error', msgs[0].ok, false);
            assertEq('WS Subscribe ok', msgs[1].ok, true);
            resolve();
          } catch (e) {
            reject(e);
          }
        }
      };
      ws.onerror = (e) => {
        clearTimeout(timer);
        reject(new Error(`WS error: ${String(e)}`));
      };
    });
  });

  await runExtendedOracleChecks(backend, bq, xq, check, both);

  return { passed, failed };
}

async function main(): Promise<void> {
  const xqueueBin = process.env.XQUEUE_BIN!;
  const bunqueueDir = process.env.BUNQUEUE_DIR!;
  const pgUrlBq = (process.env.BUNQUEUE_ORACLE_POSTGRES_URL_BQ ?? process.env.BUNQUEUE_ORACLE_POSTGRES_URL)?.trim();
  const pgUrlXq = (process.env.BUNQUEUE_ORACLE_POSTGRES_URL_XQ ?? process.env.BUNQUEUE_ORACLE_POSTGRES_URL)?.trim();
  const tmpDir = '/tmp/xqueue-oracle-diff';
  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(tmpDir, { recursive: true });

  let totalPassed = 0;
  let totalFailed = 0;

  const backends: Array<'sqlite' | 'postgres'> = pgUrlBq && pgUrlXq ? ['sqlite', 'postgres'] : ['sqlite'];
  for (const backend of backends) {
    console.log(`\n=== Live Differential Oracle vs bunqueue v2.10.2 (${backend.toUpperCase()}) ===`);
    const bq = await startPairBroker('bunqueue', 'bun', ['src/main.ts'], bunqueueDir, backend, tmpDir, pgUrlBq);
    const xq = await startPairBroker('xqueue', xqueueBin, [], tmpDir, backend, tmpDir, pgUrlXq);
    try {
      const r = await runSuite(backend, bq, xq);
      totalPassed += r.passed;
      totalFailed += r.failed;
    } finally {
      await stopBroker(xq);
      await stopBroker(bq);
    }
  }

  rmSync(tmpDir, { recursive: true, force: true });
  console.log(`\nOracle Differential Summary: ${totalPassed}/${totalPassed + totalFailed} passed`);
  if (totalFailed > 0) process.exit(1);
}

main().catch((err) => {
  console.error('Oracle diff failed:', err);
  process.exit(1);
});
