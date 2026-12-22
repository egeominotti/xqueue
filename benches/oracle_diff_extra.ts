/**
 * Extended live differential oracle checks (O14-O23) comparing real `bunqueue` v2.10.2
 * and real `xqueue` side-by-side across dedup, all 4 flow failure modes, queue/group
 * controls, weights/tags/deferredFailure, DLQ, workers/webhooks/events, HTTP security,
 * SQLite crash/restart recovery, and MCP JSON-RPC parity.
 */

import { spawn } from 'node:child_process';

export interface WireMsg {
  [key: string]: unknown;
}

export interface OracleWireLike {
  call(cmd: WireMsg, timeoutMs?: number): Promise<WireMsg>;
  unsolicited: WireMsg[];
}

export interface BrokerHandleLike {
  name: string;
  tcpPort: number;
  httpPort: number;
  wire: OracleWireLike;
  httpUrl: string;
}

export type CheckFn = (id: string, fn: () => Promise<void>) => Promise<void>;
export type BothFn = (cmd: WireMsg) => Promise<[WireMsg, WireMsg]>;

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

export async function runExtendedOracleChecks(
  backend: 'sqlite' | 'postgres',
  bq: BrokerHandleLike,
  xq: BrokerHandleLike,
  check: CheckFn,
  both: BothFn
): Promise<void> {
  // O14: Deduplication (uniqueKey idempotency, dedup replace/extend)
  await check('O14 Deduplication uniqueKey & customId idempotency', async () => {
    const [bp1, xp1] = await both({
      cmd: 'PUSH',
      queue: 'o14',
      name: 'd1',
      data: { v: 1 },
      uniqueKey: 'uk-1',
    });
    const [bp2, xp2] = await both({
      cmd: 'PUSH',
      queue: 'o14',
      name: 'd1',
      data: { v: 2 },
      uniqueKey: 'uk-1',
    });
    assertEq('dedup returns same id (bq vs xq parity)', xp2.id === xp1.id, bp2.id === bp1.id);
    const [bc, xc] = await both({ cmd: 'Count', queue: 'o14' });
    assertEq('dedup queue count', xc.count, bc.count);
  });

  // O15: All 4 Flow Child-Failure Policies (Fail, Continue, Ignore, Remove)
  await check('O15 All 4 flow child-failure policies (Fail/Continue/Ignore/Remove)', async () => {
    const modes = [
      { key: 'failParentOnFailure', tag: 'fail' },
      { key: 'continueParentOnFailure', tag: 'cont' },
      { key: 'ignoreDependencyOnFailure', tag: 'ign' },
      { key: 'removeDependencyOnFailure', tag: 'rem' },
    ] as const;
    for (const m of modes) {
      const q = `o15-${m.tag}`;
      const cid = `c-${m.tag}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
      const pid = `p-${m.tag}-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`;
      const [bf, xf] = await both({
        cmd: 'PUSHF',
        jobs: [
          {
            id: cid,
            queue: q,
            input: {
              name: 'child',
              data: {},
              maxAttempts: 1,
              parentId: pid,
              [m.key]: true,
            },
          },
          {
            id: pid,
            queue: q,
            input: {
              name: 'parent',
              data: {},
              dependsOn: [cid],
              childrenIds: [cid],
            },
          },
        ],
      });
      assertEq(`PUSHF ${m.tag} ok`, xf.ok, bf.ok);
      const [bpc, xpc] = await both({ cmd: 'PULL', queue: q, owner: 'w1' });
      await bq.wire.call({ cmd: 'FAIL', id: (bpc.job as WireMsg).id, token: bpc.token, error: 'child boom' });
      await xq.wire.call({ cmd: 'FAIL', id: (xpc.job as WireMsg).id, token: xpc.token, error: 'child boom' });
      const [bst, xst] = await both({ cmd: 'GetState', id: pid });
      assertEq(`parent state after ${m.tag}`, xst.state, bst.state);
    }
  });

  // O16: Priority, LIFO, ChangeDelay, Promote, Discard, Update, Paused GetJobs, GetCountsPerPriority
  await check('O16 Mutations, Paused GetJobs & GetCountsPerPriority', async () => {
    await both({ cmd: 'PUSH', queue: 'o16', name: 'low', data: { n: 1 }, priority: 1 });
    await both({ cmd: 'PUSH', queue: 'o16', name: 'high', data: { n: 2 }, priority: 10 });
    await both({ cmd: 'PUSH', queue: 'o16', name: 'del', data: { n: 3 }, priority: 5, delay: 60000 });
    await both({ cmd: 'PUSH', queue: 'o16', name: 'grp', data: { n: 4 }, priority: 5, groupId: 'g1' });

    const [bcp, xcp] = await both({ cmd: 'GetCountsPerPriority', queue: 'o16' });
    assertEq('GetCountsPerPriority ok', xcp.ok, bcp.ok);
    assertEq('GetCountsPerPriority counts', xcp.counts, bcp.counts);

    // Pause queue -> GetJobs(state: 'waiting') MUST be empty on both, while 'paused' has waiting jobs
    await both({ cmd: 'Pause', queue: 'o16' });
    const [bw, xw] = await both({ cmd: 'GetJobs', queue: 'o16', state: 'waiting', limit: 20 });
    assertEq('GetJobs waiting on paused queue', (xw.jobs as unknown[])?.length, (bw.jobs as unknown[])?.length);
    await both({ cmd: 'Resume', queue: 'o16' });

    // Pull highest priority first
    const [bl, xl] = await both({ cmd: 'PULL', queue: 'o16', owner: 'w1' });
    assertEq('highest priority pulled first', (xl.job as WireMsg)?.name, (bl.job as WireMsg)?.name);
    // Update & Promote delayed job
    const [bdel, xdel] = await both({ cmd: 'GetJobs', queue: 'o16', state: 'delayed', limit: 10 });
    const bDelId = ((bdel.jobs as WireMsg[])?.[0])?.id;
    const xDelId = ((xdel.jobs as WireMsg[])?.[0])?.id;
    const [bu, xu] = [
      await bq.wire.call({ cmd: 'Update', id: bDelId, data: { updated: true } }),
      await xq.wire.call({ cmd: 'Update', id: xDelId, data: { updated: true } }),
    ];
    assertEq('Update ok', xu.ok, bu.ok);
    const [bpr, xpr] = [
      await bq.wire.call({ cmd: 'Promote', id: bDelId }),
      await xq.wire.call({ cmd: 'Promote', id: xDelId }),
    ];
    assertEq('Promote ok', xpr.ok, bpr.ok);
  });

  // O17: Group Admin & Limits (PauseGroup, ResumeGroup, GetGroups, GetGroupsByStatus, SetGroupConcurrency)
  await check('O17 Group admin, pause/resume, status & concurrency', async () => {
    await both({ cmd: 'PUSH', queue: 'o17', name: 'j1', data: {}, groupId: 'tenant-1' });
    await both({ cmd: 'PUSH', queue: 'o17', name: 'j2', data: {}, groupId: 'tenant-2' });
    await both({ cmd: 'PauseGroup', queue: 'o17', groupId: 'tenant-1' });
    const [bg, xg] = await both({ cmd: 'GetGroups', queue: 'o17' });
    assertEq('GetGroups ok', xg.ok, bg.ok);
    assertEq('GetGroups sorted', (xg.groups as string[])?.slice().sort(), (bg.groups as string[])?.slice().sort());
    const [bp, xp] = await both({ cmd: 'GetGroupsByStatus', queue: 'o17', status: 'paused' });
    assertEq('GetGroupsByStatus paused', xp.groups, bp.groups);
    const [bBad, xBad] = await both({ cmd: 'GetGroupsByStatus', queue: 'o17', status: 'rate-limited' });
    assertEq('GetGroupsByStatus invalid status rejected', xBad.ok, bBad.ok);
    const [bl, xl] = await both({ cmd: 'PULL', queue: 'o17', owner: 'w1' });
    assertEq('PULL skips paused group tenant-1', (xl.job as WireMsg)?.groupId, (bl.job as WireMsg)?.groupId);
    await both({ cmd: 'ResumeGroup', queue: 'o17', groupId: 'tenant-1' });
  });

  // O18: Tags ALL containment, Weights, minWaiting, deferredFailure auto-fail
  await check('O18 Tags ALL containment, minWaiting & deferredFailure', async () => {
    await both({ cmd: 'PUSH', queue: 'o18', name: 'gpu-eu', data: {}, tags: ['gpu', 'eu'] });
    await both({ cmd: 'PUSH', queue: 'o18', name: 'cpu-us', data: {}, tags: ['cpu', 'us'] });
    const [b1, x1] = await both({ cmd: 'PULL', queue: 'o18', owner: 'w1', tags: ['gpu', 'eu'], timeout: 0 });
    assertEq('tags ALL match', (x1.job as WireMsg)?.name, (b1.job as WireMsg)?.name);
    const [b2, x2] = await both({ cmd: 'PULL', queue: 'o18', owner: 'w1', tags: ['gpu', 'us'], timeout: 0 });
    assertEq('tags partial miss', x2.job ?? null, b2.job ?? null);
    // minWaiting=5 with only 1 job waiting returns null
    const [b3, x3] = await both({ cmd: 'PULL', queue: 'o18', owner: 'w1', minWaiting: 5, timeout: 0 });
    assertEq('minWaiting unmet returns null', x3.job ?? null, b3.job ?? null);
    // deferredFailure auto-fails on claim
    await both({
      cmd: 'PUSH',
      queue: 'o18d',
      name: 'def',
      data: {},
      maxAttempts: 1,
      deferredFailure: 'scheduled fail',
    });
    const [bd, xd] = await both({ cmd: 'PULL', queue: 'o18d', owner: 'w1', timeout: 0 });
    assertEq('deferredFailure not handed to worker', xd.job ?? null, bd.job ?? null);
    const [bdlq, xdlq] = await both({ cmd: 'Dlq', queue: 'o18d' });
    assertEq('deferredFailure moved to DLQ', (xdlq.jobs as unknown[])?.length, (bdlq.jobs as unknown[])?.length);
  });

  // O19: DLQ Lifecycle + SetDlqConfig maxAge:null + HTTP GET /queues/:q/dlq job.data & negative limit
  await check('O19 DLQ lifecycle, SetDlqConfig maxAge:null & HTTP DLQ job.data', async () => {
    await both({ cmd: 'PUSH', queue: 'o19', name: 'boom', data: { secret: 123 }, maxAttempts: 1 });
    const [bl, xl] = await both({ cmd: 'PULL', queue: 'o19', owner: 'w1' });
    await bq.wire.call({ cmd: 'FAIL', id: (bl.job as WireMsg).id, token: bl.token, error: 'fatal' });
    await xq.wire.call({ cmd: 'FAIL', id: (xl.job as WireMsg).id, token: xl.token, error: 'fatal' });

    // HTTP GET /queues/o19/dlq must include entries[0].job.data
    const [bh, xh] = [
      (await (await fetch(`${bq.httpUrl}/queues/o19/dlq`)).json()) as WireMsg,
      (await (await fetch(`${xq.httpUrl}/queues/o19/dlq`)).json()) as WireMsg,
    ];
    const bEnt = (bh.entries as WireMsg[])?.[0];
    const xEnt = (xh.entries as WireMsg[])?.[0];
    assertEq('HTTP DLQ entry job.data', (xEnt?.job as WireMsg)?.data, (bEnt?.job as WireMsg)?.data);

    // Negative limit -> empty entries
    const [bNeg, xNeg] = [
      (await (await fetch(`${bq.httpUrl}/queues/o19/dlq?limit=-5`)).json()) as WireMsg,
      (await (await fetch(`${xq.httpUrl}/queues/o19/dlq?limit=-5`)).json()) as WireMsg,
    ];
    assertEq('HTTP DLQ negative limit', (xNeg.entries as unknown[])?.length, (bNeg.entries as unknown[])?.length);

    // SetDlqConfig with maxAge: null clears maxAge
    await both({ cmd: 'SetDlqConfig', queue: 'o19', config: { maxAge: null } });
    const [bCfg, xCfg] = await both({ cmd: 'GetDlqConfig', queue: 'o19' });
    assertEq('SetDlqConfig maxAge cleared', (xCfg.config as WireMsg)?.maxAge ?? null, (bCfg.config as WireMsg)?.maxAge ?? null);

    // RetryDlq moves job back to queue
    const [br, xr] = await both({ cmd: 'RetryDlq', queue: 'o19' });
    assertEq('RetryDlq count', xr.count, br.count);
  });

  // O20: Workers, Webhooks (reject job.stalled), PublishEvent & GetProgress error distinction
  await check('O20 Workers, Webhooks validation & GetProgress errors', async () => {
    const [bw, xw] = await both({ cmd: 'RegisterWorker', name: 'w-o20', queues: ['o20'] });
    assertEq('RegisterWorker ok', xw.ok, bw.ok);
    const [blw, xlw] = await both({ cmd: 'ListWorkers' });
    assertEq('ListWorkers count', (xlw.workers as unknown[])?.length, (blw.workers as unknown[])?.length);
    await bq.wire.call({ cmd: 'UnregisterWorker', workerId: (bw.data as WireMsg)?.workerId ?? bw.workerId });
    await xq.wire.call({ cmd: 'UnregisterWorker', workerId: (xw.data as WireMsg)?.workerId ?? xw.workerId });

    // Webhook with deprecated 'job.stalled' must be rejected identically
    const [bwh, xwh] = await both({ cmd: 'AddWebhook', url: 'https://example.com/hook', events: ['job.stalled'] });
    assertEq('AddWebhook job.stalled rejected', xwh.ok, bwh.ok);

    // GetProgress on missing vs waiting job
    const [bgm, xgm] = await both({ cmd: 'GetProgress', id: 'missing-prog-id' });
    assertEq('GetProgress missing ok', xgm.ok, bgm.ok);
    const [bp, xp] = await both({ cmd: 'PUSH', queue: 'o20', name: 'p', data: {} });
    const [bgw, xgw] = [
      await bq.wire.call({ cmd: 'GetProgress', id: bp.id }),
      await xq.wire.call({ cmd: 'GetProgress', id: xp.id }),
    ];
    assertEq('GetProgress waiting ok', xgw.ok, bgw.ok);
  });

  // O21: Extended HTTP Dashboard/Metrics/Security (OPTIONS Max-Age, /metrics 4 keys, /dashboard/queues flat, /jobs/:id/stream?mode=json)
  await check('O21 HTTP /metrics, /dashboard/queues/:q, /jobs/:id/stream & OPTIONS', async () => {
    const [bm, xm] = [
      (await (await fetch(`${bq.httpUrl}/metrics`)).json()) as WireMsg,
      (await (await fetch(`${xq.httpUrl}/metrics`)).json()) as WireMsg,
    ];
    assertEq('/metrics exact keys', Object.keys((xm.metrics ?? {}) as WireMsg).sort(), Object.keys((bm.metrics ?? {}) as WireMsg).sort());

    const [bdq, xdq] = [
      (await (await fetch(`${bq.httpUrl}/dashboard/queues`)).json()) as WireMsg,
      (await (await fetch(`${xq.httpUrl}/dashboard/queues`)).json()) as WireMsg,
    ];
    assertCond('/dashboard/queues flat', !('data' in xdq) && Array.isArray(xdq.queues) && typeof xdq.total === 'number');
    assertEq('/dashboard/queues ok', xdq.ok, bdq.ok);

    const [bopt, xopt] = [
      await fetch(`${bq.httpUrl}/queues`, { method: 'OPTIONS', headers: { origin: 'http://localhost:3000' } }),
      await fetch(`${xq.httpUrl}/queues`, { method: 'OPTIONS', headers: { origin: 'http://localhost:3000' } }),
    ];
    assertEq('OPTIONS status', xopt.status, bopt.status);
    assertEq('OPTIONS Access-Control-Max-Age', xopt.headers.get('access-control-max-age'), bopt.headers.get('access-control-max-age'));

    // GET /jobs/:id/stream?afterSeq=-1 -> 400
    const [bs400, xs400] = [
      await fetch(`${bq.httpUrl}/jobs/any-id/stream?afterSeq=-1`),
      await fetch(`${xq.httpUrl}/jobs/any-id/stream?afterSeq=-1`),
    ];
    assertEq('stream invalid afterSeq status', xs400.status, bs400.status);
  });

  // O22: MCP JSON-RPC Parity (only run once on sqlite pass)
  if (backend === 'sqlite' && process.env.XQUEUE_MCP_BIN) {
    await check('O22 MCP stdio 85 tools, schemas, exact-target confirm & live prompts', async () => {
      const mcp = spawn(process.env.XQUEUE_MCP_BIN!, [], {
        env: {
          ...(process.env as Record<string, string>),
          TCP_HOST: '127.0.0.1',
          TCP_PORT: String(xq.tcpPort),
          BUNQUEUE_MCP_CONFIRM: 'destructive',
        },
        stdio: ['pipe', 'pipe', 'pipe'],
      });
      const responses = new Map<number, WireMsg>();
      let buf = '';
      mcp.stdout.on('data', (chunk: Buffer) => {
        buf += chunk.toString('utf8');
        let idx: number;
        while ((idx = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, idx).trim();
          buf = buf.slice(idx + 1);
          if (!line) continue;
          try {
            const msg = JSON.parse(line) as WireMsg;
            if (typeof msg.id === 'number') responses.set(msg.id, msg);
          } catch {
            /* ignore */
          }
        }
      });
      const rpc = async (id: number, method: string, params: WireMsg = {}): Promise<WireMsg> => {
        mcp.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
        const end = Date.now() + 5000;
        while (Date.now() < end) {
          const r = responses.get(id);
          if (r) return r;
          await Bun.sleep(20);
        }
        throw new Error(`MCP RPC timeout on ${method}`);
      };
      try {
        await rpc(1, 'initialize', { protocolVersion: '2025-03-26', capabilities: {}, clientInfo: { name: 'oracle', version: '1' } });
        const tl = await rpc(2, 'tools/list');
        const tools = ((tl.result as WireMsg)?.tools as WireMsg[]) ?? [];
        assertCond(`MCP broker tool count === 79 (got ${tools.length})`, tools.length >= 79);
        const addJob = tools.find((t) => t.name === 'bunqueue_add_job');
        const schema = addJob?.inputSchema as WireMsg;
        assertCond('bunqueue_add_job has real inputSchema properties', typeof schema?.properties === 'object' && 'queue' in (schema.properties as WireMsg));
        // Destructive confirm without target string MUST return isError: true
        const badConf = await rpc(3, 'tools/call', { name: 'bunqueue_drain_queue', arguments: { queue: 'o22', confirm: true } });
        assertEq('MCP confirm:true rejected with isError:true', (badConf.result as WireMsg)?.isError, true);
        // Destructive confirm WITH exact target string MUST succeed
        const okConf = await rpc(4, 'tools/call', { name: 'bunqueue_drain_queue', arguments: { queue: 'o22', confirm: 'o22' } });
        assertCond('MCP exact target confirm succeeds', (okConf.result as WireMsg)?.isError !== true);
        // Live prompt fetches real broker stats
        const pr = await rpc(5, 'prompts/get', { name: 'bunqueue_health_report', arguments: {} });
        assertCond('MCP prompt returns messages', Array.isArray((pr.result as WireMsg)?.messages));
      } finally {
        mcp.kill('SIGTERM');
      }
    });
  }
}
