/**
 * Production multi-subsystem soak & chaos verification suite for `xqueue`.
 *
 * Exercises ALL subsystems under sustained concurrent load and asserts strict invariants:
 *   Phase 1: Memory + io_uring + HTTP REST + SSE + WS + Relay + Flows + Groups + DLQ (40s)
 *   Phase 2: SQLite WAL Durable + 2x mid-flight SIGKILL crashes & full recovery (25s)
 *   Phase 3: PostgreSQL 19 Active-Active 2-Broker HA + SKIP LOCKED + Lease Fencing (30s)
 *   Phase 4: Native MCP Server (stdio JSON-RPC 2.0) sustained burst
 *   Phase 5: Connection churn, mid-flight disconnect job release & rate-limiter accuracy
 *
 * Usage:
 *   XQUEUE_BIN=./target/release/xqueue XQUEUE_MCP_BIN=./target/release/xqueue-mcp \
 *     PG_SOAK_URL=postgres://xqueue:xqueue@127.0.0.1:5432/xqueue_soak \
 *     bun benches/soak.ts
 */

import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { FlowProducer, RelayClient } from '../sdk/typescript/src/index.ts';
import {
  SoakClient,
  assert,
  mcpBurstTest,
  pct,
  readRssMb,
  spawnBroker,
  stopBroker,
} from './soak_helpers.ts';

const PHASE1_SEC = Number(process.env.SOAK_P1_SEC ?? 40);
const PHASE2_SEC = Number(process.env.SOAK_P2_SEC ?? 24);
const PHASE3_SEC = Number(process.env.SOAK_P3_SEC ?? 30);

async function phase1MemoryFullStack(bin: string, mcpBin: string) {
  console.log(`\n=== [PHASE 1/5] Memory + io_uring + HTTP + SSE + WS + Relay + Flows + DLQ (${PHASE1_SEC}s) ===`);
  const srv = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'memory' });
  const rssSamples: Array<{ sec: number; rssMb: number }> = [];
  const pushLats: number[] = [];
  const completedIds = new Set<string>();
  const dlqIds = new Set<string>();
  const enqueuedIds = new Set<string>();
  const failedOnce = new Set<string>();
  let dupCompletions = 0;
  let httpOk = 0;
  let httpErr = 0;
  let flowsVerified = 0;
  let relaySent = 0;
  let relayRecv = 0;
  let sseEvents = 0;
  let wsEvents = 0;

  try {
    // Live SSE subscriber
    const sseAbort = new AbortController();
    const sseTask = (async () => {
      try {
        const res = await fetch(`http://127.0.0.1:${srv.httpPort}/events/queues/soak-q0`, {
          signal: sseAbort.signal,
        });
        const reader = res.body!.getReader();
        const dec = new TextDecoder();
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          const chunk = dec.decode(value, { stream: true });
          const matches = chunk.match(/^data:/gm);
          if (matches) sseEvents += matches.length;
        }
      } catch {
        // aborted at end of phase
      }
    })();

    // Live WebSocket subscriber
    const ws = new WebSocket(`ws://127.0.0.1:${srv.httpPort}/ws/queues/soak-q0`);
    await new Promise<void>((res, rej) => {
      ws.onopen = () => res();
      ws.onerror = () => rej(new Error('ws open failed'));
    });
    ws.onmessage = () => { wsEvents++; };

    // Live Relay wildcard subscriber + publisher (via real RelayClient)
    const connCfg = { host: '127.0.0.1', port: srv.tcpPort };
    const relayPub = new RelayClient({ connection: connCfg, namespace: 'soak-rel', name: 'soak-pub' });
    const relaySub = new RelayClient({ connection: connCfg, namespace: 'soak-rel', name: 'soak-sub' });
    await Promise.all([relayPub.waitUntilReady(), relaySub.waitUntilReady()]);
    const relaySubHandle = await relaySub.subscribe('soak.>', () => { relayRecv++; });

    const producers = await Promise.all(
      Array.from({ length: 6 }, async () => { const c = new SoakClient(); await c.connect(srv.tcpPort); return c; })
    );
    const workers = await Promise.all(
      Array.from({ length: 6 }, async () => { const c = new SoakClient(); await c.connect(srv.tcpPort); return c; })
    );

    const stopAt = Date.now() + PHASE1_SEC * 1000;
    const tStart = Date.now();
    let producersDone = false;

    const rssTimer = setInterval(async () => {
      const sec = Math.round((Date.now() - tStart) / 1000);
      const rssMb = readRssMb(srv.proc.pid!);
      rssSamples.push({ sec, rssMb });
      try {
        const hs = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/heapstats`)).json()) as {
          collections?: Record<string, number>;
        };
        const c = hs.collections ?? {};
        console.log(
          `  [t=${sec}s] rss=${rssMb}MiB jobIndex=${c.jobIndex ?? 0} completed=${c.completedJobs ?? 0} queued=${c.queuedTotal ?? 0} active=${c.processingTotal ?? 0} deps=${c.depCompletions ?? 0}`
        );
      } catch {
        // ignore transient sample error
      }
    }, 5000);

    // 6 TCP producers: mixed PUSH, PUSHB x25, groups, priority, delayed, dedup, Relay
    const prodTasks = producers.map(async (c, pi) => {
      const q = `soak-q${pi % 4}`;
      let seq = 0;
      while (Date.now() < stopAt) {
        seq++;
        if (seq % 10 === 0) {
          const jobs = Array.from({ length: 25 }, (_, k) => ({
            name: 'bulk',
            data: { pi, seq, k },
            priority: k % 3,
          }));
          const s = performance.now();
          const r = await c.call({ cmd: 'PUSHB', queue: q, jobs });
          pushLats.push(performance.now() - s);
          assert(r.ok && Array.isArray(r.ids), `PUSHB failed: ${JSON.stringify(r)}`);
          for (const id of r.ids as string[]) enqueuedIds.add(id);
        } else if (seq % 15 === 0) {
          await relayPub.publish(`soak.ev.${pi}`, { pi, seq });
          relaySent++;
        } else {
          const isUnrec = seq % 47 === 0;
          const isRetry = seq % 23 === 0;
          const s = performance.now();
          const r = await c.call({
            cmd: 'PUSH',
            queue: q,
            name: isUnrec ? 'unrec' : isRetry ? 'retry' : 'plain',
            data: { pi, seq, mode: isUnrec ? 'unrec' : isRetry ? 'retry' : 'ok' },
            maxAttempts: isUnrec ? 1 : 3,
            backoff: 5,
            ...(seq % 7 === 0 ? { groupId: `grp-${seq % 5}` } : {}),
            ...(seq % 11 === 0 ? { delay: 10 } : {}),
          });
          pushLats.push(performance.now() - s);
          assert(r.ok && typeof r.id === 'string', `PUSH failed: ${JSON.stringify(r)}`);
          enqueuedIds.add(r.id as string);
        }
      }
    });

    // HTTP REST concurrent producer
    const httpTask = (async () => {
      const url = `http://127.0.0.1:${srv.httpPort}/queues/soak-q0/jobs`;
      while (Date.now() < stopAt) {
        const batch = Array.from({ length: 8 }, async (_, k) => {
          const res = await fetch(url, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ name: 'http', data: { k, t: Date.now() } }),
          });
          if (res.status === 200) {
            const body = (await res.json()) as { ok: boolean; id?: string };
            if (body.ok && body.id) {
              httpOk++;
              enqueuedIds.add(body.id);
              return;
            }
          }
          httpErr++;
        });
        await Promise.all(batch);
      }
    })();

    // Atomic PUSHF DAG flow verifier loop (via real FlowProducer)
    const flowProd = new FlowProducer({ connection: connCfg });
    const flowClient = new SoakClient();
    await flowClient.connect(srv.tcpPort);
    const flowTask = (async () => {
      let fi = 0;
      while (Date.now() < stopAt && fi < 200) {
        fi++;
        const tree = await flowProd.add({
          name: 'parent',
          queueName: 'soak-flow',
          data: { fi },
          children: [{ name: 'child', queueName: 'soak-flow', data: { fi } }],
        });
        const childId = tree.children![0].job.id;
        const parentId = tree.job.id;
        const cPull = await flowClient.call({ cmd: 'PULL', queue: 'soak-flow', owner: 'fw', timeout: 2000 });
        const cj = cPull.job as { id: string } | null;
        assert(cj?.id === childId, `Flow child expected ${childId}, got ${cj?.id}`);
        assert((await flowClient.call({ cmd: 'ACK', id: childId, token: cPull.token, result: { v: fi * 2 } })).ok, 'flow child ack');
        const pPull = await flowClient.call({ cmd: 'PULL', queue: 'soak-flow', owner: 'fw', timeout: 2000 });
        const pj = pPull.job as { id: string } | null;
        assert(pj?.id === parentId, `Flow parent expected ${parentId}, got ${pj?.id}`);
        const cv = await flowClient.call({ cmd: 'GetChildrenValues', id: parentId });
        assert(cv.ok, 'GetChildrenValues failed');
        assert((await flowClient.call({ cmd: 'ACK', id: parentId, token: pPull.token })).ok, 'flow parent ack');
        flowsVerified++;
      }
    })();

    // 6 TCP workers continuously draining soak-q0..soak-q3
    const workerTasks = workers.map(async (w, wi) => {
      let idlePasses = 0;
      while (true) {
        let gotAny = false;
        for (let qi = 0; qi < 4; qi++) {
          const q = `soak-q${(wi + qi) % 4}`;
          const r = await w.call({ cmd: 'PULLB', queue: q, count: 25, owner: `sw-${wi}`, timeout: 0 });
          assert(r.ok, `PULLB failed: ${JSON.stringify(r)}`);
          const jobs = (r.jobs as Array<{ id: string; name: string }>) ?? [];
          const tokens = (r.tokens as string[]) ?? [];
          if (jobs.length === 0) continue;
          gotAny = true;
          const ackIds: string[] = [];
          const ackToks: string[] = [];
          for (let i = 0; i < jobs.length; i++) {
            const j = jobs[i];
            const tok = tokens[i];
            if (j.name === 'unrec') {
              const fr = await w.call({ cmd: 'FAIL', id: j.id, token: tok, error: 'soak-unrec', unrecoverable: true });
              assert(fr.ok, `unrec FAIL failed: ${JSON.stringify(fr)}`);
              dlqIds.add(j.id);
            } else if (j.name === 'retry' && !failedOnce.has(j.id)) {
              failedOnce.add(j.id);
              const fr = await w.call({ cmd: 'FAIL', id: j.id, token: tok, error: 'transient' });
              assert(fr.ok, `retry FAIL failed: ${JSON.stringify(fr)}`);
            } else {
              ackIds.push(j.id);
              ackToks.push(tok);
            }
          }
          if (ackIds.length > 0) {
            const ar = await w.call({ cmd: 'ACKB', ids: ackIds, tokens: ackToks });
            assert(ar.ok, `ACKB failed: ${JSON.stringify(ar)}`);
            for (const id of ackIds) {
              if (completedIds.has(id)) dupCompletions++;
              completedIds.add(id);
            }
          }
        }
        if (gotAny) {
          idlePasses = 0;
        } else if (producersDone) {
          idlePasses++;
          if (idlePasses > 40) break;
          await Bun.sleep(25);
        } else {
          await Bun.sleep(2);
        }
      }
    });

    await Promise.all([...prodTasks, httpTask, flowTask]);
    producersDone = true;
    await Promise.all(workerTasks);
    clearInterval(rssTimer);
    sseAbort.abort();
    await sseTask;
    ws.close();
    flowProd.close();
    flowClient.close();
    for (const c of producers) c.close();
    for (const w of workers) w.close();
    await Bun.sleep(250);
    await relaySubHandle.unsubscribe();
    await Promise.all([relayPub.close(), relaySub.close()]);

    // Phase 4 (embedded on live broker): MCP stdio burst
    const mcpOps = await mcpBurstTest(mcpBin, srv.tcpPort, srv.httpPort, 150);

    // Final invariant verification
    for (let qi = 0; qi < 4; qi++) {
      const cnt = await srv.client.call({ cmd: 'GetJobCounts', queue: `soak-q${qi}` });
      const c = (cnt.counts ?? cnt) as Record<string, number>;
      assert((c.waiting ?? 0) === 0 && (c.active ?? 0) === 0 && (c.delayed ?? 0) === 0,
        `Queue soak-q${qi} not fully drained: ${JSON.stringify(c)}`);
    }
    assert(dupCompletions === 0, `Duplicate completions detected: ${dupCompletions}`);
    assert(httpErr === 0 && httpOk > 1000, `HTTP errors=${httpErr}, ok=${httpOk}`);
    assert(completedIds.size + dlqIds.size === enqueuedIds.size,
      `Accounted ${completedIds.size}+${dlqIds.size} != enqueued ${enqueuedIds.size}`);
    assert(relayRecv === relaySent && relaySent > 0, `Relay loss: recv=${relayRecv} sent=${relaySent}`);
    assert(sseEvents > 0 && wsEvents > 0, `Live push streams missing: sse=${sseEvents} ws=${wsEvents}`);
    assert(flowsVerified >= 50, `Flows verified too low: ${flowsVerified}`);

    // Memory stability check (t>=15s steady state drift)
    const steady = rssSamples.filter((s) => s.sec >= 15);
    const rssStart = steady[0]?.rssMb ?? rssSamples[0]?.rssMb ?? 0;
    const rssEnd = steady[steady.length - 1]?.rssMb ?? 0;
    const rssDrift = Math.round((rssEnd - rssStart) * 100) / 100;
    const finalHs = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/heapstats`)).json()) as {
      collections?: Record<string, number>;
    };
    assert(
      rssDrift < 80,
      `RSS drift exceeded 80 MiB steady-state bound: ${rssStart} -> ${rssEnd} MiB (heapstats=${JSON.stringify(finalHs.collections)})`
    );

    // Verify /gc + /health + /prometheus
    const gcRes = await fetch(`http://127.0.0.1:${srv.httpPort}/gc`, { method: 'POST' });
    assert(gcRes.status === 200, 'POST /gc failed');
    const prom = await (await fetch(`http://127.0.0.1:${srv.httpPort}/prometheus`)).text();
    assert(prom.includes('xqueue_jobs_waiting') && prom.includes('# TYPE xqueue_'), 'Prometheus metric missing');

    pushLats.sort((a, b) => a - b);
    const summary = {
      enqueued: enqueuedIds.size,
      completed: completedIds.size,
      dlq: dlqIds.size,
      dupCompletions,
      httpOk,
      httpErr,
      flowsVerified,
      relayDelivered: `${relayRecv}/${relaySent}`,
      sseEvents,
      wsEvents,
      mcpOps,
      pushP50Ms: pct(pushLats, 50),
      pushP99Ms: pct(pushLats, 99),
      rssSteadyStartMb: rssStart,
      rssSteadyEndMb: rssEnd,
      rssDriftMb: rssDrift,
    };
    console.log('  PASS Phase 1+4:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(srv);
  }
}

async function phase2SqliteCrashRecovery(bin: string, tmpDir: string) {
  console.log(`\n=== [PHASE 2/5] SQLite WAL Durable + 2x Mid-Flight SIGKILL Crash Recovery (${PHASE2_SEC}s) ===`);
  const dbPath = join(tmpDir, 'soak-crash.db');
  const durableCommitted = new Set<string>();
  const completed = new Set<string>();
  let dupes = 0;

  for (let round = 1; round <= 2; round++) {
    const srv = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'sqlite', XQUEUE_DATA_PATH: dbPath });
    const stopAt = Date.now() + (PHASE2_SEC / 2) * 1000;
    const prod = new SoakClient();
    const worker = new SoakClient();
    await prod.connect(srv.tcpPort);
    await worker.connect(srv.tcpPort);

    let active = true;
    const pTask = (async () => {
      let i = 0;
      while (active && Date.now() < stopAt) {
        i++;
        const r = await prod.call({
          cmd: 'PUSH',
          queue: 'soak-sql',
          name: 'dur',
          data: { round, i },
          durable: true,
        });
        if (r.ok && typeof r.id === 'string') {
          durableCommitted.add(r.id);
        }
      }
    })();

    const wTask = (async () => {
      while (active && Date.now() < stopAt) {
        const r = await worker.call({ cmd: 'PULLB', queue: 'soak-sql', count: 10, owner: `sqlw-${round}`, timeout: 0 });
        if (!r.ok) break;
        const jobs = (r.jobs as Array<{ id: string }>) ?? [];
        const toks = (r.tokens as string[]) ?? [];
        if (jobs.length === 0) { await Bun.sleep(5); continue; }
        const ar = await worker.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks });
        if (ar.ok) {
          for (const j of jobs) completed.add(j.id);
        }
      }
    })();

    await Bun.sleep(Math.round((PHASE2_SEC / 2) * 1000));
    // Hard SIGKILL mid-flight!
    active = false;
    await stopBroker(srv, 'SIGKILL');
    prod.close();
    worker.close();
    await Promise.allSettled([pTask, wTask]);
    console.log(`  Crash #${round} SIGKILL injected (committed so far=${durableCommitted.size}, acked pre-kill=${completed.size})`);
  }

  // Final recovery boot: drain 100% of surviving durable jobs!
  const rec = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'sqlite', XQUEUE_DATA_PATH: dbPath });
  try {
    let drainedAfterCrash = 0;
    const postCrashCompleted = new Set<string>();
    while (true) {
      const r = await rec.client.call({ cmd: 'PULLB', queue: 'soak-sql', count: 50, owner: 'recover-w', timeout: 0 });
      assert(r.ok, `recovery PULLB failed: ${JSON.stringify(r)}`);
      const jobs = (r.jobs as Array<{ id: string }>) ?? [];
      const toks = (r.tokens as string[]) ?? [];
      if (jobs.length === 0) break;
      const ar = await rec.client.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks });
      assert(ar.ok, `recovery ACKB failed: ${JSON.stringify(ar)}`);
      for (const j of jobs) {
        if (postCrashCompleted.has(j.id)) dupes++;
        postCrashCompleted.add(j.id);
        completed.add(j.id);
        drainedAfterCrash++;
      }
    }
    // Verify EVERY SINGLE durable job committed before either SIGKILL is accounted for!
    let missing = 0;
    for (const id of durableCommitted) {
      if (!completed.has(id)) {
        const st = await rec.client.call({ cmd: 'GetState', id });
        if (st.state !== 'completed') missing++;
      }
    }
    assert(missing === 0, `Durable jobs lost after 2x SIGKILL: ${missing} / ${durableCommitted.size}`);
    assert(dupes === 0, `Duplicate recovery completions: ${dupes}`);
    const summary = {
      durableCommitted: durableCommitted.size,
      drainedAfterCrashes: drainedAfterCrash,
      missing,
      dupes,
      rssMb: readRssMb(rec.proc.pid!),
    };
    console.log('  PASS Phase 2:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(rec);
  }
}

async function phase3PostgresHaSoak(bin: string, pgUrl: string) {
  console.log(`\n=== [PHASE 3/5] PostgreSQL 19 Active-Active 2-Broker HA + Lease Fencing (${PHASE3_SEC}s) ===`);
  const ns = `soak_${Date.now()}`;
  const b1 = await spawnBroker(bin, {
    XQUEUE_STORAGE_DRIVER: 'postgres',
    XQUEUE_POSTGRES_URL: pgUrl,
    XQUEUE_POSTGRES_NAMESPACE: ns,
    XQUEUE_BROKER_ID: 'soak-broker-1',
  });
  const b2 = await spawnBroker(bin, {
    XQUEUE_STORAGE_DRIVER: 'postgres',
    XQUEUE_POSTGRES_URL: pgUrl,
    XQUEUE_POSTGRES_NAMESPACE: ns,
    XQUEUE_BROKER_ID: 'soak-broker-2',
  });

  const enqueued = new Set<string>();
  const completed = new Set<string>();
  const groupOrder = new Map<string, number>();
  let dupes = 0;
  let orderViolations = 0;

  try {
    // Enforce concurrency=1 per group so 4 concurrent HA workers preserve strict per-group FIFO order!
    for (let bi = 0; bi < 2; bi++) {
      for (let gIdx = 0; gIdx < 3; gIdx++) {
        const sr = await b1.client.call({
          cmd: 'SetGroupConcurrency',
          queue: 'pg-soak',
          groupId: `b${bi}-g${gIdx}`,
          concurrency: 1,
        });
        assert(sr.ok, `SetGroupConcurrency failed: ${JSON.stringify(sr)}`);
      }
    }
    const stopAt = Date.now() + PHASE3_SEC * 1000;
    let producersDone = false;

    // 2 producers hitting broker-1 and broker-2 simultaneously (grouped + ungrouped batches)
    const prods = [b1, b2].map(async (b, bi) => {
      const c = new SoakClient();
      await c.connect(b.tcpPort);
      let seq = 0;
      const gSeq = [0, 0, 0];
      try {
        while (Date.now() < stopAt) {
          seq++;
          if (seq % 4 === 0) {
            const gIdx = seq % 3;
            const gName = `b${bi}-g${gIdx}`;
            const mySeq = ++gSeq[gIdx];
            const r = await c.call({
              cmd: 'PUSH',
              queue: 'pg-soak',
              name: 'grp',
              groupId: gName,
              data: { gName, mySeq },
            });
            assert(r.ok && typeof r.id === 'string', `PG grouped PUSH failed: ${JSON.stringify(r)}`);
            enqueued.add(r.id as string);
          } else {
            const jobs = Array.from({ length: 25 }, (_, k) => ({ name: 'pg', data: { bi, seq, k } }));
            const r = await c.call({ cmd: 'PUSHB', queue: 'pg-soak', jobs });
            assert(r.ok && Array.isArray(r.ids), `PG PUSHB failed: ${JSON.stringify(r)}`);
            for (const id of r.ids as string[]) enqueued.add(id);
          }
        }
      } finally {
        c.close();
      }
    });

    // 4 workers (2 on broker-1, 2 on broker-2) draining concurrently via SKIP LOCKED!
    const workers = [b1, b1, b2, b2].map(async (b, wi) => {
      const w = new SoakClient();
      await w.connect(b.tcpPort);
      let idle = 0;
      try {
        while (true) {
          const r = await w.call({ cmd: 'PULLB', queue: 'pg-soak', count: 25, owner: `pgw-${wi}`, timeout: 0 });
          assert(r.ok, `PG PULLB failed: ${JSON.stringify(r)}`);
          const jobs = (r.jobs as Array<{ id: string; groupId?: string; data?: { gName?: string; mySeq?: number } }>) ?? [];
          const toks = (r.tokens as string[]) ?? [];
          if (jobs.length === 0) {
            if (producersDone) {
              idle++;
              if (idle > 30) break;
              await Bun.sleep(50);
            } else {
              await Bun.sleep(10);
            }
            continue;
          }
          idle = 0;
          for (const j of jobs) {
            if (j.data?.gName && typeof j.data.mySeq === 'number') {
              const prev = groupOrder.get(j.data.gName) ?? 0;
              if (j.data.mySeq < prev) orderViolations++;
              groupOrder.set(j.data.gName, j.data.mySeq);
            }
          }
          const ar = await w.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks });
          assert(ar.ok, `PG ACKB failed: ${JSON.stringify(ar)}`);
          for (const j of jobs) {
            if (completed.has(j.id)) dupes++;
            completed.add(j.id);
          }
        }
      } finally {
        w.close();
      }
    });

    await Promise.all(prods);
    producersDone = true;
    await Promise.all(workers);

    // Lease expiry + stale-token fencing check across the 2 HA brokers
    const fPush = await b1.client.call({ cmd: 'PUSH', queue: 'pg-fence', name: 'f', data: { x: 1 } });
    assert(fPush.ok, 'PG fence push');
    const fPull1 = await b1.client.call({ cmd: 'PULL', queue: 'pg-fence', owner: 'dead-w', lockTtl: 150, timeout: 500 });
    const fJob = fPull1.job as { id: string } | null;
    assert(fJob?.id === fPush.id, 'PG fence pull1');
    await Bun.sleep(600);
    // Broker 2 reclaims expired lease!
    const fPull2 = await b2.client.call({ cmd: 'PULL', queue: 'pg-fence', owner: 'live-w', lockTtl: 5000, timeout: 3000 });
    const fJob2 = fPull2.job as { id: string } | null;
    assert(fJob2?.id === fPush.id && fPull2.token !== fPull1.token, 'PG broker-2 failed to reclaim expired lease');
    const staleAck = await b1.client.call({ cmd: 'ACK', id: fPush.id, token: fPull1.token });
    assert(!staleAck.ok, `Stale token ACK should be rejected! got ${JSON.stringify(staleAck)}`);
    assert((await b2.client.call({ cmd: 'ACK', id: fPush.id, token: fPull2.token })).ok, 'Live token ACK failed');

    assert(dupes === 0, `PG HA duplicate completions: ${dupes}`);
    assert(completed.size === enqueued.size, `PG HA lost jobs: completed=${completed.size} != enqueued=${enqueued.size}`);
    assert(orderViolations === 0, `PG group FIFO violations: ${orderViolations}`);

    const summary = {
      enqueued: enqueued.size,
      completed: completed.size,
      dupes,
      orderViolations,
      leaseFencing: 'PASS',
      b1RssMb: readRssMb(b1.proc.pid!),
      b2RssMb: readRssMb(b2.proc.pid!),
    };
    console.log('  PASS Phase 3:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(b1);
    await stopBroker(b2);
  }
}

async function phase5ChurnDisconnectAndRateLimit(bin: string) {
  console.log('\n=== [PHASE 5/5] Connection Churn (200x), Mid-Flight Release & Rate-Limiter Accuracy ===');
  const srv = await spawnBroker(bin, {
    XQUEUE_STORAGE_DRIVER: 'memory',
    RATE_LIMIT_MAX_REQUESTS: '100',
    RATE_LIMIT_WINDOW_MS: '5000',
  });
  try {
    // 1. Exact sharded+batched rate-limiter accuracy test (pipeline 120 PUSHes -> EXACTLY 100 ok + 20 rate-limited!)
    const rlClient = new SoakClient();
    await rlClient.connect(srv.tcpPort);
    const replies = await Promise.all(
      Array.from({ length: 120 }, (_, i) =>
        rlClient.call({ cmd: 'PUSH', queue: 'soak-rl', name: 'r', data: { i } })
      )
    );
    const okCnt = replies.filter((r) => r.ok).length;
    const rlCnt = replies.filter((r) => !r.ok && String(r.error ?? '').includes('Rate limit')).length;
    rlClient.close();
    assert(okCnt === 100 && rlCnt === 20, `Rate limiter mismatch: ok=${okCnt}, rl=${rlCnt} (expected 100/20)`);

    // 2. Mid-flight disconnect release: pull 50 jobs on 10 sockets and abruptly destroy sockets without ACK!
    const churnHolders = await Promise.all(
      Array.from({ length: 10 }, async (_, i) => {
        const c = new SoakClient();
        await c.connect(srv.tcpPort);
        const r = await c.call({ cmd: 'PULLB', queue: 'soak-rl', count: 5, owner: `drop-${i}`, lockTtl: 60_000, timeout: 0 });
        assert(r.ok && ((r.jobs as unknown[])?.length ?? 0) === 5, `churn pull ${i} failed`);
        return c;
      })
    );
    for (const c of churnHolders) c.close();
    await Bun.sleep(300);

    // Every single one of the 100 jobs (including all 50 held by abruptly closed sockets) MUST be re-queued & drainable!
    const drain = new SoakClient();
    await drain.connect(srv.tcpPort);
    let drained = 0;
    while (drained < 100) {
      const r = await drain.call({ cmd: 'PULLB', queue: 'soak-rl', count: 50, owner: 'clean-w', timeout: 0 });
      const jobs = (r.jobs as Array<{ id: string }>) ?? [];
      const toks = (r.tokens as string[]) ?? [];
      if (jobs.length === 0) break;
      assert((await drain.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks })).ok, 'churn ack');
      drained += jobs.length;
    }
    drain.close();
    assert(drained === 100, `Mid-flight disconnect release failed: drained ${drained}/100`);

    // 3. 200 rapid TCP open/ping/close churn cycles
    for (let batch = 0; batch < 10; batch++) {
      await Promise.all(
        Array.from({ length: 20 }, async () => {
          const c = new SoakClient();
          await c.connect(srv.tcpPort);
          assert((await c.call({ cmd: 'Ping' })).ok, 'churn ping');
          c.close();
        })
      );
    }
    await Bun.sleep(200);
    const health = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/health`)).json()) as {
      ok: boolean;
      connections?: { tcp?: number };
    };
    assert(health.ok && (health.connections?.tcp ?? 0) <= 1, `Leaked TCP connections: ${JSON.stringify(health)}`);

    const summary = {
      rateLimiterExact: `${okCnt}/100 allowed, ${rlCnt}/20 rejected`,
      disconnectReleased: `${drained}/100`,
      churnConnections: 200,
      leakedTcpConns: health.connections?.tcp ?? 0,
      rssMb: readRssMb(srv.proc.pid!),
    };
    console.log('  PASS Phase 5:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(srv);
  }
}

async function main() {
  const bin = process.env.XQUEUE_BIN || './target/release/xqueue';
  const mcpBin = process.env.XQUEUE_MCP_BIN || './target/release/xqueue-mcp';
  const pgUrl = process.env.PG_SOAK_URL || '';
  const tmpDir = mkdtempSync(join(tmpdir(), 'xqueue-soak-'));
  const t0 = Date.now();
  try {
    const p1 = await phase1MemoryFullStack(bin, mcpBin);
    const p2 = await phase2SqliteCrashRecovery(bin, tmpDir);
    const p3 = pgUrl ? await phase3PostgresHaSoak(bin, pgUrl) : { skipped: 'PG_SOAK_URL not set' };
    const p5 = await phase5ChurnDisconnectAndRateLimit(bin);
    console.log('\n================ XQUEUE FULL SOAK TEST SUMMARY (JSON) ================');
    console.log(
      JSON.stringify(
        {
          totalDurationSec: Math.round((Date.now() - t0) / 100) / 10,
          phase1And4MemoryFullStackMcp: p1,
          phase2SqliteSigkillRecovery: p2,
          phase3Postgres19Ha: p3,
          phase5ChurnAndRateLimit: p5,
        },
        null,
        2
      )
    );
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

await main();
