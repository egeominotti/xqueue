/**
 * Destructive / Chaos Soak Verification Suite for `xqueue`.
 *
 * Intentionally attacks every subsystem with hostile inputs, repeated `SIGKILL` crashes,
 * 3-broker PostgreSQL 19 HA kill failover + DB session kills, concurrent hot queue mutations
 * (Pause/Resume/Drain/Obliterate/Clean/Limits), slow/dead push subscribers, and 400 MiB burst
 * memory spikes + 500x TCP RST churn.
 *
 * Usage:
 *   XQUEUE_BIN=./target/release/xqueue PG_SOAK_URL=postgres://... \
 *     PG_KILL_CMD="sudo docker exec -e PGPASSWORD=xqueue pg19 psql ..." \
 *     bun benches/soak_destructive.ts
 */

import { Database } from 'bun:sqlite';
import { execSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { connect, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { FlowProducer, RelayClient } from '../sdk/typescript/src/index.ts';
import {
  SoakClient,
  assert,
  pct,
  readRssMb,
  spawnBroker,
  stopBroker,
  type BrokerInstance,
} from './soak_helpers.ts';

function safeJson(v: unknown): string {
  return JSON.stringify(v, (_, x) => (typeof x === 'bigint' ? Number(x) : x));
}

function sendRawAndRst(port: number, payload: Buffer, delayMs = 2): Promise<void> {
  return new Promise((resolve) => {
    const s: Socket = connect({ host: '127.0.0.1', port });
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      resolve();
    };
    s.on('error', finish);
    s.on('close', finish);
    s.on('connect', () => {
      try {
        s.write(payload);
      } catch {
        // ignore write errors on fast close
      }
      setTimeout(() => {
        try {
          if (typeof s.resetAndDestroy === 'function') s.resetAndDestroy();
          else s.destroy();
        } catch {
          s.destroy();
        }
        finish();
      }, delayMs);
    });
  });
}

// ============================================================================
// CHAOS 1: Adversarial TCP + HTTP Fuzzing Under Live Production Traffic
// ============================================================================
async function chaos1ProtocolFuzzing(bin: string) {
  console.log('\n=== [CHAOS 1/5] Adversarial TCP/HTTP Fuzzing + Oversize/RST Under Live Traffic (20s) ===');
  const srv = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'memory' });
  const enqueued = new Set<string>();
  const completed = new Set<string>();
  let dupes = 0;
  let healthyHttpOk = 0;
  let healthyHttpErr = 0;
  let hostileTcpSent = 0;
  let hostileHttpSent = 0;

  try {
    const stopAt = Date.now() + 20_000;
    let producersDone = false;

    const prods = await Promise.all(
      Array.from({ length: 4 }, async () => { const c = new SoakClient(); await c.connect(srv.tcpPort); return c; })
    );
    const workers = await Promise.all(
      Array.from({ length: 4 }, async () => { const c = new SoakClient(); await c.connect(srv.tcpPort); return c; })
    );

    // Healthy TCP traffic
    const prodTasks = prods.map(async (c, pi) => {
      let seq = 0;
      while (Date.now() < stopAt) {
        seq++;
        const r = await c.call({ cmd: 'PUSH', queue: `fuzz-q${pi % 2}`, name: 'ok', data: { pi, seq } });
        assert(r.ok && typeof r.id === 'string', `Healthy PUSH failed during fuzzing: ${JSON.stringify(r)}`);
        enqueued.add(r.id as string);
      }
    });

    // Healthy HTTP traffic
    const healthyHttpTask = (async () => {
      const url = `http://127.0.0.1:${srv.httpPort}/queues/fuzz-q0/jobs`;
      while (Date.now() < stopAt) {
        const res = await fetch(url, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ name: 'http-ok', data: { t: Date.now() } }),
        });
        if (res.status === 200) {
          const b = (await res.json()) as { ok: boolean; id?: string };
          if (b.ok && b.id) { healthyHttpOk++; enqueued.add(b.id); continue; }
        }
        healthyHttpErr++;
      }
    })();

    // Hostile TCP fuzzer: oversize headers, truncated frames, garbage MsgPack, abrupt RST
    const hostileTcpTask = (async () => {
      const oversizeHdr = Buffer.alloc(16);
      oversizeHdr.writeUInt32BE(0x7fff_ffff, 0); // 2 GiB fake frame length!
      const badMsgpack = Buffer.from([0, 0, 0, 8, 0xc1, 0xff, 0x99, 0xde, 0xff, 0xff, 0x00, 0x01]);
      const truncHdr = Buffer.from([0x00, 0x01]); // 2-byte partial prefix
      const truncBody = Buffer.from([0, 0, 1, 0, 0x81, 0xa3, 0x63, 0x6d, 0x64]); // claims 256B, sends 5B
      const zeroLen = Buffer.from([0, 0, 0, 0]);
      const validUnknownCmd = (() => {
        const body = Buffer.from([0x81, 0xa3, 0x63, 0x6d, 0x64, 0xa7, 0x42, 0x41, 0x44, 0x43, 0x4d, 0x44, 0x31]);
        const b = Buffer.alloc(4 + body.length);
        b.writeUInt32BE(body.length, 0);
        body.copy(b, 4);
        return b;
      })();
      const payloads = [oversizeHdr, badMsgpack, truncHdr, truncBody, zeroLen, validUnknownCmd];

      while (Date.now() < stopAt) {
        await Promise.all(
          Array.from({ length: 12 }, async (_, i) => {
            const p = payloads[(hostileTcpSent + i) % payloads.length];
            hostileTcpSent++;
            await sendRawAndRst(srv.tcpPort, p, i % 3);
          })
        );
        await Bun.sleep(25);
      }
    })();

    // Hostile HTTP fuzzer: invalid JSON, path traversal, bad content-type, mid-body aborts
    // Sent to `fuzz-hostile` so fast-completing aborted pushes do not pollute `fuzz-q0` counts!
    const hostileHttpTask = (async () => {
      const base = `http://127.0.0.1:${srv.httpPort}`;
      const attacks = [
        () => fetch(`${base}/queues/fuzz-hostile/jobs`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{broken json' }),
        () => fetch(`${base}/queues/..%2F..%2Fetc/jobs`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' }),
        () => fetch(`${base}/queues/fuzz-hostile/jobs`, { method: 'POST', headers: { 'content-type': 'text/plain' }, body: '{"name":"x"}' }),
        () => fetch(`${base}/queues/%ZZ/jobs`, { method: 'GET' }),
        () => fetch(`${base}/jobs/nonexistent-id-123/ack`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{"token":"bad"}' }),
        () => {
          const ac = new AbortController();
          setTimeout(() => ac.abort(), 1);
          return fetch(`${base}/queues/fuzz-hostile/jobs`, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ name: 'abort', data: { blob: 'x'.repeat(200_000) } }),
            signal: ac.signal,
          });
        },
      ];
      while (Date.now() < stopAt) {
        await Promise.allSettled(
          attacks.map((fn) => {
            hostileHttpSent++;
            return fn().then((r) => r.arrayBuffer().catch(() => null)).catch(() => null);
          })
        );
        await Bun.sleep(20);
      }
    })();

    // Healthy workers draining fuzz-q0..1
    const workerTasks = workers.map(async (w, wi) => {
      let idle = 0;
      while (true) {
        let got = false;
        for (let qi = 0; qi < 2; qi++) {
          const r = await w.call({ cmd: 'PULLB', queue: `fuzz-q${(wi + qi) % 2}`, count: 25, owner: `fw-${wi}`, timeout: 0 });
          assert(r.ok, `Worker PULLB failed during fuzzing: ${JSON.stringify(r)}`);
          const jobs = (r.jobs as Array<{ id: string }>) ?? [];
          const toks = (r.tokens as string[]) ?? [];
          if (jobs.length === 0) continue;
          got = true;
          const ar = await w.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks });
          assert(ar.ok, `Worker ACKB failed during fuzzing: ${JSON.stringify(ar)}`);
          for (const j of jobs) {
            if (completed.has(j.id)) dupes++;
            completed.add(j.id);
          }
        }
        if (got) idle = 0;
        else if (producersDone) { if (++idle > 30) break; await Bun.sleep(25); }
        else await Bun.sleep(2);
      }
    });

    await Promise.all([...prodTasks, healthyHttpTask, hostileTcpTask, hostileHttpTask]);
    producersDone = true;
    await Promise.all(workerTasks);
    for (const c of prods) c.close();
    for (const w of workers) w.close();
    await Bun.sleep(300);

    assert(srv.proc.exitCode === null, 'Broker crashed during protocol fuzzing!');
    assert(dupes === 0, `Duplicate completions during fuzzing: ${dupes}`);
    assert(completed.size === enqueued.size, `Job loss during fuzzing: completed=${completed.size} != enqueued=${enqueued.size}`);
    assert(healthyHttpErr === 0 && healthyHttpOk > 200, `Healthy HTTP errors=${healthyHttpErr}, ok=${healthyHttpOk}`);

    const health = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/health`)).json()) as {
      ok: boolean;
      connections?: { tcp?: number };
    };
    assert(health.ok && (health.connections?.tcp ?? 0) <= 1, `Leaked TCP connections after fuzzing: ${JSON.stringify(health)}`);

    const summary = {
      hostileTcpAttacks: hostileTcpSent,
      hostileHttpAttacks: hostileHttpSent,
      healthyCompleted: completed.size,
      healthyHttpOk,
      dupes,
      leakedTcpConns: health.connections?.tcp ?? 0,
      rssMb: readRssMb(srv.proc.pid!),
    };
    console.log('  PASS Chaos 1:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(srv);
  }
}

// ============================================================================
// CHAOS 2: 5x Consecutive SIGKILL Storm on SQLite WAL + Integrity Check
// ============================================================================
async function chaos2SqliteKillStorm(bin: string, tmpDir: string) {
  console.log('\n=== [CHAOS 2/5] 5x Consecutive SIGKILL Storm on SQLite WAL (Durable + Flows + DLQ + Integrity Check) ===');
  const dbPath = join(tmpDir, 'chaos-sqlite.db');
  const durableCommitted = new Set<string>();
  const dlqCommitted = new Set<string>();
  const preKillAcked = new Set<string>();
  let integrityChecksPassed = 0;

  for (let round = 1; round <= 5; round++) {
    const srv = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'sqlite', XQUEUE_DATA_PATH: dbPath });
    const prods = await Promise.all(
      Array.from({ length: 3 }, async () => { const c = new SoakClient(); await c.connect(srv.tcpPort); return c; })
    );
    const workers = await Promise.all(
      Array.from({ length: 3 }, async () => { const c = new SoakClient(); await c.connect(srv.tcpPort); return c; })
    );
    const flowProd = new FlowProducer({ connection: { host: '127.0.0.1', port: srv.tcpPort } });

    let running = true;
    const pTasks = prods.map(async (c, pi) => {
      let i = 0;
      while (running) {
        i++;
        const isDlq = i % 25 === 0;
        const r = await c.call({
          cmd: 'PUSH',
          queue: 'chaos-sql',
          name: isDlq ? 'fail-hard' : 'dur',
          data: { round, pi, i },
          durable: true,
          maxAttempts: isDlq ? 1 : 3,
        });
        if (r.ok && typeof r.id === 'string') {
          durableCommitted.add(r.id);
        }
      }
    });

    const fTask = (async () => {
      let fi = 0;
      while (running && fi < 20) {
        fi++;
        try {
          const tree = await flowProd.add({
            name: 'fp',
            queueName: 'chaos-sql-flow',
            data: { round, fi },
            opts: { durable: true },
            children: [{ name: 'fc', queueName: 'chaos-sql-flow', data: { round, fi }, opts: { durable: true } }],
          });
          durableCommitted.add(tree.job.id);
          durableCommitted.add(tree.children![0].job.id);
        } catch {
          break;
        }
      }
    })();

    const wTasks = workers.map(async (w, wi) => {
      while (running) {
        const r = await w.call({ cmd: 'PULLB', queue: 'chaos-sql', count: 10, owner: `cw-${round}-${wi}`, timeout: 0 });
        if (!r.ok) break;
        const jobs = (r.jobs as Array<{ id: string; name: string }>) ?? [];
        const toks = (r.tokens as string[]) ?? [];
        if (jobs.length === 0) { await Bun.sleep(5); continue; }
        const ackIds: string[] = [];
        const ackToks: string[] = [];
        for (let k = 0; k < jobs.length; k++) {
          if (jobs[k].name === 'fail-hard') {
            const fr = await w.call({ cmd: 'FAIL', id: jobs[k].id, token: toks[k], error: 'hard', unrecoverable: true });
            if (fr.ok) dlqCommitted.add(jobs[k].id);
          } else {
            ackIds.push(jobs[k].id);
            ackToks.push(toks[k]);
          }
        }
        if (ackIds.length > 0) {
          const ar = await w.call({ cmd: 'ACKB', ids: ackIds, tokens: ackToks });
          if (ar.ok) for (const id of ackIds) preKillAcked.add(id);
        }
      }
    });

    await Bun.sleep(4500);
    running = false;
    await stopBroker(srv, 'SIGKILL');
    flowProd.close();
    for (const c of prods) c.close();
    for (const w of workers) w.close();
    await Promise.allSettled([...pTasks, fTask, ...wTasks]);

    // Verify real SQLite database file integrity right after SIGKILL (replays WAL cleanly)!
    const db = new Database(dbPath);
    const row = db.query('PRAGMA integrity_check').get() as { integrity_check: string } | null;
    db.close();
    assert(row?.integrity_check === 'ok', `SQLite integrity_check failed after SIGKILL #${round}: ${JSON.stringify(row)}`);
    integrityChecksPassed++;
    console.log(`  SIGKILL #${round}/5 + PRAGMA integrity_check=ok (committed=${durableCommitted.size}, preKillAcked=${preKillAcked.size})`);
  }

  // Final 6th boot: drain ALL surviving durable jobs & flows!
  const rec = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'sqlite', XQUEUE_DATA_PATH: dbPath });
  try {
    const postCrashDone = new Set<string>();
    let postCrashDupes = 0;

    for (const q of ['chaos-sql', 'chaos-sql-flow']) {
      // Promote any active jobs recovered with backoff delay, then drain until all buckets hit 0!
      const drainDeadline = Date.now() + 30_000;
      while (Date.now() < drainDeadline) {
        const r = await rec.client.call({ cmd: 'PULLB', queue: q, count: 50, owner: 'rec-w', timeout: 0 });
        assert(r.ok, `Recovery PULLB failed on ${q}: ${JSON.stringify(r)}`);
        const jobs = (r.jobs as Array<{ id: string; name: string }>) ?? [];
        const toks = (r.tokens as string[]) ?? [];
        if (jobs.length === 0) {
          const cnt = await rec.client.call({ cmd: 'GetJobCounts', queue: q });
          const c = (cnt.counts ?? cnt) as Record<string, number>;
          if ((c.delayed ?? 0) > 0) {
            await rec.client.call({ cmd: 'PromoteJobs', queue: q, count: 1000 });
            continue;
          }
          if ((c.waiting ?? 0) === 0 && (c.active ?? 0) === 0 && (c.delayed ?? 0) === 0 && (c['waiting-children'] ?? 0) === 0) {
            break;
          }
          await Bun.sleep(25);
          continue;
        }
        const ackIds: string[] = [];
        const ackToks: string[] = [];
        for (let k = 0; k < jobs.length; k++) {
          if (jobs[k].name === 'fail-hard') {
            assert((await rec.client.call({ cmd: 'FAIL', id: jobs[k].id, token: toks[k], error: 'hard', unrecoverable: true })).ok, 'rec fail');
            dlqCommitted.add(jobs[k].id);
          } else {
            ackIds.push(jobs[k].id);
            ackToks.push(toks[k]);
          }
        }
        if (ackIds.length > 0) {
          assert((await rec.client.call({ cmd: 'ACKB', ids: ackIds, tokens: ackToks })).ok, 'rec ackb');
          for (const id of ackIds) {
            if (postCrashDone.has(id)) postCrashDupes++;
            postCrashDone.add(id);
            preKillAcked.add(id);
          }
        }
      }
    }

    // Verify 100% of committed durable jobs survived all 5 SIGKILLs!
    let missing = 0;
    const missingStates: Record<string, number> = {};
    for (const id of durableCommitted) {
      if (!preKillAcked.has(id) && !dlqCommitted.has(id)) {
        const st = await rec.client.call({ cmd: 'GetState', id });
        const s = String(st.state ?? 'none');
        if (s !== 'completed' && s !== 'failed') {
          missing++;
          missingStates[s] = (missingStates[s] ?? 0) + 1;
        }
      }
    }
    assert(
      missing === 0,
      `Durable jobs lost across 5x SIGKILL storm: ${missing} / ${durableCommitted.size} (states=${JSON.stringify(missingStates)})`
    );
    assert(postCrashDupes === 0, `Post-crash duplicate completions: ${postCrashDupes}`);

    const summary = {
      sigkills: 5,
      integrityChecksPassed,
      durableCommitted: durableCommitted.size,
      recoveredPostCrash: postCrashDone.size,
      dlqCount: dlqCommitted.size,
      missing,
      postCrashDupes,
      rssMb: readRssMb(rec.proc.pid!),
    };
    console.log('  PASS Chaos 2:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(rec);
  }
}

// ============================================================================
// CHAOS 3: PG19 3-Broker HA Split-Brain + Chain SIGKILL + pg_terminate_backend
// ============================================================================
async function chaos3PostgresHaKillFailover(bin: string, pgUrl: string, pgKillCmd: string) {
  console.log('\n=== [CHAOS 3/5] PG19 3-Broker HA + Chain SIGKILL Failover + pg_terminate_backend (30s) ===');
  const ns = `chaos_pg_${Date.now()}`;
  const spawnPgBroker = (id: string) =>
    spawnBroker(bin, {
      XQUEUE_STORAGE_DRIVER: 'postgres',
      XQUEUE_POSTGRES_URL: pgUrl,
      XQUEUE_POSTGRES_NAMESPACE: ns,
      XQUEUE_BROKER_ID: id,
    });

  let b1 = await spawnPgBroker('ha-b1');
  let b2 = await spawnPgBroker('ha-b2');
  let b3 = await spawnPgBroker('ha-b3');
  const liveBrokers: Array<{ id: string; inst: BrokerInstance | null }> = [
    { id: 'ha-b1', inst: b1 },
    { id: 'ha-b2', inst: b2 },
    { id: 'ha-b3', inst: b3 },
  ];

  const enqueued = new Set<string>();
  const completed = new Set<string>();
  const groupOrder = new Map<string, number>();
  let dupes = 0;
  let orderViolations = 0;
  let pgKillsRun = 0;

  const pickLivePort = (preferred: number): number => {
    for (let k = 0; k < 3; k++) {
      const b = liveBrokers[(preferred + k) % 3].inst;
      if (b && b.proc.exitCode === null) return b.tcpPort;
    }
    throw new Error('No live PG HA brokers remaining!');
  };

  try {
    for (let bi = 0; bi < 3; bi++) {
      for (let gi = 0; gi < 2; gi++) {
        const sr = await b1.client.call({
          cmd: 'SetGroupConcurrency',
          queue: 'pg-chaos',
          groupId: `g${bi}-${gi}`,
          concurrency: 1,
        });
        assert(sr.ok, `SetGroupConcurrency failed: ${JSON.stringify(sr)}`);
      }
    }

    const stopAt = Date.now() + 20_000;
    let producersDone = false;

    // 3 failover-capable producers
    const prods = [0, 1, 2].map(async (pi) => {
      let c = new SoakClient();
      await c.connect(pickLivePort(pi));
      let seq = 0;
      const gSeq = [0, 0];
      try {
        while (Date.now() < stopAt) {
          seq++;
          if (c.closed) {
            await Bun.sleep(50);
            c = new SoakClient();
            try { await c.connect(pickLivePort(pi)); } catch { continue; }
          }
          if (seq % 3 === 0) {
            const gi = seq % 2;
            const gName = `g${pi}-${gi}`;
            const nextSeq = gSeq[gi] + 1;
            const r = await c.call({
              cmd: 'PUSH',
              queue: 'pg-chaos',
              name: 'grp',
              groupId: gName,
              data: { gName, mySeq: nextSeq },
            });
            if (r.ok && typeof r.id === 'string') {
              gSeq[gi] = nextSeq;
              enqueued.add(r.id);
            } else {
              c.close();
            }
          } else {
            const jobs = Array.from({ length: 15 }, (_, k) => ({ name: 'pg', data: { pi, seq, k } }));
            const r = await c.call({ cmd: 'PUSHB', queue: 'pg-chaos', jobs });
            if (r.ok && Array.isArray(r.ids)) {
              for (const id of r.ids as string[]) enqueued.add(id);
            } else {
              c.close();
            }
          }
        }
      } finally {
        c.close();
      }
    });

    // 6 failover-capable workers with short lockTtl (500ms) so killed-broker leases reclaim quickly
    const workers = [0, 1, 2, 3, 4, 5].map(async (wi) => {
      let w = new SoakClient();
      await w.connect(pickLivePort(wi % 3));
      let idle = 0;
      try {
        while (true) {
          if (w.closed) {
            await Bun.sleep(50);
            w = new SoakClient();
            try { await w.connect(pickLivePort(wi % 3)); } catch { continue; }
          }
          const r = await w.call({
            cmd: 'PULLB',
            queue: 'pg-chaos',
            count: 20,
            owner: `haw-${wi}`,
            lockTtl: 600,
            timeout: 0,
          });
          if (!r.ok) { w.close(); continue; }
          const jobs = (r.jobs as Array<{ id: string; data?: { gName?: string; mySeq?: number } }>) ?? [];
          const toks = (r.tokens as string[]) ?? [];
          if (jobs.length === 0) {
            if (producersDone) {
              if (++idle > 65) break;
              await Bun.sleep(60);
            } else {
              await Bun.sleep(15);
            }
            continue;
          }
          idle = 0;
          // Check strict per-group FIFO before ACKB (with group concurrency=1, seq N+1 cannot be
          // pulled until seq N is ACKed, eliminating client-side TCP-reply reordering races).
          for (const j of jobs) {
            if (j.data?.gName && typeof j.data.mySeq === 'number') {
              const prev = groupOrder.get(j.data.gName) ?? 0;
              if (j.data.mySeq < prev) orderViolations++;
              groupOrder.set(j.data.gName, j.data.mySeq);
            }
          }
          const ar = await w.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks });
          if (!ar.ok) {
            // Broker may have been SIGKILLed or PG conn terminated mid-ACK; lease expiry will reclaim!
            w.close();
            continue;
          }
          const arData = ar.data as { ignoredIds?: string[] } | undefined;
          const ignored = new Set<string>(arData?.ignoredIds ?? (ar.ignoredIds as string[]) ?? []);
          for (const j of jobs) {
            if (ignored.has(j.id)) continue;
            if (completed.has(j.id)) dupes++;
            completed.add(j.id);
          }
        }
      } finally {
        w.close();
      }
    });

    // Chaos conductor: SIGKILL b2 -> pg_terminate_backend -> reboot b2 -> SIGKILL b1!
    const chaosActor = (async () => {
      await Bun.sleep(5000);
      console.log('  [PG Chaos] Injecting SIGKILL on broker ha-b2 mid-flight...');
      liveBrokers[1].inst = null;
      await stopBroker(b2, 'SIGKILL');

      await Bun.sleep(4000);
      if (pgKillCmd) {
        console.log('  [PG Chaos] Terminating live PostgreSQL backend connections mid-flight...');
        try { execSync(pgKillCmd, { stdio: 'ignore' }); pgKillsRun++; } catch { /* ignore */ }
      }

      await Bun.sleep(3000);
      console.log('  [PG Chaos] Rebooting ha-b2 into live cluster, then SIGKILLing ha-b1...');
      b2 = await spawnPgBroker('ha-b2');
      liveBrokers[1].inst = b2;
      await Bun.sleep(2000);
      liveBrokers[0].inst = null;
      await stopBroker(b1, 'SIGKILL');
    })();

    await Promise.all([...prods, chaosActor]);
    producersDone = true;
    await Promise.all(workers);

    // Verify zero remaining jobs in PG (and every single enqueued job reached completed!)
    let missing = 0;
    for (const id of enqueued) {
      if (!completed.has(id)) {
        const st = await b3.client.call({ cmd: 'GetState', id });
        if (st.state !== 'completed') missing++;
      }
    }
    assert(missing === 0, `PG HA lost jobs during broker kill storm: missing=${missing}/${enqueued.size}`);
    assert(dupes === 0, `PG HA duplicate completions: ${dupes}`);
    assert(orderViolations === 0, `PG HA group FIFO violations during failover: ${orderViolations}`);

    const summary = {
      enqueued: enqueued.size,
      completed: completed.size,
      brokersKilled: 2,
      pgBackendKills: pgKillsRun,
      missing,
      dupes,
      orderViolations,
      b2RssMb: readRssMb(b2.proc.pid!),
      b3RssMb: readRssMb(b3.proc.pid!),
    };
    console.log('  PASS Chaos 3:', JSON.stringify(summary));
    return summary;
  } finally {
    await Promise.allSettled(
      liveBrokers.filter((x) => x.inst !== null).map((x) => stopBroker(x.inst!))
    );
  }
}

// ============================================================================
// CHAOS 4: Concurrent Hot Queue Mutation Storm + Anti-Deadlock Watchdog
// ============================================================================
async function chaos4MutationDeadlockStorm(bin: string) {
  console.log('\n=== [CHAOS 4/5] Concurrent Hot Queue Mutation Storm (Pause/Drain/Obliterate/Limits) + Deadlock Watchdog (20s) ===');
  const srv = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'memory' });
  const pingLats: number[] = [];
  let mutationsApplied = 0;
  let workerOps = 0;

  try {
    const stopAt = Date.now() + 20_000;
    let stopWatchdog = false;

    // Anti-deadlock Ping watchdog every 100ms
    const watchdog = (async () => {
      const wc = new SoakClient();
      await wc.connect(srv.tcpPort);
      try {
        while (!stopWatchdog) {
          const t0 = performance.now();
          const r = await Promise.race([
            wc.call({ cmd: 'Ping' }),
            Bun.sleep(2000).then(() => ({ ok: false, error: 'DEADLOCK_PING_TIMEOUT' })),
          ]);
          const ms = performance.now() - t0;
          pingLats.push(ms);
          if (!r.ok || ms >= 1500) {
            assert(false, `Watchdog detected stall/deadlock: ms=${ms.toFixed(1)} resp=${safeJson(r)}`);
          }
          await Bun.sleep(80);
        }
      } finally {
        wc.close();
      }
    })();

    // 4 producers hammering chaos-m0..3 with mixed primitives
    const prods = Array.from({ length: 4 }, async (_, pi) => {
      const c = new SoakClient();
      await c.connect(srv.tcpPort);
      let seq = 0;
      try {
        while (Date.now() < stopAt) {
          seq++;
          const q = `chaos-m${(pi + seq) % 4}`;
          await c.call({
            cmd: 'PUSH',
            queue: q,
            name: 'mut',
            data: { pi, seq },
            priority: seq % 5,
            ...(seq % 4 === 0 ? { delay: 30 } : {}),
            ...(seq % 5 === 0 ? { groupId: `mg-${seq % 3}` } : {}),
            ...(seq % 7 === 0 ? { uniqueKey: `uk-${seq % 40}` } : {}),
          });
        }
      } finally {
        c.close();
      }
    });

    // 4 workers exercising PULLB, Progress, ExtendLock, ACKB, FAIL
    const workers = Array.from({ length: 4 }, async (_, wi) => {
      const w = new SoakClient();
      await w.connect(srv.tcpPort);
      try {
        while (Date.now() < stopAt) {
          const q = `chaos-m${wi}`;
          const r = await w.call({ cmd: 'PULLB', queue: q, count: 10, owner: `mw-${wi}`, timeout: 0 });
          const jobs = (r.jobs as Array<{ id: string }>) ?? [];
          const toks = (r.tokens as string[]) ?? [];
          if (jobs.length === 0) { await Bun.sleep(5); continue; }
          workerOps += jobs.length;
          if (jobs.length >= 2) {
            await w.call({ cmd: 'Progress', id: jobs[0].id, progress: 50 });
            await w.call({ cmd: 'ExtendLock', id: jobs[0].id, token: toks[0], duration: 5000 });
            await w.call({ cmd: 'FAIL', id: jobs[jobs.length - 1].id, token: toks[jobs.length - 1], error: 'mut-fail' });
          }
          await w.call({
            cmd: 'ACKB',
            ids: jobs.slice(0, Math.max(1, jobs.length - 1)).map((j) => j.id),
            tokens: toks.slice(0, Math.max(1, jobs.length - 1)),
          });
        }
      } finally {
        w.close();
      }
    });

    // 2 chaotic admin mutators hammering destructive admin verbs simultaneously!
    const mutators = [0, 1].map(async (mi) => {
      const m = new SoakClient();
      await m.connect(srv.tcpPort);
      let step = 0;
      try {
        while (Date.now() < stopAt) {
          const q = `chaos-m${(mi + step) % 4}`;
          const op = step % 10;
          step++;
          switch (op) {
            case 0: await m.call({ cmd: 'Pause', queue: q }); break;
            case 1: await m.call({ cmd: 'Resume', queue: q }); break;
            case 2: await m.call({ cmd: 'RateLimit', queue: q, limit: 500 }); break;
            case 3: await m.call({ cmd: 'RateLimitClear', queue: q }); break;
            case 4: await m.call({ cmd: 'SetConcurrency', queue: q, limit: 4 }); break;
            case 5: await m.call({ cmd: 'ClearConcurrency', queue: q }); break;
            case 6: await m.call({ cmd: 'Clean', queue: q, grace: 0, state: 'completed', limit: 200 }); break;
            case 7: await m.call({ cmd: 'RetryDlq', queue: q, count: 10 }); break;
            case 8: await m.call({ cmd: 'Drain', queue: q }); break;
            case 9: await m.call({ cmd: 'Obliterate', queue: q, force: true }); break;
          }
          mutationsApplied++;
          await Bun.sleep(50);
        }
      } finally {
        m.close();
      }
    });

    await Promise.all([...prods, ...workers, ...mutators]);
    stopWatchdog = true;
    await watchdog;

    // Cleanly reset & verify broker state consistency
    for (let qi = 0; qi < 4; qi++) {
      const q = `chaos-m${qi}`;
      await srv.client.call({ cmd: 'RateLimitClear', queue: q });
      await srv.client.call({ cmd: 'ClearConcurrency', queue: q });
      await srv.client.call({ cmd: 'Resume', queue: q });
      await srv.client.call({ cmd: 'Obliterate', queue: q, force: true });
      const cnt = await srv.client.call({ cmd: 'GetJobCounts', queue: q });
      const c = (cnt.counts ?? cnt) as Record<string, number>;
      assert((c.waiting ?? 0) === 0 && (c.active ?? 0) === 0 && (c.delayed ?? 0) === 0,
        `Queue ${q} inconsistent after chaos reset: ${safeJson(c)}`);
    }

    const hs = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/heapstats`)).json()) as {
      collections: Record<string, number>;
    };
    assert(hs.collections.jobIndex <= 50_500, `jobIndex leaked during mutation storm: ${hs.collections.jobIndex}`);
    assert(hs.collections.processingTotal === 0, `Phantom active jobs left: ${hs.collections.processingTotal}`);

    pingLats.sort((a, b) => a - b);
    const summary = {
      mutationsApplied,
      workerOps,
      watchdogPings: pingLats.length,
      watchdogP99Ms: pct(pingLats, 99),
      watchdogMaxMs: Math.round((pingLats[pingLats.length - 1] ?? 0) * 100) / 100,
      jobIndexAfter: hs.collections.jobIndex,
      rssMb: readRssMb(srv.proc.pid!),
    };
    console.log('  PASS Chaos 4:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(srv);
  }
}

// ============================================================================
// CHAOS 5: 100k x 4KiB Burst + Slow/Dead SSE/WS/Relay Subscribers + 500x RST + /gc
// ============================================================================
async function chaos5BurstBackpressureAndReclaim(bin: string) {
  console.log('\n=== [CHAOS 5/5] 100k x 4KiB Burst + Slow/Dead SSE/WS/Relay + 500x TCP RST + /gc Reclaim ===');
  const srv = await spawnBroker(bin, { XQUEUE_STORAGE_DRIVER: 'memory' });
  const bigPayload = 'X'.repeat(4000); // ~4 KiB per job -> ~400 MiB raw burst!
  const TOTAL_JOBS = 100_000;
  const BATCH = 100;
  const PRODS = 8;

  try {
    // 15 slow/abruptly-aborted SSE clients + 15 dead WS clients + 4 Relay subscribers
    const sseAborts = Array.from({ length: 15 }, () => new AbortController());
    const sseTasks = sseAborts.map((ac, i) =>
      fetch(`http://127.0.0.1:${srv.httpPort}/events/queues/burst-q${i % 4}`, { signal: ac.signal })
        .then(async (r) => {
          // Intentionally stall before aborting mid-burst to test non-blocking broadcast lag!
          await Bun.sleep(800 + i * 50);
          ac.abort();
          await r.body?.cancel().catch(() => {});
        })
        .catch(() => {})
    );

    const wsClients: WebSocket[] = [];
    for (let i = 0; i < 15; i++) {
      const ws = new WebSocket(`ws://127.0.0.1:${srv.httpPort}/ws/queues/burst-q${i % 4}`);
      wsClients.push(ws);
    }
    const relPub = new RelayClient({ connection: { host: '127.0.0.1', port: srv.tcpPort }, namespace: 'burst', name: 'bp' });
    const relSub = new RelayClient({ connection: { host: '127.0.0.1', port: srv.tcpPort }, namespace: 'burst', name: 'bs' });
    await Promise.all([relPub.waitUntilReady(), relSub.waitUntilReady()]);
    await relSub.subscribe('b.>', () => {});

    // Burst-enqueue 100,000 x 4KiB jobs (while killing WS clients halfway!)
    const batchesPerProd = Math.floor(TOTAL_JOBS / BATCH / PRODS);
    const actualTotal = batchesPerProd * BATCH * PRODS;
    const tEnq0 = performance.now();
    await Promise.all(
      Array.from({ length: PRODS }, async (_, pi) => {
        const c = new SoakClient();
        await c.connect(srv.tcpPort);
        const q = `burst-q${pi % 4}`;
        try {
          for (let b = 0; b < batchesPerProd; b++) {
            const jobs = Array.from({ length: BATCH }, (_, k) => ({
              name: 'big',
              data: { pi, b, k, pad: bigPayload },
            }));
            const r = await c.call({ cmd: 'PUSHB', queue: q, jobs });
            assert(r.ok && (r.ids as string[]).length === BATCH, `Burst PUSHB failed: ${JSON.stringify(r)}`);
            if (pi === 0 && b === Math.floor(batchesPerProd / 2)) {
              for (const ws of wsClients) { try { ws.close(); } catch {} }
              for (let k = 0; k < 200; k++) await relPub.publish('b.flood', { k, pad: bigPayload });
            }
          }
        } finally {
          c.close();
        }
      })
    );
    const enqSec = (performance.now() - tEnq0) / 1000;
    const peakRssMb = readRssMb(srv.proc.pid!);
    console.log(`  Burst enqueued ${actualTotal} x 4KiB jobs in ${enqSec.toFixed(2)}s (peak RSS=${peakRssMb} MiB)`);

    // Drain all 100,000 jobs across 8 workers
    let drained = 0;
    let dupes = 0;
    const seen = new Set<string>();
    const tDr0 = performance.now();
    await Promise.all(
      Array.from({ length: 8 }, async (_, wi) => {
        const w = new SoakClient();
        await w.connect(srv.tcpPort);
        try {
          let empty = 0;
          while (empty < 8) {
            let got = false;
            for (let qi = 0; qi < 4; qi++) {
              const r = await w.call({ cmd: 'PULLB', queue: `burst-q${(wi + qi) % 4}`, count: 50, owner: `bw-${wi}`, timeout: 0 });
              assert(r.ok, `Burst PULLB failed`);
              const jobs = (r.jobs as Array<{ id: string }>) ?? [];
              const toks = (r.tokens as string[]) ?? [];
              if (jobs.length === 0) continue;
              got = true;
              const ar = await w.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens: toks });
              assert(ar.ok, `Burst ACKB failed`);
              for (const j of jobs) {
                if (seen.has(j.id)) dupes++;
                seen.add(j.id);
                drained++;
              }
            }
            if (got) empty = 0;
            else { empty++; await Bun.sleep(5); }
          }
        } finally {
          w.close();
        }
      })
    );
    const drainSec = (performance.now() - tDr0) / 1000;

    await Promise.allSettled(sseTasks);
    await Promise.all([relPub.close(), relSub.close()]);

    // 500x rapid TCP RST churn
    const partial = Buffer.from([0, 0, 0, 20, 0x81, 0xa3, 0x63]);
    for (let round = 0; round < 20; round++) {
      await Promise.all(Array.from({ length: 25 }, () => sendRawAndRst(srv.tcpPort, partial, 1)));
    }
    await Bun.sleep(300);

    // Trigger /gc memory compaction & verify bounded collections + reclaimed RSS!
    const gcRes = await fetch(`http://127.0.0.1:${srv.httpPort}/gc`, { method: 'POST' });
    assert(gcRes.status === 200, 'POST /gc failed');
    await Bun.sleep(500);
    const postGcRssMb = readRssMb(srv.proc.pid!);
    const hs = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/heapstats`)).json()) as {
      collections: Record<string, number>;
    };
    const health = (await (await fetch(`http://127.0.0.1:${srv.httpPort}/health`)).json()) as {
      ok: boolean;
      connections?: { tcp?: number };
    };

    assert(drained === actualTotal, `Burst drain mismatch: drained=${drained} != ${actualTotal}`);
    assert(dupes === 0, `Burst duplicate completions: ${dupes}`);
    assert(hs.collections.queuedTotal === 0 && hs.collections.processingTotal === 0,
      `Residual live jobs after burst drain: ${JSON.stringify(hs.collections)}`);
    assert(hs.collections.jobIndex <= 50_500 && hs.collections.completedJobs <= 50_000,
      `Bounded collection exceeded after 100k burst: ${JSON.stringify(hs.collections)}`);
    assert(health.ok && (health.connections?.tcp ?? 0) <= 1,
      `Leaked TCP connections after 500x RST churn: ${JSON.stringify(health)}`);
    assert(postGcRssMb < peakRssMb * 0.75,
      `RSS did not reclaim after 400MiB burst drain + /gc: peak=${peakRssMb}MiB postGc=${postGcRssMb}MiB`);

    const summary = {
      jobs: actualTotal,
      enqueueRatePerSec: Math.round(actualTotal / enqSec),
      drainRatePerSec: Math.round(actualTotal / drainSec),
      dupes,
      rstChurnConns: 500,
      leakedTcpConns: health.connections?.tcp ?? 0,
      peakRssMb,
      postGcRssMb,
      reclaimedMb: Math.round((peakRssMb - postGcRssMb) * 100) / 100,
      jobIndexAfter: hs.collections.jobIndex,
      completedJobsAfter: hs.collections.completedJobs,
    };
    console.log('  PASS Chaos 5:', JSON.stringify(summary));
    return summary;
  } finally {
    await stopBroker(srv);
  }
}

async function main() {
  const bin = process.env.XQUEUE_BIN || './target/release/xqueue';
  const pgUrl = process.env.PG_SOAK_URL || '';
  const pgKillCmd = process.env.PG_KILL_CMD || '';
  const tmpDir = mkdtempSync(join(tmpdir(), 'xqueue-chaos-'));
  const t0 = Date.now();
  try {
    const c1 = await chaos1ProtocolFuzzing(bin);
    const c2 = await chaos2SqliteKillStorm(bin, tmpDir);
    const c3 = pgUrl
      ? await chaos3PostgresHaKillFailover(bin, pgUrl, pgKillCmd)
      : { skipped: 'PG_SOAK_URL not set' };
    const c4 = await chaos4MutationDeadlockStorm(bin);
    const c5 = await chaos5BurstBackpressureAndReclaim(bin);
    console.log('\n================ XQUEUE DESTRUCTIVE CHAOS SOAK SUMMARY (JSON) ================');
    console.log(
      JSON.stringify(
        {
          totalDurationSec: Math.round((Date.now() - t0) / 100) / 10,
          chaos1ProtocolFuzzing: c1,
          chaos2Sqlite5xSigkillStorm: c2,
          chaos3Postgres193BrokerFailover: c3,
          chaos4MutationDeadlockStorm: c4,
          chaos5Burst400MbAnd500RstChurn: c5,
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
