/**
 * Head-to-head benchmark comparing `xqueue` (Rust release + mimalloc) vs
 * `bunqueue` v2.10.2 (Bun/TypeScript) over the exact same Protocol v3 TCP wire.
 *
 * Uses a true multiplexed `reqId` pipeline client (`msgpackr`) so concurrent
 * benchmarks measure real server throughput and p50/p99 latency with zero polling sleep.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdirSync, readFileSync, rmSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { pack, unpack } from 'msgpackr';

class FastClient {
  private socket!: Socket;
  private buf: Buffer = Buffer.alloc(0);
  private nextId = 0;
  private pending = new Map<string, (v: Record<string, unknown>) => void>();

  async connect(port: number): Promise<void> {
    this.socket = connect({ host: '127.0.0.1', port });
    this.socket.setNoDelay(true);
    await once(this.socket, 'connect');
    this.socket.on('data', (chunk: Buffer) => {
      this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
      while (this.buf.length >= 4) {
        const len = this.buf.readUInt32BE(0);
        if (this.buf.length < 4 + len) break;
        const payload = this.buf.subarray(4, 4 + len);
        this.buf = this.buf.subarray(4 + len);
        const msg = unpack(payload) as Record<string, unknown>;
        const rid = msg.reqId as string | undefined;
        if (rid) {
          const cb = this.pending.get(rid);
          if (cb) {
            this.pending.delete(rid);
            cb(msg);
          }
        }
      }
    });
  }

  call(cmd: Record<string, unknown>): Promise<Record<string, unknown>> {
    const reqId = `b${++this.nextId}`;
    const body = pack({ ...cmd, reqId });
    const frame = Buffer.allocUnsafe(4 + body.length);
    frame.writeUInt32BE(body.length, 0);
    body.copy(frame, 4);
    return new Promise((resolve) => {
      this.pending.set(reqId, resolve);
      this.socket.write(frame);
    });
  }

  close(): void {
    this.socket?.destroy();
    this.pending.clear();
  }
}

interface ProcMem {
  rssMb: number;
  swapMb: number;
  totalMb: number;
}

function readLinuxMem(pid: number): ProcMem {
  try {
    const status = readFileSync(`/proc/${pid}/status`, 'utf8');
    const rssKb = Number(/VmRSS:\s+(\d+)\s+kB/.exec(status)?.[1] ?? 0);
    const swapKb = Number(/VmSwap:\s+(\d+)\s+kB/.exec(status)?.[1] ?? 0);
    const rssMb = Math.round((rssKb / 1024) * 100) / 100;
    const swapMb = Math.round((swapKb / 1024) * 100) / 100;
    return { rssMb, swapMb, totalMb: Math.round((rssMb + swapMb) * 100) / 100 };
  } catch {
    return { rssMb: 0, swapMb: 0, totalMb: 0 };
  }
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

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Math.round(sorted[idx] * 1000) / 1000;
}

interface BrokerTarget {
  name: string;
  cmd: string;
  args: string[];
  cwd: string;
}

async function spawnBroker(
  target: BrokerTarget,
  mode: 'memory' | 'sqlite',
  tmpDir: string
): Promise<{ proc: ChildProcess; port: number; client: FastClient }> {
  const port = await freePort();
  const httpPort = await freePort();
  const dbPath = `${tmpDir}/${target.name}-${mode}-${port}.db`;
  const env: Record<string, string> = {
    ...(process.env as Record<string, string>),
    AUTH_TOKENS: '',
    TCP_PORT: String(port),
    HTTP_PORT: String(httpPort),
    HOST: '127.0.0.1',
    RATE_LIMIT_MAX_REQUESTS: '10000000',
    ...(mode === 'sqlite'
      ? { BUNQUEUE_STORAGE_DRIVER: 'sqlite', BUNQUEUE_DATA_PATH: dbPath, DATA_PATH: dbPath }
      : { BUNQUEUE_STORAGE_DRIVER: 'memory', BUNQUEUE_DATA_PATH: '', DATA_PATH: '', SQLITE_PATH: '' }),
  };
  const proc = spawn(target.cmd, target.args, { cwd: target.cwd, env, stdio: 'ignore' });
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) throw new Error(`${target.name} exited early with ${proc.exitCode}`);
    const c = new FastClient();
    try {
      await c.connect(port);
      const r = await c.call({ cmd: 'Ping' });
      if (r.ok) return { proc, port, client: c };
      c.close();
    } catch {
      c.close();
      await Bun.sleep(100);
    }
  }
  proc.kill('SIGKILL');
  throw new Error(`${target.name} did not start within 15s`);
}

async function stopBroker(proc: ChildProcess, client: FastClient): Promise<void> {
  client.close();
  proc.kill('SIGTERM');
  await new Promise<void>((resolve) => {
    const t = setTimeout(() => {
      proc.kill('SIGKILL');
      resolve();
    }, 3000);
    proc.once('exit', () => {
      clearTimeout(t);
      resolve();
    });
  });
}

async function benchTarget(target: BrokerTarget, tmpDir: string) {
  console.log(`\n=== Benchmarking ${target.name} ===`);
  const results: Record<string, unknown> = { target: target.name };

  // 1. Memory mode: Idle RSS + Throughput + Latency + 1M-job RSS
  {
    const { proc, port, client } = await spawnBroker(target, 'memory', tmpDir);
    try {
      await Bun.sleep(300);
      const idleMem = readLinuxMem(proc.pid!);
      results.idleMem = idleMem;
      console.log(`  Idle RAM: RSS=${idleMem.rssMb} MiB (total=${idleMem.totalMb} MiB)`);

      // Warmup
      for (let i = 0; i < 500; i++) {
        await client.call({ cmd: 'PUSH', queue: 'warmup', name: 'w', data: { i } });
      }
      await client.call({ cmd: 'Obliterate', queue: 'warmup', force: true });

      // Serial enqueue (10,000 jobs)
      const serialN = 10_000;
      const serialLat: number[] = [];
      const t0s = performance.now();
      for (let i = 0; i < serialN; i++) {
        const s = performance.now();
        await client.call({ cmd: 'PUSH', queue: 'serial', name: 's', data: { i, msg: 'hello' } });
        serialLat.push(performance.now() - s);
      }
      const serialSec = (performance.now() - t0s) / 1000;
      serialLat.sort((a, b) => a - b);
      results.serialPush = {
        jobsPerSec: Math.round(serialN / serialSec),
        p50Ms: percentile(serialLat, 50),
        p99Ms: percentile(serialLat, 99),
      };
      console.log(
        `  Serial PUSH (10k): ${Math.round(serialN / serialSec)} jobs/s | p50=${percentile(serialLat, 50)}ms p99=${percentile(serialLat, 99)}ms`
      );
      await client.call({ cmd: 'Obliterate', queue: 'serial', force: true });

      // Concurrent pipelined enqueue (48 in-flight, 50,000 jobs)
      const concN = 50_000;
      const concLat: number[] = [];
      const t0c = performance.now();
      let idx = 0;
      const runners = Array.from({ length: 48 }, async () => {
        while (true) {
          const i = idx++;
          if (i >= concN) break;
          const s = performance.now();
          await client.call({ cmd: 'PUSH', queue: 'conc', name: 'c', data: { i, payload: 'bench' } });
          concLat.push(performance.now() - s);
        }
      });
      await Promise.all(runners);
      const concSec = (performance.now() - t0c) / 1000;
      concLat.sort((a, b) => a - b);
      results.concurrentPush = {
        jobsPerSec: Math.round(concN / concSec),
        p50Ms: percentile(concLat, 50),
        p99Ms: percentile(concLat, 99),
      };
      console.log(
        `  Concurrent PUSH x48 (50k): ${Math.round(concN / concSec)} jobs/s | p50=${percentile(concLat, 50)}ms p99=${percentile(concLat, 99)}ms`
      );
      await client.call({ cmd: 'Obliterate', queue: 'conc', force: true });

      // Bulk enqueue (PUSHB 100/call, 100,000 jobs)
      const bulkTotal = 100_000;
      const batchSize = 100;
      const batchPayload = Array.from({ length: batchSize }, (_, k) => ({
        name: 'bulk',
        data: { k, tag: 'xqueue-bench' },
      }));
      const t0b = performance.now();
      for (let done = 0; done < bulkTotal; done += batchSize) {
        await client.call({ cmd: 'PUSHB', queue: 'bulk', jobs: batchPayload });
      }
      const bulkSec = (performance.now() - t0b) / 1000;
      results.bulkPush = { jobsPerSec: Math.round(bulkTotal / bulkSec) };
      console.log(`  Bulk PUSHB x100 (100k): ${Math.round(bulkTotal / bulkSec)} jobs/s`);
      await client.call({ cmd: 'Obliterate', queue: 'bulk', force: true });

      // Full Lifecycle Drain (50,000 jobs: 4 workers PULLB 50 + ACKB 50)
      const drainN = 50_000;
      for (let done = 0; done < drainN; done += batchSize) {
        await client.call({ cmd: 'PUSHB', queue: 'drain', jobs: batchPayload });
      }
      const workers = await Promise.all(
        Array.from({ length: 4 }, async () => {
          const w = new FastClient();
          await w.connect(port);
          return w;
        })
      );
      let drained = 0;
      const t0d = performance.now();
      await Promise.all(
        workers.map(async (w, wi) => {
          while (drained < drainN) {
            const r = await w.call({
              cmd: 'PULLB',
              queue: 'drain',
              count: 50,
              owner: `w${wi}`,
              timeout: 0,
            });
            const jobs = (r.jobs as Array<{ id: string }>) ?? [];
            const tokens = (r.tokens as string[]) ?? [];
            if (jobs.length === 0) break;
            await w.call({
              cmd: 'ACKB',
              ids: jobs.map((j) => j.id),
              tokens,
            });
            drained += jobs.length;
          }
        })
      );
      const drainSec = (performance.now() - t0d) / 1000;
      for (const w of workers) w.close();
      results.drain4Workers = { jobsPerSec: Math.round(drained / drainSec), drained };
      console.log(`  Drain 4 workers PULLB+ACKB (50k): ${Math.round(drained / drainSec)} jobs/s`);
      await client.call({ cmd: 'Obliterate', queue: 'drain', force: true });

      // Memory Scaling: 200k & 1,000,000 jobs backlog RSS!
      const memBatchSize = 500;
      const memBatch = Array.from({ length: memBatchSize }, (_, k) => ({
        name: 'job',
        data: { id: k, status: 'pending' },
      }));
      const t0m = performance.now();
      let pushed = 0;
      let mem200k: ProcMem | null = null;
      while (pushed < 1_000_000) {
        await client.call({ cmd: 'PUSHB', queue: 'backlog-1m', jobs: memBatch });
        pushed += memBatchSize;
        if (pushed === 200_000) {
          mem200k = readLinuxMem(proc.pid!);
          console.log(
            `  200k-job backlog RAM: RSS=${mem200k.rssMb} MiB Swap=${mem200k.swapMb} MiB Total=${mem200k.totalMb} MiB`
          );
        }
      }
      const push1mSec = (performance.now() - t0m) / 1000;
      const mem1m = readLinuxMem(proc.pid!);
      const bytesPerJob = Math.round(((mem1m.totalMb - idleMem.totalMb) * 1024 * 1024) / 1_000_000);
      results.mem200k = mem200k;
      results.mem1m = {
        ...mem1m,
        push1mJobsPerSec: Math.round(1_000_000 / push1mSec),
        bytesPerJob,
      };
      console.log(
        `  1M-job backlog RAM: RSS=${mem1m.rssMb} MiB Swap=${mem1m.swapMb} MiB Total=${mem1m.totalMb} MiB (~${bytesPerJob} B/job, ${Math.round(1_000_000 / push1mSec)} jobs/s)`
      );
    } finally {
      await stopBroker(proc, client);
    }
  }

  // 2. Durable SQLite WAL mode (`durable: true`, 2,000 jobs)
  {
    const { proc, client } = await spawnBroker(target, 'sqlite', tmpDir);
    try {
      const durN = 2_000;
      const t0 = performance.now();
      for (let i = 0; i < durN; i++) {
        await client.call({
          cmd: 'PUSH',
          queue: 'durable',
          name: 'd',
          data: { i },
          durable: true,
        });
      }
      const durSec = (performance.now() - t0) / 1000;
      const sqliteMem = readLinuxMem(proc.pid!);
      results.durableSqlite = {
        jobsPerSec: Math.round(durN / durSec),
        rssMb: sqliteMem.rssMb,
      };
      console.log(
        `  Durable SQLite WAL (2k): ${Math.round(durN / durSec)} jobs/s | RSS=${sqliteMem.rssMb} MiB`
      );
    } finally {
      await stopBroker(proc, client);
    }
  }

  return results;
}

async function main() {
  const xqueueBin = process.env.XQUEUE_BIN!;
  const bunqueueDir = process.env.BUNQUEUE_DIR!;
  const tmpDir = '/tmp/xqueue-bench-run';
  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(tmpDir, { recursive: true });

  const xqRes = await benchTarget(
    { name: 'xqueue-rust', cmd: xqueueBin, args: [], cwd: tmpDir },
    tmpDir
  );
  const bqRes = await benchTarget(
    { name: 'bunqueue-bun', cmd: 'bun', args: ['src/main.ts'], cwd: bunqueueDir },
    tmpDir
  );

  console.log('\n================ HEAD-TO-HEAD SUMMARY (JSON) ================');
  console.log(JSON.stringify({ xqueue: xqRes, bunqueue: bqRes }, null, 2));
  rmSync(tmpDir, { recursive: true, force: true });
}

main().catch((err) => {
  console.error('Benchmark failed:', err);
  process.exit(1);
});
