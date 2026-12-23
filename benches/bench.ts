/**
 * Standalone Linux KVM benchmark suite for `xqueue` (memory & durable SQLite WAL).
 * Zero external dependencies: reuses `sdk/typescript/src/msgpack-{encode,decode}.ts`.
 *
 * Usage:
 *   XQUEUE_BIN=./target/release/xqueue bun benches/bench.ts
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { decodeMessagePackFrame } from '../sdk/typescript/src/msgpack-decode.ts';
import { encodeWithReservedHeader } from '../sdk/typescript/src/msgpack-encode.ts';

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
        const msg = decodeMessagePackFrame(payload) as Record<string, unknown>;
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
    const frame = encodeWithReservedHeader({ ...cmd, reqId });
    frame.writeUInt32BE(frame.byteLength - 4, 0);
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

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = createServer();
    s.listen(0, '127.0.0.1', () => {
      const addr = s.address();
      if (!addr || typeof addr === 'string') return reject(new Error('bad addr'));
      const port = addr.port;
      s.close(() => resolve(port));
    });
  });
}

function readLinuxMem(pid: number): { rssMb: number; swapMb: number; totalMb: number } {
  const status = readFileSync(`/proc/${pid}/status`, 'utf8');
  const rssKb = Number(/VmRSS:\s+(\d+)\s+kB/.exec(status)?.[1] ?? 0);
  const swapKb = Number(/VmSwap:\s+(\d+)\s+kB/.exec(status)?.[1] ?? 0);
  return {
    rssMb: Math.round((rssKb / 1024) * 100) / 100,
    swapMb: Math.round((swapKb / 1024) * 100) / 100,
    totalMb: Math.round(((rssKb + swapKb) / 1024) * 100) / 100,
  };
}

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Math.round(sorted[idx] * 1000) / 1000;
}

async function spawnBroker(
  bin: string,
  mode: 'memory' | 'sqlite',
  tmpDir: string
): Promise<{ proc: ChildProcess; port: number; client: FastClient }> {
  const port = await freePort();
  const httpPort = await freePort();
  const dbPath = join(tmpDir, `xqueue-${mode}-${port}.db`);
  const env: Record<string, string> = {
    ...(process.env as Record<string, string>),
    AUTH_TOKENS: '',
    TCP_PORT: String(port),
    HTTP_PORT: String(httpPort),
    HOST: '127.0.0.1',
    RATE_LIMIT_MAX_REQUESTS: '10000000',
    ...(mode === 'sqlite'
      ? { XQUEUE_STORAGE_DRIVER: 'sqlite', XQUEUE_DATA_PATH: dbPath }
      : { XQUEUE_STORAGE_DRIVER: 'memory', XQUEUE_DATA_PATH: '', DATA_PATH: '', SQLITE_PATH: '' }),
  };
  const proc = spawn(bin, [], { env, stdio: 'ignore' });
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) throw new Error(`xqueue exited early with ${proc.exitCode}`);
    const c = new FastClient();
    try {
      await c.connect(port);
      const r = await c.call({ cmd: 'Ping' });
      if (r.ok) return { proc, port, client: c };
      c.close();
    } catch {
      c.close();
      await Bun.sleep(50);
    }
  }
  proc.kill('SIGKILL');
  throw new Error('xqueue did not start within 15s');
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

async function main() {
  const bin = process.env.XQUEUE_BIN || './target/release/xqueue';
  const tmpDir = mkdtempSync(join(tmpdir(), 'xqueue-bench-'));
  const results: Record<string, unknown> = {};

  try {
    // 1. Memory mode benchmarks
    const { proc, port, client } = await spawnBroker(bin, 'memory', tmpDir);
    try {
      await Bun.sleep(300);
      const idleMem = readLinuxMem(proc.pid!);
      results.idleMem = idleMem;
      console.log(`  Idle RAM: RSS=${idleMem.rssMb} MiB (total=${idleMem.totalMb} MiB)`);

      for (let i = 0; i < 500; i++) {
        await client.call({ cmd: 'PUSH', queue: 'warmup', name: 'w', data: { i } });
      }
      await client.call({ cmd: 'Obliterate', queue: 'warmup', force: true });

      // Serial PUSH (10,000)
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
        p50Ms: pct(serialLat, 50),
        p99Ms: pct(serialLat, 99),
      };
      console.log(`  Serial PUSH (10k): ${Math.round(serialN / serialSec)} jobs/s | p50=${pct(serialLat, 50)}ms p99=${pct(serialLat, 99)}ms`);
      await client.call({ cmd: 'Obliterate', queue: 'serial', force: true });

      // Pipelined PUSH x48 (1 conn, 50,000)
      const concN = 50_000;
      const concLat: number[] = [];
      const t0c = performance.now();
      let idx = 0;
      await Promise.all(
        Array.from({ length: 48 }, async () => {
          while (true) {
            const i = idx++;
            if (i >= concN) break;
            const s = performance.now();
            await client.call({ cmd: 'PUSH', queue: 'conc', name: 'c', data: { i, payload: 'bench' } });
            concLat.push(performance.now() - s);
          }
        })
      );
      const concSec = (performance.now() - t0c) / 1000;
      concLat.sort((a, b) => a - b);
      results.concurrentPush = {
        jobsPerSec: Math.round(concN / concSec),
        p50Ms: pct(concLat, 50),
        p99Ms: pct(concLat, 99),
      };
      console.log(`  Concurrent PUSH x48 (50k): ${Math.round(concN / concSec)} jobs/s | p50=${pct(concLat, 50)}ms p99=${pct(concLat, 99)}ms`);
      await client.call({ cmd: 'Obliterate', queue: 'conc', force: true });

      // Multi-connection 32x16 PUSH (64,000 across 32 sockets -> exercises SPSC mesh)
      const mcConns = await Promise.all(
        Array.from({ length: 32 }, async () => {
          const w = new FastClient();
          await w.connect(port);
          return w;
        })
      );
      const mcN = 64_000;
      const mcLat: number[] = [];
      const t0m = performance.now();
      let mcIdx = 0;
      await Promise.all(
        mcConns.flatMap((w) =>
          Array.from({ length: 16 }, async () => {
            while (true) {
              const i = mcIdx++;
              if (i >= mcN) break;
              const s = performance.now();
              await w.call({ cmd: 'PUSH', queue: 'multiconn', name: 'm', data: { i } });
              mcLat.push(performance.now() - s);
            }
          })
        )
      );
      const mcSec = (performance.now() - t0m) / 1000;
      for (const w of mcConns) w.close();
      mcLat.sort((a, b) => a - b);
      results.multiConnPush = {
        jobsPerSec: Math.round(mcN / mcSec),
        p50Ms: pct(mcLat, 50),
        p99Ms: pct(mcLat, 99),
      };
      console.log(`  Multi-Conn PUSH 32x16 (64k): ${Math.round(mcN / mcSec)} jobs/s | p50=${pct(mcLat, 50)}ms p99=${pct(mcLat, 99)}ms`);
      await client.call({ cmd: 'Obliterate', queue: 'multiconn', force: true });

      // Bulk PUSHB x100 (100,000)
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

      // Drain 4 workers PULLB 50 + ACKB 50 (50,000)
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
        workers.map(async (w) => {
          while (drained < drainN) {
            const res = await w.call({ cmd: 'PULLB', queue: 'drain', count: 50, timeout: 0 });
            const jobs = (res.jobs as Array<{ id: string }>) ?? [];
            if (jobs.length === 0) {
              if (drained >= drainN) break;
              await Bun.sleep(1);
              continue;
            }
            await w.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id) });
            drained += jobs.length;
          }
        })
      );
      const drainSec = (performance.now() - t0d) / 1000;
      for (const w of workers) w.close();
      results.drain4Workers = { jobsPerSec: Math.round(drained / drainSec), drained };
      console.log(`  Drain 4 workers PULLB+ACKB (50k): ${Math.round(drained / drainSec)} jobs/s`);
      await client.call({ cmd: 'Obliterate', queue: 'drain', force: true });

      // 200k & 1M backlog RAM + throughput
      const memBatch = Array.from({ length: 1000 }, (_, k) => ({ name: 'm', data: { k } }));
      const t0m1 = performance.now();
      for (let done = 0; done < 1_000_000; done += 1000) {
        await client.call({ cmd: 'PUSHB', queue: 'mem', jobs: memBatch });
        if (done + 1000 === 200_000) {
          const m200 = readLinuxMem(proc.pid!);
          results.mem200k = m200;
          console.log(`  200k-job backlog RAM: RSS=${m200.rssMb} MiB Swap=${m200.swapMb} MiB Total=${m200.totalMb} MiB`);
        }
      }
      const m1Sec = (performance.now() - t0m1) / 1000;
      const m1 = readLinuxMem(proc.pid!);
      const bytesPerJob = Math.round(((m1.totalMb - idleMem.totalMb) * 1024 * 1024) / 1_000_000);
      results.mem1m = {
        ...m1,
        push1mJobsPerSec: Math.round(1_000_000 / m1Sec),
        bytesPerJob,
      };
      console.log(
        `  1M-job backlog RAM: RSS=${m1.rssMb} MiB Swap=${m1.swapMb} MiB Total=${m1.totalMb} MiB (~${bytesPerJob} B/job, ${Math.round(1_000_000 / m1Sec)} jobs/s)`
      );
    } finally {
      await stopBroker(proc, client);
    }

    // 2. Durable SQLite WAL mode (2,000 durable pushes)
    const { proc: sproc, client: sclient } = await spawnBroker(bin, 'sqlite', tmpDir);
    try {
      const durN = 2_000;
      const t0 = performance.now();
      for (let i = 0; i < durN; i++) {
        await sclient.call({ cmd: 'PUSH', queue: 'durable', name: 'd', data: { i }, durable: true });
      }
      const sec = (performance.now() - t0) / 1000;
      const mem = readLinuxMem(sproc.pid!);
      results.durableSqlite = { jobsPerSec: Math.round(durN / sec), rssMb: mem.rssMb };
      console.log(`  Durable SQLite WAL (2k): ${Math.round(durN / sec)} jobs/s | RSS=${mem.rssMb} MiB`);
    } finally {
      await stopBroker(sproc, sclient);
    }

    console.log('\n================ XQUEUE BENCHMARK SUMMARY (JSON) ================');
    console.log(JSON.stringify(results, null, 2));
  } finally {
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

await main();
