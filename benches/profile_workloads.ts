/**
 * Isolated workload driver for zero-business-logic profiling of `xqueue`.
 * Uses zero external dependencies (reuses `sdk/typescript/src/msgpack-{encode,decode}.ts`).
 *
 * Usage:
 *   bun benches/profile_workloads.ts --workload <name> --tcp-port <p> --http-port <h> --pid <pid> --out <json>
 */

import { once } from 'node:events';
import { readFileSync, writeFileSync } from 'node:fs';
import { connect, type Socket } from 'node:net';
import { decodeMessagePackFrame } from '../sdk/typescript/src/msgpack-decode.ts';
import { encodeWithReservedHeader } from '../sdk/typescript/src/msgpack-encode.ts';
import { RelayClient } from '../sdk/typescript/src/relay.ts';

class WireClient {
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
    const reqId = `p${++this.nextId}`;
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

function readRssMb(pid: number): number {
  if (!pid) return 0;
  try {
    const status = readFileSync(`/proc/${pid}/status`, 'utf8');
    const rssKb = Number(/VmRSS:\s+(\d+)\s+kB/.exec(status)?.[1] ?? 0);
    return Math.round((rssKb / 1024) * 100) / 100;
  } catch {
    return 0;
  }
}

function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Math.round(sorted[idx] * 1000) / 1000;
}

function arg(name: string, fallback = ''): string {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && i + 1 < process.argv.length ? process.argv[i + 1] : fallback;
}

async function runWorkload(name: string, tcpPort: number, httpPort: number) {
  const c = new WireClient();
  await c.connect(tcpPort);
  // Warmup
  for (let i = 0; i < 300; i++) {
    await c.call({ cmd: 'PUSH', queue: 'prof-warmup', name: 'w', data: { i } });
  }
  await c.call({ cmd: 'Obliterate', queue: 'prof-warmup', force: true });

  const lats: number[] = [];
  let ops = 0;
  const t0 = performance.now();

  try {
    if (name === 'w1_serial_push') {
      const n = 25_000;
      for (let i = 0; i < n; i++) {
        const s = performance.now();
        await c.call({ cmd: 'PUSH', queue: 'prof-s', name: 'job', data: { i, msg: 'hello' } });
        lats.push(performance.now() - s);
      }
      ops = n;
    } else if (name === 'w2_pipelined_1conn_x48') {
      const n = 100_000;
      let idx = 0;
      await Promise.all(
        Array.from({ length: 48 }, async () => {
          while (true) {
            const i = idx++;
            if (i >= n) break;
            const s = performance.now();
            await c.call({ cmd: 'PUSH', queue: 'prof-p1', name: 'job', data: { i, tag: 'pipe' } });
            lats.push(performance.now() - s);
          }
        })
      );
      ops = n;
    } else if (name === 'w3_multiconn_32x16') {
      const conns = 32;
      const perConn = 6_250; // 200,000 total across 32 sockets (16 queues to test scaling + contention)
      const clients = await Promise.all(
        Array.from({ length: conns }, async () => {
          const w = new WireClient();
          await w.connect(tcpPort);
          return w;
        })
      );
      await Promise.all(
        clients.map(async (w, ci) => {
          let idx = 0;
          const q = `prof-mc-${ci % 8}`;
          await Promise.all(
            Array.from({ length: 16 }, async () => {
              while (true) {
                const i = idx++;
                if (i >= perConn) break;
                const s = performance.now();
                await w.call({ cmd: 'PUSH', queue: q, name: 'job', data: { ci, i } });
                if ((i & 7) === 0) lats.push(performance.now() - s);
              }
            })
          );
          w.close();
        })
      );
      ops = conns * perConn;
    } else if (name === 'w4_bulk_pushb_x100') {
      const total = 300_000;
      const batch = Array.from({ length: 100 }, (_, k) => ({
        name: 'bulk',
        data: { k, tag: 'xqueue-prof' },
      }));
      for (let done = 0; done < total; done += 100) {
        const s = performance.now();
        await c.call({ cmd: 'PUSHB', queue: 'prof-bulk', jobs: batch });
        lats.push(performance.now() - s);
      }
      ops = total;
    } else if (name === 'w5_pull_ack_drain') {
      const total = 100_000;
      const batch = Array.from({ length: 100 }, (_, k) => ({ name: 'drain', data: { k } }));
      for (let done = 0; done < total; done += 100) {
        await c.call({ cmd: 'PUSHB', queue: 'prof-drain', jobs: batch });
      }
      const workers = await Promise.all(
        Array.from({ length: 8 }, async () => {
          const w = new WireClient();
          await w.connect(tcpPort);
          return w;
        })
      );
      let drained = 0;
      const td0 = performance.now();
      await Promise.all(
        workers.map(async (w, wi) => {
          while (drained < total) {
            const s = performance.now();
            const r = await w.call({
              cmd: 'PULLB',
              queue: 'prof-drain',
              count: 50,
              owner: `w${wi}`,
              timeout: 0,
            });
            const jobs = (r.jobs as Array<{ id: string }>) ?? [];
            const tokens = (r.tokens as string[]) ?? [];
            if (jobs.length === 0) break;
            await w.call({ cmd: 'ACKB', ids: jobs.map((j) => j.id), tokens });
            lats.push(performance.now() - s);
            drained += jobs.length;
          }
        })
      );
      for (const w of workers) w.close();
      const dur = (performance.now() - td0) / 1000;
      lats.sort((a, b) => a - b);
      return { ops: drained, durationSec: dur, lats };
    } else if (name === 'w6_http_rest_push') {
      const total = 20_000;
      const url = `http://127.0.0.1:${httpPort}/queues/prof-http/jobs`;
      let idx = 0;
      const body = JSON.stringify({ name: 'http-job', data: { msg: 'hello-json', n: 42, tags: ['a', 'b'] } });
      await Promise.all(
        Array.from({ length: 16 }, async () => {
          while (true) {
            const i = idx++;
            if (i >= total) break;
            const s = performance.now();
            const res = await fetch(url, {
              method: 'POST',
              headers: { 'content-type': 'application/json' },
              body,
            });
            await res.arrayBuffer();
            if (!res.ok) throw new Error(`HTTP ${res.status}`);
            lats.push(performance.now() - s);
          }
        })
      );
      ops = total;
    } else if (name === 'w7_sqlite_durable') {
      const n = 3_000;
      for (let i = 0; i < n; i++) {
        const s = performance.now();
        await c.call({ cmd: 'PUSH', queue: 'prof-dur', name: 'd', data: { i }, durable: true });
        lats.push(performance.now() - s);
      }
      ops = n;
    } else if (name === 'w8_relay_pubsub') {
      const subClient = new RelayClient({
        connection: { host: '127.0.0.1', port: tcpPort },
        namespace: 'prof',
        name: 'sub1',
      });
      try {
        await subClient.waitUntilReady();
        let delivered = 0;
        const sub = await subClient.subscribe('events.*', () => {
          delivered++;
        });
        const total = 15_000;
        let idx = 0;
        await Promise.all(
          Array.from({ length: 32 }, async () => {
            while (true) {
              const i = idx++;
              if (i >= total) break;
              const s = performance.now();
              await c.call({
                cmd: 'RelayPublish',
                namespace: 'prof',
                topic: 'events.tick',
                data: JSON.stringify({ i }),
              });
              lats.push(performance.now() - s);
            }
          })
        );
        const deadline = Date.now() + 5_000;
        while (Date.now() < deadline && delivered < total) await Bun.sleep(5);
        await sub.unsubscribe();
        ops = total;
      } finally {
        await subClient.close();
      }
    } else {
      throw new Error(`Unknown workload: ${name}`);
    }
  } finally {
    c.close();
  }

  const dur = (performance.now() - t0) / 1000;
  lats.sort((a, b) => a - b);
  return { ops, durationSec: dur, lats };
}

async function main() {
  const workload = arg('workload', 'w1_serial_push');
  const tcpPort = Number(arg('tcp-port', '16789'));
  const httpPort = Number(arg('http-port', '16790'));
  const pid = Number(arg('pid', '0'));
  const outPath = arg('out', '');

  const res = await runWorkload(workload, tcpPort, httpPort);
  const summary = {
    workload,
    ops: res.ops,
    durationSec: Math.round(res.durationSec * 1000) / 1000,
    opsPerSec: Math.round(res.ops / Math.max(res.durationSec, 0.0001)),
    p50Ms: pct(res.lats, 50),
    p95Ms: pct(res.lats, 95),
    p99Ms: pct(res.lats, 99),
    rssMb: readRssMb(pid),
  };
  const json = JSON.stringify(summary, null, 2);
  if (outPath) writeFileSync(outPath, json + '\n');
  console.log(json);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
