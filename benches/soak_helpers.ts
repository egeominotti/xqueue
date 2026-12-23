/**
 * Shared Protocol v3 TCP client, broker lifecycle manager, RSS/latency telemetry,
 * and strict invariant assertions for `benches/soak.ts`.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { decodeMessagePackFrame } from '../sdk/typescript/src/msgpack-decode.ts';
import { encodeWithReservedHeader } from '../sdk/typescript/src/msgpack-encode.ts';

export class SoakClient {
  private socket!: Socket;
  private buf: Buffer = Buffer.alloc(0);
  private nextId = 0;
  private pending = new Map<string, (v: Record<string, unknown>) => void>();
  private unsolicitedCb?: (msg: Record<string, unknown>) => void;
  public closed = false;

  async connect(port: number, onUnsolicited?: (msg: Record<string, unknown>) => void): Promise<void> {
    this.unsolicitedCb = onUnsolicited;
    this.socket = connect({ host: '127.0.0.1', port });
    this.socket.setNoDelay(true);
    await once(this.socket, 'connect');
    this.socket.on('close', () => {
      this.closed = true;
      for (const [, cb] of this.pending) cb({ ok: false, error: 'socket-closed' });
      this.pending.clear();
    });
    this.socket.on('error', () => {
      this.closed = true;
    });
    this.socket.on('data', (chunk: Buffer) => {
      this.buf = this.buf.length === 0 ? chunk : Buffer.concat([this.buf, chunk]);
      while (this.buf.length >= 4) {
        const len = this.buf.readUInt32BE(0);
        if (this.buf.length < 4 + len) break;
        const payload = this.buf.subarray(4, 4 + len);
        this.buf = this.buf.subarray(4 + len);
        const msg = decodeMessagePackFrame(payload) as Record<string, unknown>;
        const rid = msg.reqId as string | undefined;
        if (rid && this.pending.has(rid)) {
          const cb = this.pending.get(rid)!;
          this.pending.delete(rid);
          cb(msg);
        } else if (this.unsolicitedCb) {
          this.unsolicitedCb(msg);
        }
      }
    });
  }

  call(cmd: Record<string, unknown>): Promise<Record<string, unknown>> {
    if (this.closed) return Promise.resolve({ ok: false, error: 'socket-closed' });
    const reqId = `s${++this.nextId}`;
    const frame = encodeWithReservedHeader({ ...cmd, reqId });
    frame.writeUInt32BE(frame.byteLength - 4, 0);
    return new Promise((resolve) => {
      this.pending.set(reqId, resolve);
      this.socket.write(frame);
    });
  }

  close(): void {
    this.closed = true;
    const inflight = Array.from(this.pending.values());
    this.pending.clear();
    for (const cb of inflight) cb({ ok: false, error: 'socket-closed' });
    this.socket?.destroy();
  }
}

export interface BrokerInstance {
  proc: ChildProcess;
  tcpPort: number;
  httpPort: number;
  client: SoakClient;
}

export async function freePort(): Promise<number> {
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

export function readRssMb(pid: number): number {
  try {
    const status = readFileSync(`/proc/${pid}/status`, 'utf8');
    const rssKb = Number(/VmRSS:\s+(\d+)\s+kB/.exec(status)?.[1] ?? 0);
    return Math.round((rssKb / 1024) * 100) / 100;
  } catch {
    return 0;
  }
}

export function pct(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return Math.round(sorted[idx] * 1000) / 1000;
}

export function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`SOAK INVARIANT VIOLATION: ${msg}`);
}

export async function spawnBroker(
  bin: string,
  extraEnv: Record<string, string>,
  ports?: { tcpPort: number; httpPort: number }
): Promise<BrokerInstance> {
  const tcpPort = ports?.tcpPort ?? (await freePort());
  const httpPort = ports?.httpPort ?? (await freePort());
  const env: Record<string, string> = {
    ...(process.env as Record<string, string>),
    AUTH_TOKENS: '',
    HOST: '127.0.0.1',
    TCP_PORT: String(tcpPort),
    HTTP_PORT: String(httpPort),
    RATE_LIMIT_MAX_REQUESTS: '10000000',
    ...extraEnv,
  };
  const proc = spawn(bin, [], { env, stdio: ['ignore', 'pipe', 'pipe'] });
  let stderrTail = '';
  proc.stderr?.on('data', (d: Buffer) => {
    stderrTail = (stderrTail + d.toString()).slice(-2000);
  });
  const deadline = Date.now() + 20_000;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) {
      throw new Error(`xqueue exited early (${proc.exitCode}): ${stderrTail}`);
    }
    const c = new SoakClient();
    try {
      await c.connect(tcpPort);
      const r = await c.call({ cmd: 'Ping' });
      if (r.ok) return { proc, tcpPort, httpPort, client: c };
      c.close();
    } catch {
      c.close();
      await Bun.sleep(50);
    }
  }
  proc.kill('SIGKILL');
  throw new Error(`xqueue did not start within 20s: ${stderrTail}`);
}

export async function stopBroker(b: BrokerInstance, signal: 'SIGTERM' | 'SIGKILL' = 'SIGTERM'): Promise<void> {
  b.client.close();
  if (b.proc.exitCode === null) {
    b.proc.kill(signal);
    await new Promise<void>((resolve) => {
      const t = setTimeout(() => {
        if (b.proc.exitCode === null) b.proc.kill('SIGKILL');
        resolve();
      }, 4000);
      b.proc.once('exit', () => {
        clearTimeout(t);
        resolve();
      });
    });
  }
}

export async function mcpBurstTest(mcpBin: string, tcpPort: number, httpPort: number, count: number): Promise<number> {
  const proc = spawn(mcpBin, [], {
    env: {
      ...(process.env as Record<string, string>),
      XQUEUE_HOST: '127.0.0.1',
      HOST: '127.0.0.1',
      TCP_PORT: String(tcpPort),
      HTTP_PORT: String(httpPort),
      AUTH_TOKENS: '',
    },
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  let buf = '';
  const pending = new Map<number, (v: Record<string, unknown>) => void>();
  proc.stdout.on('data', (chunk: Buffer) => {
    buf += chunk.toString('utf8');
    let nl = buf.indexOf('\n');
    while (nl >= 0) {
      const line = buf.slice(0, nl).trim();
      buf = buf.slice(nl + 1);
      if (line) {
        const msg = JSON.parse(line) as Record<string, unknown>;
        const id = msg.id as number | undefined;
        if (id !== undefined && pending.has(id)) {
          const cb = pending.get(id)!;
          pending.delete(id);
          cb(msg);
        }
      }
      nl = buf.indexOf('\n');
    }
  });
  let nextId = 1;
  const rpc = (method: string, params: Record<string, unknown> = {}) => {
    const id = nextId++;
    return new Promise<Record<string, unknown>>((resolve) => {
      pending.set(id, resolve);
      proc.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
    });
  };
  try {
    const init = await rpc('initialize', {
      protocolVersion: '2025-03-26',
      capabilities: {},
      clientInfo: { name: 'soak', version: '0.1.4' },
    });
    assert(!init.error, `MCP init failed: ${JSON.stringify(init.error)}`);
    let ok = 0;
    for (let i = 0; i < count; i++) {
      const push = await rpc('tools/call', {
        name: 'xqueue_add_job',
        arguments: { queue: 'soak-mcp', name: 'mcp', data: { i } },
      });
      assert(!push.error && !(push.result as Record<string, unknown>)?.isError, `MCP push ${i} failed`);
      ok++;
    }
    const stats = await rpc('tools/call', { name: 'xqueue_get_stats', arguments: {} });
    assert(!stats.error, 'MCP stats failed');
    return ok;
  } finally {
    proc.stdin.end();
    proc.kill('SIGTERM');
    await new Promise<void>((r) => {
      const t = setTimeout(() => { proc.kill('SIGKILL'); r(); }, 2000);
      proc.once('exit', () => { clearTimeout(t); r(); });
    });
  }
}
