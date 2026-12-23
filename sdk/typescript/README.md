# xqueue-client

Zero-dependency cross-runtime TypeScript client for `xqueue` over TCP Protocol v3.

Works on Node.js >= 20, Bun, Deno >= 2, and Cloudflare Workers (`nodejs_compat`) with a built-in MessagePack codec and pipelined socket transport.

## Installation

```bash
npm install xqueue-client
# or
bun add xqueue-client
```

## Quickstart

### Queue & Worker

```ts
import { Queue, Worker } from 'xqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };

const queue = new Queue<{ to: string }>('emails', { connection });
await queue.add('welcome', { to: 'user@example.com' }, { attempts: 3, backoff: 500 });

const worker = new Worker<{ to: string }, { sent: boolean }>(
  'emails',
  async (job) => {
    await job.updateProgress(50);
    await job.log(`Sending email to ${job.data.to}`);
    return { sent: true };
  },
  { connection, concurrency: 4, name: 'mailer-1' }
);

worker.on('completed', (job, result) => {
  console.log(job.id, result);
});

await worker.close();
await queue.close();
```

### Simple Mode (`XQueue`)

`XQueue` combines `Queue` and `Worker` with middleware, routes, batching, retries, circuit breaker, TTL, priority aging, and triggers.

```ts
import { XQueue } from 'xqueue-client';

const app = new XQueue<{ n: number }, number>('math', {
  connection: { host: '127.0.0.1', port: 6789 },
  processor: async (job) => job.data.n * 2,
});

await app.add('double', { n: 21 });
await app.close();
```

### Atomic Flows (`FlowProducer`)

```ts
import { FlowProducer } from 'xqueue-client';

const flow = new FlowProducer({ connection: { host: '127.0.0.1', port: 6789 } });
const tree = await flow.add({
  name: 'report',
  queueName: 'reports',
  data: { month: '2026-01' },
  children: [
    { name: 'fetch-sales', queueName: 'etl', data: { source: 'sales' } },
    { name: 'fetch-costs', queueName: 'etl', data: { source: 'costs' } },
  ],
});

await flow.close();
```

### Live Queue Events (`QueueEvents`)

```ts
import { QueueEvents } from 'xqueue-client';

const events = new QueueEvents('emails', {
  connection: { host: '127.0.0.1', port: 6789 },
});
events.on('completed', ({ jobId, returnvalue }) => {
  console.log('completed', jobId, returnvalue);
});
await events.waitUntilReady();
```

### Native Pub/Sub Relay (`RelayClient` / `Relay` alias)

```ts
import { RelayClient } from 'xqueue-client';

const relay = new RelayClient({
  connection: { host: '127.0.0.1', port: 6789 },
  namespace: 'app',
});
await relay.waitUntilReady();

const sub = await relay.subscribe<{ status: string }>('orders.*', (msg) => {
  console.log(msg.topic, msg.data);
});
await relay.publish('orders.created', { status: 'paid' });

await sub.unsubscribe();
await relay.close();
```

### Broker Administration (`BrokerAdmin`)

```ts
import { BrokerAdmin } from 'xqueue-client';

const admin = new BrokerAdmin({ host: '127.0.0.1', port: 6789 });
const stats = await admin.getStats();
const queues = await admin.listQueues();
admin.close();
```

## Features

- Protocol v3 (`Hello` with `separate-job-name` and `pipelining`)
- Native zero-dependency MessagePack encoder/decoder with strict RFC 3629 UTF-8 validation and float64 int64 guard
- TCP, TLS (TLSv1.2+ default, custom CA/mTLS), Unix domain sockets, and token `Auth` handshake
- Pipelined `Connection` and health-aware `ConnectionPool`
- Per-job streaming (`job.stream()`, `queue.getJobStream()`, `queue.streamJob()`)
- KeepJobs retention policies (`removeOnComplete` / `removeOnFail`), backoff jitter, and custom `backoffStrategy`
- Weighted rate limiting, capability tags, pull predicates (`minWaitMs`, `minWaiting`), FIFO job groups, and `lockRenewalFailed`
- Typed error hierarchy (`XQueueError`, `UnrecoverableError`, `DelayedError`, `WaitingError`, `WaitingChildrenError`, `RateLimitError`, `GroupMaxSizeExceededError`, `RelayError`)
