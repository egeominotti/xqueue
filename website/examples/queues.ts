import { Queue, Worker } from 'xqueue-client';

// #region docs
const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ to: string }>('emails', { connection });

const normal = await queue.add('normal', { to: 'ana@example.com' });
await queue.add('urgent', { to: 'bo@example.com' }, { priority: 10 });

const worker = new Worker<{ to: string }>(
  'emails',
  async (job) => console.log(`${job.name} to ${job.data.to}`),
  { connection, concurrency: 1 },
);
// #endregion

await queue.waitForJob(normal.id, 10_000);
await worker.close();
await queue.disconnect();
