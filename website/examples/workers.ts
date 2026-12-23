import { Queue, Worker } from 'xqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };
const queue = new Queue<{ amount: number }>('payments', { connection });

// #region docs
const worker = new Worker<{ amount: number }>(
  'payments',
  async (job) => {
    // attemptsMade counts earlier attempts: 0 on the first run.
    if (job.attemptsMade === 0) throw new Error('gateway timeout');
    console.log(`done on attempt ${job.attemptsMade + 1}`);
  },
  { connection, concurrency: 8 },
);

worker.on('failed', (job, error) => {
  console.log(`attempt ${job.attemptsMade + 1} failed: ${error.message}`);
});

const job = await queue.add('charge', { amount: 30 }, {
  attempts: 3,
  backoff: { type: 'fixed', delay: 200 },
});
// #endregion

await queue.waitForJob(job.id, 10_000);
await worker.close();
await queue.disconnect();
