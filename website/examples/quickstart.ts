// #region docs
import { Queue, Worker } from 'xqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };

const worker = new Worker<{ to: string }>(
  'emails',
  async (job) => {
    console.log(`sent to ${job.data.to}`);
    return { sent: true };
  },
  { connection },
);

const queue = new Queue<{ to: string }>('emails', { connection });
const job = await queue.add('welcome', { to: 'user@example.com' });
// #endregion

await queue.waitForJob(job.id, 10_000);
await worker.close();
await queue.disconnect();
