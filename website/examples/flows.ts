import { FlowProducer, Queue, Worker } from 'xqueue-client';

// #region docs
const connection = { host: '127.0.0.1', port: 6789 };

const fetcher = new Worker<{ source: string }>(
  'etl',
  async (job) => ({ source: job.data.source, rows: 120 }),
  { connection },
);

const builder = new Worker<{ month: string }>(
  'reports',
  async (job) => {
    const results = await job.getChildrenValues();
    console.log(`report built from ${Object.keys(results).length} children`);
  },
  { connection },
);

const flow = new FlowProducer({ connection });
const tree = await flow.add({
  name: 'report',
  queueName: 'reports',
  data: { month: '2026-01' },
  children: [
    { name: 'fetch-sales', queueName: 'etl', data: { source: 'sales' } },
    { name: 'fetch-costs', queueName: 'etl', data: { source: 'costs' } },
  ],
});
// #endregion

const reports = new Queue('reports', { connection });
await reports.waitForJob(tree.job.id, 10_000);
await Promise.all([fetcher.close(), builder.close()]);
await flow.close();
await reports.disconnect();
