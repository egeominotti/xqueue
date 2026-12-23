import { afterAll, beforeAll, expect, test } from 'bun:test';
import { type Broker, runExample, startBroker } from './broker';

let broker: Broker;
beforeAll(async () => {
  broker = await startBroker();
});
afterAll(() => broker?.stop());

test('quickstart.ts adds one job and processes it', async () => {
  const result = await runExample('quickstart.ts', broker);
  expect(result.stderr).toBe('');
  expect(result.stdout).toContain('sent to user@example.com');
  expect(result.code).toBe(0);
});

test('quickstart.sh pushes with the CLI and shows the queue counts', async () => {
  const result = await runExample('quickstart.sh', broker);
  expect(result.stdout).toMatch(/"waiting":\s*1/);
  expect(result.code).toBe(0);
});

test('http.sh pushes, pulls, and acknowledges one job', async () => {
  const own = await startBroker();
  try {
    const result = await runExample('http.sh', own);
    expect(result.stdout.match(/"ok":true/g)).toHaveLength(3);
    expect(result.code).toBe(0);
  } finally {
    await own.stop();
  }
});
