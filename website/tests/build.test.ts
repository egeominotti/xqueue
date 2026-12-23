import { afterAll, beforeAll, expect, test } from 'bun:test';
import { type Broker, runExample, startBroker } from './broker';

let broker: Broker;
beforeAll(async () => {
  broker = await startBroker();
});
afterAll(() => broker?.stop());

async function run(file: string) {
  const result = await runExample(file, broker);
  expect(result.stderr).toBe('');
  expect(result.code).toBe(0);
  return result.stdout;
}

test('queues.ts runs the urgent job before the normal one', async () => {
  const lines = (await run('queues.ts')).trim().split('\n');
  expect(lines).toEqual(['urgent to bo@example.com', 'normal to ana@example.com']);
});

test('workers.ts fails once, then succeeds through a retry', async () => {
  const lines = (await run('workers.ts')).trim().split('\n');
  expect(lines).toEqual(['attempt 1 failed: gateway timeout', 'done on attempt 2']);
});

test('flows.ts runs the parent after it reads both child results', async () => {
  expect(await run('flows.ts')).toContain('report built from 2 children');
});

test('cron.sh adds, lists, and deletes a cron named nightly', async () => {
  const stdout = await run('cron.sh');
  expect(stdout).toContain('"name": "nightly"');
  expect(stdout).toContain('"schedule": "0 2 * * *"');
  expect(stdout.match(/"ok": true/g)).toHaveLength(3);
});

test('relay.ts receives orders.created through the orders.* pattern', async () => {
  expect((await run('relay.ts')).trim()).toBe('orders.created paid');
});
