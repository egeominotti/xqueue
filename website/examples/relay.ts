import { RelayClient } from 'xqueue-client';

const connection = { host: '127.0.0.1', port: 6789 };

// #region docs
const relay = new RelayClient({ connection, namespace: 'shop' });

await relay.subscribe<{ status: string }>('orders.*', (message) => {
  console.log(message.topic, message.data.status);
});

await relay.publish('orders.created', { status: 'paid' });
// #endregion

// Not shown: wait until the message above has been delivered, then exit.
const delivered = Promise.withResolvers<void>();
await relay.subscribe('orders.>', () => delivered.resolve());
await relay.publish('orders.done.sync', {});
await delivered.promise;
await relay.close();
