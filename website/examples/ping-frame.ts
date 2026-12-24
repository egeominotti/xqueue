// #region docs
import { connect } from 'node:net';

// {"cmd":"Ping"} in MessagePack: a map with one entry, then two short strings.
const body = Buffer.from([0x81, 0xa3, ...Buffer.from('cmd'), 0xa4, ...Buffer.from('Ping')]);
const header = Buffer.alloc(4);
header.writeUInt32BE(body.length); // 4-byte big-endian length

const socket = connect(6789, '127.0.0.1', () => socket.write(Buffer.concat([header, body])));
let received = Buffer.alloc(0);

socket.on('data', (chunk) => {
  received = Buffer.concat([received, chunk]);
  if (received.length < 4 || received.length < 4 + received.readUInt32BE(0)) return;
  const reply = received.subarray(4, 4 + received.readUInt32BE(0));
  // The reply is {"ok":true,"data":{"pong":true,"time":<ms>}}.
  const pongTrue = Buffer.from([0xa4, ...Buffer.from('pong'), 0xc3]);
  if (reply.includes(pongTrue)) console.log('pong');
  else process.exitCode = 1;
  socket.end();
});
// #endregion

socket.on('error', (error) => {
  console.error(error.message);
  process.exitCode = 1;
});
