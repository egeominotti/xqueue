import { describe, expect, test } from 'bun:test';
import {
  ConnectionClosedError,
  decodeFrame,
  decodeMessagePackFrame,
  encodeMessagePack,
  frame,
  FrameParser,
  Queue,
  SerializationError,
  validateMessagePackFrame,
} from '../src/index.js';
import type { ConnectionLike } from '../src/connection-types.js';
import { serializeCommand } from '../src/serialization.js';
import { markTrustedEnvelope } from '../src/serialization-fast.js';

describe('MessagePack codec', () => {
  test('round-trips primitives, nested objects, arrays, dates, and binary values', () => {
    const dt = new Date('2026-05-01T12:34:56.789Z');
    const bytes = new Uint8Array([1, 2, 3, 255, 0, 42]);
    const input = {
      ok: true,
      no: false,
      nil: null,
      zero: 0,
      neg: -42,
      i16: -30000,
      u16: 65000,
      i32: -1_000_000,
      u32: 3_000_000_000,
      flt: 3.141592653589793,
      str: 'hello world',
      longStr: 'x'.repeat(300),
      arr: [1, 'two', { nested: [true, false, null] }],
      dt,
      bin: bytes,
    };
    const encoded = encodeMessagePack(input);
    validateMessagePackFrame(encoded);
    const decoded = decodeMessagePackFrame(encoded) as Record<string, unknown>;
    expect(decoded.ok).toBe(true);
    expect(decoded.no).toBe(false);
    expect(decoded.nil).toBeNull();
    expect(decoded.zero).toBe(0);
    expect(decoded.neg).toBe(-42);
    expect(decoded.i16).toBe(-30000);
    expect(decoded.u16).toBe(65000);
    expect(decoded.i32).toBe(-1_000_000);
    expect(decoded.u32).toBe(3_000_000_000);
    expect(decoded.flt).toBeCloseTo(3.141592653589793);
    expect(decoded.str).toBe('hello world');
    expect(decoded.longStr).toBe('x'.repeat(300));
    expect(decoded.arr).toEqual([1, 'two', { nested: [true, false, null] }]);
    expect((decoded.dt as Date).getTime()).toBe(dt.getTime());
    expect(decoded.bin).toBeInstanceOf(Uint8Array);
    expect(Array.from(decoded.bin as Uint8Array)).toEqual([1, 2, 3, 255, 0, 42]);
  });

  test('int64 -> float64 guard encodes >32-bit integers as 0xcb float64', () => {
    const big = 9_999_999_999_999;
    const encodedBig = encodeMessagePack(big);
    expect(encodedBig[0]).toBe(0xcb);
    expect(decodeMessagePackFrame(encodedBig)).toBe(big);

    const negBig = -9_999_999_999_999;
    const encodedNeg = encodeMessagePack(negBig);
    expect(encodedNeg[0]).toBe(0xcb);
    expect(decodeMessagePackFrame(encodedNeg)).toBe(negBig);

    const maxSafe = Number.MAX_SAFE_INTEGER;
    const encodedSafe = encodeMessagePack(maxSafe);
    expect(encodedSafe[0]).toBe(0xcb);
    expect(decodeMessagePackFrame(encodedSafe)).toBe(maxSafe);
  });

  test('distinguishes ext(0) undefined from null', () => {
    const undefBuf = encodeMessagePack(undefined);
    expect(Array.from(undefBuf)).toEqual([0xd4, 0x00, 0x00]);
    expect(decodeMessagePackFrame(undefBuf)).toBeUndefined();

    const nullBuf = encodeMessagePack(null);
    expect(Array.from(nullBuf)).toEqual([0xc0]);
    expect(decodeMessagePackFrame(nullBuf)).toBeNull();
  });

  test('preserves Unicode strings (emoji, CJK, RTL, long UTF-8)', () => {
    const payload = {
      emoji: '🚀🔥🧪✨',
      cjk: '以呂波日本語テスト',
      rtl: 'مرحبا بالعالم',
      longUnicode: 'こんにちは🌍'.repeat(120),
    };
    const decoded = decodeMessagePackFrame(encodeMessagePack(payload));
    expect(decoded).toEqual(payload);
  });

  test('enforces strict UTF-8, depth limit, extension whitelist, and no trailing bytes', () => {
    // Invalid UTF-8 inside fixstr
    const badUtf8 = Buffer.from([0xa2, 0xff, 0xfe]);
    expect(() => decodeMessagePackFrame(badUtf8)).toThrow(/UTF-8/);
    expect(() => validateMessagePackFrame(badUtf8)).toThrow(/UTF-8/);

    // Lone surrogate UTF-8 sequence (ED A0 80)
    const surrogate = Buffer.from([0xa3, 0xed, 0xa0, 0x80]);
    expect(() => decodeMessagePackFrame(surrogate)).toThrow(/UTF-8/);

    // Trailing byte
    const trailing = Buffer.from([0xc3, 0x00]);
    expect(() => decodeMessagePackFrame(trailing)).toThrow(/Trailing/);

    // Disallowed ext type 0x77
    const badExt = Buffer.from([0xd4, 0x77, 0x01]);
    expect(() => decodeMessagePackFrame(badExt)).toThrow(/Disallowed/);

    // Depth > 128 rejected
    const deep = Buffer.alloc(131);
    deep.fill(0x91, 0, 130);
    deep[130] = 0x01;
    expect(() => decodeMessagePackFrame(deep)).toThrow(/depth/i);
    expect(() => validateMessagePackFrame(deep)).toThrow(/depth/i);
  });

  test('decodes __proto__ as safe own property without polluting Object.prototype', () => {
    const raw = Buffer.concat([
      Buffer.from([0x81, 0xa9]),
      Buffer.from('__proto__'),
      Buffer.from([0x81, 0xa4]),
      Buffer.from('evil'),
      Buffer.from([0xc3]),
    ]);
    const decoded = decodeMessagePackFrame(raw) as Record<string, unknown>;
    expect(Object.prototype.hasOwnProperty.call(decoded, '__proto__')).toBe(true);
    expect(({} as Record<string, unknown>).evil).toBeUndefined();
  });
});

describe('Command serialization & FrameParser', () => {
  test('serializeCommand omits top-level undefined and rejects non-portable values', () => {
    const framed = serializeCommand({ cmd: 'PUSH', queue: 'q', extra: undefined }, 'req-1');
    const len = framed.readUInt32BE(0);
    expect(len).toBe(framed.length - 4);
    const body = decodeFrame(framed.subarray(4)) as Record<string, unknown>;
    expect(body).toEqual({ cmd: 'PUSH', queue: 'q', reqId: 'req-1' });

    expect(() => serializeCommand({ cmd: 'PUSH', n: 1n }, '1')).toThrow(SerializationError);
    expect(() => serializeCommand({ cmd: 'PUSH', n: Number.NaN }, '1')).toThrow(SerializationError);
    expect(() => serializeCommand({ cmd: 'PUSH', n: Infinity }, '1')).toThrow(SerializationError);
    expect(() => serializeCommand({ cmd: 'PUSH', fn: () => {} }, '1')).toThrow(SerializationError);
    expect(() => serializeCommand({ cmd: 'PUSH', nested: { a: undefined } }, '1')).toThrow(
      SerializationError
    );

    const cyclic: Record<string, unknown> = { cmd: 'PUSH' };
    cyclic.self = cyclic;
    expect(() => serializeCommand(cyclic as { cmd: string }, '1')).toThrow(SerializationError);
  });

  test('FrameParser reassembles fragmented headers, payloads, and coalesced frames', () => {
    const f1 = frame(encodeMessagePack({ ok: true, id: '1' }));
    const f2 = frame(encodeMessagePack({ ok: true, id: '2', payload: 'hello' }));
    const combined = Buffer.concat([f1, f2]);

    const parser = new FrameParser();
    const out: unknown[] = [];
    for (let i = 0; i < combined.length; i++) {
      for (const payload of parser.addData(combined.subarray(i, i + 1))) {
        out.push(decodeFrame(payload));
      }
    }
    expect(out).toEqual([
      { ok: true, id: '1' },
      { ok: true, id: '2', payload: 'hello' },
    ]);

    // Zero-length header rejected
    expect(() => parser.addData(Buffer.from([0, 0, 0, 0]))).toThrow(ConnectionClosedError);
  });

  test('trusted envelope fast paths match wire contract and still validate user payloads', () => {
    const pushb = {
      cmd: 'PUSHB',
      queue: 'q-fast',
      jobs: [
        { name: 'a', data: { ok: 1, nested: [true, null] } },
        { name: 'b', data: undefined },
        { name: 'c', data: null },
      ],
    };
    markTrustedEnvelope(pushb, 'PUSHB_PLAIN');
    const decPush = decodeFrame(serializeCommand(pushb, 'r-p').subarray(4)) as Record<string, unknown>;
    expect(decPush).toEqual({
      cmd: 'PUSHB',
      queue: 'q-fast',
      jobs: [{ name: 'a', data: { ok: 1, nested: [true, null] } }, { name: 'b' }, { name: 'c', data: null }],
      reqId: 'r-p',
    });

    // User payload inside trusted PUSHB_PLAIN is still strictly validated
    const badPushb = { cmd: 'PUSHB', queue: 'q-fast', jobs: [{ name: 'bad', data: { n: 1n } }] };
    markTrustedEnvelope(badPushb, 'PUSHB_PLAIN');
    expect(() => serializeCommand(badPushb, 'r-bad')).toThrow(SerializationError);

    const ackRes = {
      cmd: 'ACKB',
      ids: ['id-1', 'id-2', 'id-3'],
      tokens: ['t-1', 't-2', 't-3'],
      results: [{ v: 1 }, null, 'done'],
    };
    markTrustedEnvelope(ackRes, 'ACKB_RESULTS');
    const decAck = decodeFrame(serializeCommand(ackRes, 'r-a').subarray(4)) as Record<string, unknown>;
    expect(decAck).toEqual({
      cmd: 'ACKB',
      ids: ['id-1', 'id-2', 'id-3'],
      tokens: ['t-1', 't-2', 't-3'],
      results: [{ v: 1 }, null, 'done'],
      reqId: 'r-a',
    });

    const badAckRes = { cmd: 'ACKB', ids: ['id-1'], tokens: ['t-1'], results: [undefined] };
    markTrustedEnvelope(badAckRes, 'ACKB_RESULTS');
    expect(() => serializeCommand(badAckRes, 'r-a2')).toThrow(SerializationError);

    const relPub = {
      cmd: 'RelayPublish',
      namespace: 'ns',
      topic: 'events.tick',
      data: '{"i":1}',
      retainMs: 60_000,
      maxSize: 65_536,
    };
    markTrustedEnvelope(relPub, 'RELAY_PUB');
    const decRel = decodeFrame(serializeCommand(relPub, 'r-r').subarray(4)) as Record<string, unknown>;
    expect(decRel).toEqual({ ...relPub, reqId: 'r-r' });
  });

  test('readMap inline fast paths decode empty arrays, ASCII/UTF-8 fixstr, str8 UUIDs, and float64 timestamps', () => {
    const sample = {
      id: '0196a1b2-c3d4-7e5f-8000-00000000abcd', // 36-byte str8 (0xd9)
      queue: 'orders', // fixstr ASCII
      utf8Short: 'café🚀', // fixstr UTF-8
      utf8Str8: '日本語テスト-'.repeat(6), // str8 UTF-8 (>31 bytes)
      tags: [], // 0x90 empty array
      createdAt: 1_766_500_000_123, // 0xcb float64
      startedAt: 1_766_500_000_456,
    };
    expect(decodeMessagePackFrame(encodeMessagePack(sample))).toEqual(sample);

    // Invalid UTF-8 inside str8 value of a map must still throw
    const badMapStr8 = Buffer.concat([
      Buffer.from([0x81, 0xa1, 0x61, 0xd9, 0x02, 0xff, 0xfe]),
    ]);
    expect(() => decodeMessagePackFrame(badMapStr8)).toThrow(/UTF-8/);
  });

  test('Queue.addBulk serializes mixed batches with data: undefined without SerializationError', async () => {
    let captured: Record<string, unknown> | undefined;
    const fakeConn: ConnectionLike = {
      connect: async () => {},
      ping: async () => true,
      close: () => {},
      call: async <R>(cmd: Record<string, unknown> & { cmd: string }) => {
        // Run the real wire serializer so nested `data: undefined` throws if present!
        const framed = serializeCommand(cmd, 'req-bulk');
        captured = decodeFrame(framed.subarray(4)) as Record<string, unknown>;
        return { ok: true, ids: ['id-1', 'id-2'] } as unknown as R;
      },
    };
    const q = new Queue('mixed-q', { connection: fakeConn });
    const jobs = await q.addBulk([
      { name: 'plain-undef', data: undefined },
      { name: 'with-opts', data: { ok: 1 }, opts: { priority: 5 } },
    ]);
    expect(jobs).toHaveLength(2);
    expect(captured?.jobs).toEqual([
      { name: 'plain-undef' },
      { name: 'with-opts', data: { ok: 1 }, priority: 5 },
    ]);
  });
});
