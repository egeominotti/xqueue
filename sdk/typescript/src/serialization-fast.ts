/** Trusted SDK-envelope fast serializer (all user payloads still pass full validation). */

import type { Command } from './connection-types.js';
import { writeContainerHeader } from './msgpack-encode.js';
import { type Slab, writeNum, writeStr } from './msgpack-slab.js';

export type TrustedEnvelopeKind = 'PUSHB_PLAIN' | 'ACKB_PLAIN' | 'ACKB_RESULTS' | 'RELAY_PUB';

export interface TrustedWriteHooks {
  readonly chargeNode: (bytes?: number) => void;
  readonly writeValidatedValue: (s: Slab, value: unknown, depth: number) => void;
  readonly invalid: (reason: string) => never;
}

const trustedEnvelopes = new WeakMap<object, TrustedEnvelopeKind>();

/** Internal brand for SDK-constructed command envelopes (untrusted user data still fully validated). */
export function markTrustedEnvelope(cmd: object, kind: TrustedEnvelopeKind): void {
  trustedEnvelopes.set(cmd, kind);
}

function writeStringArray(s: Slab, arr: string[], h: TrustedWriteHooks): void {
  h.chargeNode();
  writeContainerHeader(s, arr.length, 0x90, 0xdc, 0xdd);
  for (let i = 0; i < arr.length; i++) {
    const v = arr[i];
    h.chargeNode(v.length);
    writeStr(s, v);
  }
}

export function tryWriteTrustedCommand(
  s: Slab,
  command: Command,
  reqId: string,
  h: TrustedWriteHooks
): boolean {
  const kind = trustedEnvelopes.get(command);
  if (kind === undefined) return false;
  if (kind === 'PUSHB_PLAIN') {
    const q = command.queue as string;
    const jobs = command.jobs as Array<{ name: unknown; data: unknown }>;
    h.chargeNode(q.length + reqId.length + 22);
    writeContainerHeader(s, 4, 0x80, 0xde, 0xdf);
    writeStr(s, 'cmd');
    writeStr(s, 'PUSHB');
    writeStr(s, 'queue');
    writeStr(s, q);
    writeStr(s, 'jobs');
    writeContainerHeader(s, jobs.length, 0x90, 0xdc, 0xdd);
    for (let i = 0; i < jobs.length; i++) {
      const item = jobs[i];
      if (typeof item.name !== 'string') h.invalid('job name must be a string');
      if (item.data === undefined) {
        h.chargeNode(item.name.length + 4);
        writeContainerHeader(s, 1, 0x80, 0xde, 0xdf);
        writeStr(s, 'name');
        writeStr(s, item.name);
      } else {
        h.chargeNode(item.name.length + 8);
        writeContainerHeader(s, 2, 0x80, 0xde, 0xdf);
        writeStr(s, 'name');
        writeStr(s, item.name);
        writeStr(s, 'data');
        h.writeValidatedValue(s, item.data, 3);
      }
    }
    writeStr(s, 'reqId');
    writeStr(s, reqId);
    return true;
  }
  if (kind === 'ACKB_PLAIN' || kind === 'ACKB_RESULTS') {
    const ids = command.ids as string[];
    const tokens = command.tokens as string[];
    const withRes = kind === 'ACKB_RESULTS';
    h.chargeNode(reqId.length + 24);
    writeContainerHeader(s, withRes ? 5 : 4, 0x80, 0xde, 0xdf);
    writeStr(s, 'cmd');
    writeStr(s, 'ACKB');
    writeStr(s, 'ids');
    writeStringArray(s, ids, h);
    writeStr(s, 'tokens');
    writeStringArray(s, tokens, h);
    if (withRes) {
      const results = command.results as unknown[];
      h.chargeNode();
      writeStr(s, 'results');
      writeContainerHeader(s, results.length, 0x90, 0xdc, 0xdd);
      for (let i = 0; i < results.length; i++) h.writeValidatedValue(s, results[i], 2);
    }
    writeStr(s, 'reqId');
    writeStr(s, reqId);
    return true;
  }
  // RELAY_PUB: all 6 fields pre-validated primitives in RelayClient.publish()
  const ns = command.namespace as string;
  const topic = command.topic as string;
  const data = command.data as string;
  h.chargeNode(ns.length + topic.length + data.length + reqId.length + 48);
  writeContainerHeader(s, 7, 0x80, 0xde, 0xdf);
  writeStr(s, 'cmd');
  writeStr(s, 'RelayPublish');
  writeStr(s, 'namespace');
  writeStr(s, ns);
  writeStr(s, 'topic');
  writeStr(s, topic);
  writeStr(s, 'data');
  writeStr(s, data);
  writeStr(s, 'retainMs');
  writeNum(s, command.retainMs as number);
  writeStr(s, 'maxSize');
  writeNum(s, command.maxSize as number);
  writeStr(s, 'reqId');
  writeStr(s, reqId);
  return true;
}
