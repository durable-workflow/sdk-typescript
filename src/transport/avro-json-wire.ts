// Avro JSON payloads on the wire (server#1598). With the transport's
// `avroJson` option, a request whose route the Server admits sends each
// inline binary envelope as `{"codec":"avro-json","value":<datum>}`, and
// every answer's Avro JSON envelopes are turned back into the binary
// envelopes a binary worker would have received, so the rest of the SDK only
// ever sees binary. Both directions keep each map's entries in the order
// they arrive, which is why they work on JSON text rather than on parsed
// objects: `JSON.parse` moves integer-like keys to the front.
//
// It mirrors the routes, discovery rules and fallback of the Go SDK's
// internal/transport/avro_json.go.

import { avroJsonToPayload, payloadToAvroJson } from '../codec/avro-json.ts';
import { serverAtLeast } from './version.ts';

/** The ingress discovery members, under the top-level `capabilities` of `GET /api/cluster/info`. */
export const AVRO_JSON_MEMBERS = {
  signal: 'avro_json_signal_input_v1',
  selectedRunSignal: 'avro_json_selected_run_signal_input_v1',
  signalWithStart: 'avro_json_signal_with_start_input_v1',
  update: 'avro_json_update_input_v1',
  messageStream: 'avro_json_message_stream_input_v1',
  activityWorker: 'avro_json_activity_worker_input_v1',
  workflowWorker: 'avro_json_workflow_worker_input_v1',
} as const;

/** The workflow-task responses registration flag whose descriptor promises maps in stored order (server#1794). */
export const AVRO_JSON_RESPONSES_V2 = 'avro_json_workflow_task_responses_v2';

/**
 * Native 3.56.0 and older stored Avro JSON input maps in UTF-8 key order,
 * not in the order the writer sent. Avro JSON is used only with a later
 * Server, so a map replays in the order workflow code first saw.
 */
const MAP_ORDER_RELEASE = [3, 57, 0] as const;
const DISCOVERY_TTL_MS = 60_000;
const DEFAULT_PAYLOAD_BYTES = 2 * 1024 * 1024;
const MAX_SCAN_DEPTH = 1024;

/** The payload members of each workflow command that the workflow-worker admission converts. */
const COMMAND_MEMBERS: Readonly<Record<string, readonly string[]>> = {
  complete_workflow: ['result'],
  schedule_activity: ['arguments'],
  start_child_workflow: ['arguments'],
  continue_as_new: ['arguments'],
  complete_update: ['result'],
  record_side_effect: ['result'],
  record_local_activity: ['arguments', 'result'],
  start_service_operation: ['request_payload'],
  upsert_memo: ['entries'],
  signal_external_workflow: ['arguments'],
};

const SEGMENT = '[^/]+';
const SIGNAL = new RegExp(`^/workflows/${SEGMENT}/signal/${SEGMENT}$`);
const SELECTED_RUN_SIGNAL = new RegExp(`^/workflows/${SEGMENT}/runs/${SEGMENT}/signal/${SEGMENT}$`);
const SIGNAL_WITH_START = new RegExp(`^/workflows/${SEGMENT}/signal-with-start/${SEGMENT}$`);
const UPDATE = new RegExp(`^/workflows/${SEGMENT}(?:/runs/${SEGMENT})?/update/${SEGMENT}$`);
const MESSAGE_STREAM = new RegExp(`^/workflows/${SEGMENT}/message-streams/${SEGMENT}/messages$`);
const ACTIVITY_REPORT = new RegExp(`^/worker/activity-tasks/${SEGMENT}/(complete|fail|heartbeat)$`);
const WORKFLOW_COMMANDS = new RegExp(`^/worker/workflow-tasks/${SEGMENT}/(?:complete|cancellation-scopes/checkpoint)$`);
const QUERY_COMPLETE = new RegExp(`^/worker/query-tasks/${SEGMENT}/complete$`);

type Step = string | number;

/** The discovery member that gates a request, and the payload members it converts. */
export interface AvroJsonRoute {
  readonly member: string;
  readonly slots: readonly (readonly Step[])[];
  /** The whole body is bounded by the workflow-task completion limit. */
  readonly completion: boolean;
}

function record(value: unknown): Record<string, unknown> | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? (value as Record<string, unknown>) : null;
}

function keyed(body: Record<string, unknown>, key: string, member: string, slots: readonly (readonly Step[])[]): AvroJsonRoute | null {
  // A signal or update converts only with a request key, and a stream append
  // only with a message key, so a retry in either encoding returns the
  // original receipt.
  const value = body[key];
  return typeof value === 'string' && value !== '' ? { member, slots, completion: false } : null;
}

function commandSlots(commands: unknown, prefix: readonly Step[]): Step[][] {
  if (!Array.isArray(commands)) {
    return [];
  }
  const slots: Step[][] = [];
  commands.forEach((command, index) => {
    const type = record(command)?.['type'];
    for (const member of typeof type === 'string' ? (COMMAND_MEMBERS[type] ?? []) : []) {
      slots.push([...prefix, index, member]);
    }
  });
  return slots;
}

/** The Avro JSON route of a `POST` to `path` (relative to `/api`), or `null` to keep it binary. */
export function avroJsonRoute(path: string, body: Record<string, unknown>): AvroJsonRoute | null {
  const input = [['input']];
  if (SIGNAL.test(path)) {
    return keyed(body, 'request_id', AVRO_JSON_MEMBERS.signal, input);
  }
  if (SELECTED_RUN_SIGNAL.test(path)) {
    return keyed(body, 'request_id', AVRO_JSON_MEMBERS.selectedRunSignal, input);
  }
  if (SIGNAL_WITH_START.test(path)) {
    // The start input has no Server gate and stays binary.
    return keyed(body, 'request_id', AVRO_JSON_MEMBERS.signalWithStart, [['signal_input']]);
  }
  if (UPDATE.test(path)) {
    return keyed(body, 'request_id', AVRO_JSON_MEMBERS.update, input);
  }
  if (MESSAGE_STREAM.test(path)) {
    return keyed(body, 'message_id', AVRO_JSON_MEMBERS.messageStream, input);
  }
  const activity = ACTIVITY_REPORT.exec(path);
  if (activity !== null) {
    const slot = activity[1] === 'complete' ? ['result'] : activity[1] === 'fail' ? ['failure', 'details'] : ['details'];
    return { member: AVRO_JSON_MEMBERS.activityWorker, slots: [slot], completion: false };
  }
  if (WORKFLOW_COMMANDS.test(path)) {
    return { member: AVRO_JSON_MEMBERS.workflowWorker, slots: commandSlots(body['commands'], ['commands']), completion: true };
  }
  if (QUERY_COMPLETE.test(path)) {
    return { member: AVRO_JSON_MEMBERS.workflowWorker, slots: [['result_envelope']], completion: false };
  }
  return null;
}

/** Whether a discovery descriptor is exactly `{"supported": true, "version": version}`. */
export function advertised(descriptor: unknown, version: number): boolean {
  const fields = record(descriptor);
  return fields !== null && fields['supported'] === true && fields['version'] === version;
}

/** The UTF-8 length of a string, without encoding it. */
export function utf8Length(text: string): number {
  let length = 0;
  for (let index = 0; index < text.length; index++) {
    const code = text.charCodeAt(index);
    if (code < 0x80) {
      length += 1;
    } else if (code < 0x800) {
      length += 2;
    } else if (code >= 0xd800 && code <= 0xdbff && index + 1 < text.length && (text.charCodeAt(index + 1) & 0xfc00) === 0xdc00) {
      length += 4;
      index++;
    } else {
      length += 3;
    }
  }
  return length;
}

function randomNonce(): string {
  const crypto = (globalThis as { crypto?: { randomUUID?: () => string } }).crypto;
  return typeof crypto?.randomUUID === 'function' ? crypto.randomUUID() : `${Date.now().toString(36)}${Math.random().toString(36).slice(2)}`;
}

/**
 * The Avro JSON datum of an exact inline binary envelope, or `null` to keep
 * it binary: an external reference, another shape, a frame the codec
 * refuses or that is over the Server's bounds, or a datum longer than the
 * payload limit.
 */
function datumOf(envelope: unknown, payloadLimit: number): string | null {
  const fields = record(envelope);
  if (fields === null || Object.keys(fields).length !== 2 || fields['codec'] !== 'avro' || typeof fields['blob'] !== 'string') {
    return null;
  }
  try {
    const datum = payloadToAvroJson(fields['blob']);
    return datum.length > payloadLimit ? null : datum;
  } catch {
    return null;
  }
}

/** Returns a copy of `node` with the value at `path` replaced by `convert(value)`, or `undefined` when nothing changed. */
function replaceAt(node: unknown, path: readonly Step[], convert: (value: unknown) => unknown): unknown {
  if (path.length === 0) {
    return convert(node);
  }
  const [head, ...rest] = path;
  if (typeof head === 'number') {
    if (!Array.isArray(node) || head < 0 || head >= node.length) {
      return undefined;
    }
    const next = replaceAt(node[head], rest, convert);
    if (next === undefined) {
      return undefined;
    }
    const copy = [...node];
    copy[head] = next;
    return copy;
  }
  const fields = record(node);
  if (fields === null || !Object.hasOwn(fields, head!)) {
    return undefined;
  }
  const next = replaceAt(fields[head!], rest, convert);
  if (next === undefined) {
    return undefined;
  }
  return { ...fields, [head!]: next };
}

/**
 * The JSON text of `body` with the binary envelope at each slot written as
 * Avro JSON, or `null` to send the binary body: nothing to convert, or a
 * converted body over `budget` that its binary form was not already over.
 */
export function avroJsonBody(body: Record<string, unknown>, route: AvroJsonRoute, payloadLimit: number, budget: number): string | null {
  const nonce = randomNonce();
  const datums: string[] = [];
  let converted: unknown = body;
  for (const slot of route.slots) {
    const next = replaceAt(converted, slot, (value) => {
      const datum = datumOf(value, payloadLimit);
      if (datum === null) {
        return undefined;
      }
      datums.push(datum);
      return `\u0000avro-json:${nonce}:${datums.length - 1}`;
    });
    if (next !== undefined) {
      converted = next;
    }
  }
  if (datums.length === 0) {
    return null;
  }
  let text = JSON.stringify(converted);
  datums.forEach((datum, index) => {
    const marker = JSON.stringify(`\u0000avro-json:${nonce}:${index}`);
    const at = text.indexOf(marker);
    text = `${text.slice(0, at)}{"codec":"avro-json","value":${datum}}${text.slice(at + marker.length)}`;
  });
  const length = utf8Length(text);
  if (length > budget && length > utf8Length(JSON.stringify(body))) {
    return null;
  }
  return text;
}

/**
 * Whether a 422 refusal means the answering instance has the member's switch
 * off. Native answers `unsupported_payload_codec` on some routes and a
 * `validation_failed` whose message or errors start with it on others.
 * Either way it wrote nothing, so a binary resend is the first write.
 */
export function unsupportedPayloadCodec(status: number, body: Record<string, unknown> | null): boolean {
  if (status !== 422 || body === null) {
    return false;
  }
  const reason = body['reason'];
  const code = body['code'];
  if (reason === 'unsupported_payload_codec' || ((reason === undefined || reason === '') && code === 'unsupported_payload_codec')) {
    return true;
  }
  if (reason !== 'validation_failed' && ((reason !== undefined && reason !== '') || code !== 'validation_failed')) {
    return false;
  }
  const messages: unknown[] = [body['message']];
  for (const field of ['errors', 'validation_errors']) {
    const members = record(body[field]);
    for (const value of Object.values(members ?? {})) {
      if (Array.isArray(value)) {
        messages.push(...(value as unknown[]));
      } else {
        messages.push(value);
      }
    }
  }
  return messages.some((message) => typeof message === 'string' && message.startsWith('unsupported_payload_codec'));
}

class MalformedJson extends Error {}

/** Finds the Avro JSON envelopes in JSON text, by their spans and datum text. */
class EnvelopeScanner {
  readonly #text: string;
  #pos = 0;
  readonly found: Array<{ start: number; end: number; datum: string }> = [];

  constructor(text: string) {
    this.#text = text;
  }

  scan(): void {
    this.#value(0);
    this.#whitespace();
    if (this.#pos !== this.#text.length) {
      throw new MalformedJson();
    }
  }

  #whitespace(): void {
    const text = this.#text;
    while (this.#pos < text.length) {
      const char = text.charCodeAt(this.#pos);
      if (char !== 0x20 && char !== 0x0a && char !== 0x0d && char !== 0x09) {
        return;
      }
      this.#pos++;
    }
  }

  #value(depth: number): void {
    if (depth > MAX_SCAN_DEPTH) {
      throw new MalformedJson();
    }
    this.#whitespace();
    const char = this.#text[this.#pos];
    if (char === '{') {
      this.#object(depth);
    } else if (char === '[') {
      this.#array(depth);
    } else if (char === '"') {
      this.#string();
    } else {
      const start = this.#pos;
      while (this.#pos < this.#text.length && !',}] \n\r\t'.includes(this.#text[this.#pos]!)) {
        this.#pos++;
      }
      if (this.#pos === start) {
        throw new MalformedJson();
      }
    }
  }

  #string(): void {
    const text = this.#text;
    this.#pos++;
    while (this.#pos < text.length) {
      const char = text[this.#pos];
      if (char === '\\') {
        this.#pos += 2;
      } else if (char === '"') {
        this.#pos++;
        return;
      } else {
        this.#pos++;
      }
    }
    throw new MalformedJson();
  }

  #array(depth: number): void {
    this.#pos++;
    this.#whitespace();
    if (this.#text[this.#pos] === ']') {
      this.#pos++;
      return;
    }
    for (;;) {
      this.#value(depth + 1);
      this.#whitespace();
      const char = this.#text[this.#pos++];
      if (char === ']') {
        return;
      }
      if (char !== ',') {
        throw new MalformedJson();
      }
    }
  }

  #object(depth: number): void {
    const start = this.#pos;
    const mark = this.found.length;
    const members: Array<{ key: string; start: number; end: number }> = [];
    this.#pos++;
    this.#whitespace();
    if (this.#text[this.#pos] === '}') {
      this.#pos++;
      return;
    }
    for (;;) {
      this.#whitespace();
      if (this.#text[this.#pos] !== '"') {
        throw new MalformedJson();
      }
      const keyStart = this.#pos;
      this.#string();
      const key = JSON.parse(this.#text.slice(keyStart, this.#pos)) as string;
      this.#whitespace();
      if (this.#text[this.#pos++] !== ':') {
        throw new MalformedJson();
      }
      this.#whitespace();
      const valueStart = this.#pos;
      this.#value(depth + 1);
      members.push({ key, start: valueStart, end: this.#pos });
      this.#whitespace();
      const char = this.#text[this.#pos++];
      if (char === '}') {
        break;
      }
      if (char !== ',') {
        throw new MalformedJson();
      }
    }
    if (members.length !== 2) {
      return;
    }
    const codec = members.find((member) => member.key === 'codec');
    const value = members.find((member) => member.key === 'value');
    if (codec === undefined || value === undefined || this.#text.slice(codec.start, codec.end) !== '"avro-json"') {
      return;
    }
    // Nothing inside an envelope is another envelope.
    this.found.length = mark;
    this.found.push({ start, end: this.#pos, datum: this.#text.slice(value.start, value.end) });
  }
}

/**
 * Turns every `{"codec":"avro-json","value":…}` envelope in a JSON answer
 * back into the binary envelope `{"codec":"avro","blob":…}` of the same
 * bytes, writing each map's entries in the order received. Text with no
 * envelope, or text that is not JSON, is returned unchanged. A datum that is
 * not one valid Value throws the codec's `CodecError`.
 */
export function binaryEnvelopes(text: string): string {
  if (!text.includes('"avro-json"')) {
    return text;
  }
  const scanner = new EnvelopeScanner(text);
  try {
    scanner.scan();
  } catch (error) {
    if (error instanceof MalformedJson || error instanceof SyntaxError) {
      return text;
    }
    throw error;
  }
  if (scanner.found.length === 0) {
    return text;
  }
  let out = '';
  let at = 0;
  for (const envelope of scanner.found.sort((left, right) => left.start - right.start)) {
    out += `${text.slice(at, envelope.start)}{"codec":"avro","blob":${JSON.stringify(avroJsonToPayload(envelope.datum))}}`;
    at = envelope.end;
  }
  return out + text.slice(at);
}

/** What one discovery read says about Avro JSON. */
interface AvroJsonDiscovery {
  readonly read: number;
  readonly members: ReadonlySet<string>;
  readonly responses: boolean;
  readonly payloadBytes: number;
  readonly completionBytes: number;
}

/** The Avro JSON state one transport shares across its requests: discovery and the members refused since. */
export class AvroJsonState {
  #discovery: AvroJsonDiscovery | null = null;
  #pending: Promise<AvroJsonDiscovery> | null = null;
  #unavailable = new Set<string>();
  readonly #now: () => number;

  constructor(now: () => number = Date.now) {
    this.#now = now;
  }

  /**
   * The discovery, read through `read` when missing or older than a minute.
   * A failed read is remembered as advertising nothing until the next read.
   */
  async discovery(read: () => Promise<Record<string, unknown>>): Promise<AvroJsonDiscovery> {
    const now = this.#now();
    const cached = this.#discovery;
    if (cached !== null && now >= cached.read && now - cached.read < DISCOVERY_TTL_MS) {
      return cached;
    }
    this.#pending ??= (async () => {
      let info: Record<string, unknown> = {};
      try {
        info = await read();
      } catch {
        info = {};
      }
      const discovery = this.#remember(info);
      this.#pending = null;
      return discovery;
    })();
    return this.#pending;
  }

  #remember(info: Record<string, unknown>): AvroJsonDiscovery {
    const version = typeof info['version'] === 'string' ? info['version'] : '';
    const ordered = serverAtLeast(version, MAP_ORDER_RELEASE);
    const capabilities = record(info['capabilities']) ?? {};
    const members = new Set<string>();
    if (ordered) {
      for (const member of Object.values(AVRO_JSON_MEMBERS)) {
        if (advertised(capabilities[member], 1)) {
          members.add(member);
        }
      }
    }
    const worker = record(record(info['worker_protocol'])?.['server_capabilities']) ?? {};
    const limits = record(info['limits']);
    const positive = (value: unknown, fallback: number): number => (typeof value === 'number' && Number.isSafeInteger(value) && value > 0 ? value : fallback);
    const payloadBytes = positive(limits?.['max_payload_bytes'], DEFAULT_PAYLOAD_BYTES);
    const discovery = Object.freeze({
      read: this.#now(),
      members,
      responses: ordered && advertised(worker[AVRO_JSON_RESPONSES_V2], 2),
      payloadBytes,
      completionBytes: positive(limits?.['max_workflow_task_completion_bytes'], payloadBytes),
    });
    this.#discovery = discovery;
    this.#unavailable = new Set();
    return discovery;
  }

  /** Whether `member` is advertised and no Server refused it since the last read. */
  available(discovery: AvroJsonDiscovery, member: string): boolean {
    return discovery.members.has(member) && !this.#unavailable.has(member);
  }

  /** Remembers that an instance refused `member`, until the next discovery read. */
  refuse(member: string): void {
    this.#unavailable.add(member);
  }
}
