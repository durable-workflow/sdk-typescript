// The histories the test environment writes, against those a real Server
// recorded for the same workflows (test/testing/server-histories.json, by
// test/integration/test-environment.integration.ts). A field that the SDK reads
// and the environment leaves out, or one that the Server doesn't write, lets a
// workflow pass here and fail on a Server.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { fromEnvelope, type HistoryEvent, replay } from '../../src/index.ts';
import { type Case, cases, playHere } from './cases.ts';

type Whose = 'run' | 'child';
interface Recorded {
  server: string;
  sdk: string;
  cases: Record<string, Partial<Record<Whose, HistoryEvent[]>>>;
}
const recorded = JSON.parse(readFileSync(new URL('server-histories.json', import.meta.url), 'utf8')) as Recorded;

const isObject = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === 'object';

/** Every field of a payload, as `cancellation.root_context.reason`; the entries of a list count as one. */
function fieldsOf(value: unknown, path = '', found = new Set<string>()): Set<string> {
  if (Array.isArray(value)) {
    for (const entry of value) {
      found.add(`${path}[]`);
      fieldsOf(entry, `${path}[]`, found);
    }
  } else if (isObject(value)) {
    for (const [key, entry] of Object.entries(value)) {
      const field = path === '' ? key : `${path}.${key}`;
      found.add(field);
      fieldsOf(entry, field, found);
    }
  }
  return found;
}

/** The same payload; `read` is called with each field that is looked at. */
function watched<T>(value: T, read: (field: string) => void, path = ''): T {
  if (!isObject(value)) {
    return value;
  }
  return new Proxy(value, {
    get(target, key, receiver) {
      const entry: unknown = Reflect.get(target, key, receiver);
      if (typeof key !== 'string' || (Array.isArray(target) && !/^\d+$/.test(key))) {
        return entry;
      }
      const field = Array.isArray(target) ? `${path}[]` : path === '' ? key : `${path}.${key}`;
      if (Object.hasOwn(target, key)) {
        read(field);
      }
      return watched(entry, read, field);
    },
  }) as T;
}

const add = (map: Map<string, Set<string>>, type: string, fields: Iterable<string>): void => {
  const known = map.get(type) ?? map.set(type, new Set()).get(type) as Set<string>;
  for (const field of fields) {
    known.add(field);
  }
};

/** What the SDK reads of the Server's history, event type by event type. */
async function readsOf(entry: Case, whose: Whose, history: readonly HistoryEvent[]): Promise<Map<string, Set<string>>> {
  const reads = new Map<string, Set<string>>();
  const workflow = whose === 'run' ? entry.workflow : entry.children?.[0];
  const events = history.map((event) => ({ ...event, payload: watched(event.payload, (field) => add(reads, event.event_type, [field])) }));
  // The history of a run that another one continues as doesn't have its input.
  await replay(workflow as never, events, { decodePayload: (payload) => fromEnvelope(payload as never), ...(history.some(({ payload }) => typeof payload['continued_from_run_id'] === 'string') ? { input: [0] } : {}) });
  return reads;
}

const written = (history: readonly HistoryEvent[]): Map<string, Set<string>> => {
  const fields = new Map<string, Set<string>>();
  for (const { event_type: type, payload } of history) {
    add(fields, type, fieldsOf(payload));
  }
  return fields;
};

/** Event types of a real run that the environment leaves out: the Server's own bookkeeping, which the SDK passes over. */
const NOT_WRITTEN: Readonly<Record<string, string>> = {
  ActivityCancellationAcknowledged: 'the worker confirms to the Server that a cancelled activity has stopped',
  ActivityHeartbeatRecorded: 'a heartbeat of an activity; in the environment only a local activity records them',
  MessageCursorAdvanced: 'how far the Server has handed out signals and updates',
  StartAccepted: 'the client\'s command before the run starts',
};

/** Fields the Server writes in versions newer than `recorded.server` (see durable-workflow/server#2042). */
const ADDED_AFTER_RECORDING: Readonly<Record<string, ReadonlySet<string>>> = {
  ChildWorkflowScheduled: new Set(['arguments', 'arguments.codec', 'arguments.blob', 'payload_codec']),
};

describe('the test environment writes the fields a Server records', () => {
  test('the recording says where it comes from', () => {
    assert.match(recorded.server, /^\d+\.\d+\.\d+/);
    assert.match(recorded.sdk, /^@durable-workflow\/sdk v\d/);
    assert.deepEqual(Object.keys(recorded.cases), cases.map(({ name }) => name));
  });

  for (const entry of cases) {
    test(entry.name, async () => {
      const here: Partial<Record<Whose, readonly HistoryEvent[]>> = {};
      await playHere(entry, (whose, events) => {
        here[whose] = events as readonly HistoryEvent[];
      });
      for (const [whose, history] of Object.entries(recorded.cases[entry.name] ?? {}) as [Whose, HistoryEvent[]][]) {
        const server = written(history);
        const environment = written(here[whose] as readonly HistoryEvent[]);
        const reads = await readsOf(entry, whose, history);
        const absent = [...server.keys()].filter((type) => !environment.has(type) && NOT_WRITTEN[type] === undefined);
        const invented = [...environment.keys()].filter((type) => !server.has(type));
        assert.deepEqual({ absent, invented }, { absent: [], invented: [] }, 'event types');
        for (const [type, fields] of environment) {
          const real = server.get(type) as Set<string>;
          const newer = ADDED_AFTER_RECORDING[type];
          assert.deepEqual([...fields].filter((field) => !real.has(field) && !newer?.has(field)), [], `${type} has fields here that the Server doesn't record`);
          assert.deepEqual([...(reads.get(type) ?? [])].filter((field) => !fields.has(field)), [], `${type} lacks fields here that the SDK reads in the Server's`);
        }
      }
    });
  }
});
