// Compares a step's arguments with the recorded ones during replay. All SDKs
// share the rules: the order of map keys doesn't matter, a null field equals a
// missing one, and numbers are equal when their exact values are. The cases are
// in conformance/argument-comparison of the durable-workflow/.github repository.

import { CodecError } from '../codec/errors.ts';
import { fromEnvelope, toEnvelope } from '../transport/payload.ts';

const PLAIN_KEY = /^[A-Za-z_][A-Za-z0-9_]*$/;
const MAX_SHOWN_VALUE = 120;
const MAX_SHOWN_DIFFERENCES = 5;

/** Stands for an element that one of two lists doesn't have. */
const MISSING = Symbol('nothing');

/** A place where two values differ. */
export interface ArgumentDifference {
  /** The place, such as `[0].order.items[1].price`. */
  readonly path: string;
  /** The value in history. */
  readonly recorded: unknown;
  /** The value that the code gives the step now. */
  readonly current: unknown;
}

/** A step whose arguments differ from the recorded ones. */
export interface ChangedArguments {
  /** The kind of step; `signal` is a signal to another workflow. */
  readonly kind: 'activity' | 'local activity' | 'child workflow' | 'signal';
  /** The activity type, child workflow type, or signal name. */
  readonly name: string;
  /** The step's position in the workflow. */
  readonly sequence: number;
  /** Every place that differs. */
  readonly differences: readonly ArgumentDifference[];
}

const isNumber = (value: unknown): value is number | bigint => typeof value === 'number' || typeof value === 'bigint';
const isMap = (value: unknown): value is Record<string, unknown> => value !== null && typeof value === 'object' && !Array.isArray(value) && !(value instanceof Uint8Array);

/** Compares by code points, which gives the order of the UTF-8 bytes. */
function byCodePoint(left: string, right: string): number {
  const [a, b] = [Array.from(left), Array.from(right)];
  for (let index = 0; index < Math.min(a.length, b.length); index++) {
    const order = ((a[index] as string).codePointAt(0) as number) - ((b[index] as string).codePointAt(0) as number);
    if (order !== 0) {
      return order;
    }
  }
  return a.length - b.length;
}

function same(recorded: unknown, current: unknown): boolean {
  if (isNumber(recorded) && isNumber(current)) {
    // Exact, also between a bigint and a number.
    return !(recorded < current) && !(recorded > current);
  }
  if (recorded instanceof Uint8Array && current instanceof Uint8Array) {
    return recorded.length === current.length && recorded.every((byte, index) => byte === current[index]);
  }
  return recorded === current;
}

/** The places at which two decoded values differ. */
export function argumentDifferences(recorded: unknown, current: unknown, path = ''): ArgumentDifference[] {
  if (Array.isArray(recorded) && Array.isArray(current)) {
    return Array.from({ length: Math.max(recorded.length, current.length) }, (_, index) => {
      const here = `${path}[${index}]`;
      return index < recorded.length && index < current.length
        ? argumentDifferences(recorded[index], current[index], here)
        : [{ path: here, recorded: index < recorded.length ? recorded[index] : MISSING, current: index < current.length ? current[index] : MISSING }];
    }).flat();
  }
  if (isMap(recorded) && isMap(current)) {
    const keys = [...new Set([...Object.keys(recorded), ...Object.keys(current)])].sort(byCodePoint);
    const field = (value: Record<string, unknown>, key: string): unknown => (Object.hasOwn(value, key) ? value[key] : null) ?? null;
    return keys.flatMap((key) => argumentDifferences(field(recorded, key), field(current, key), `${path}${PLAIN_KEY.test(key) ? `.${key}` : `[${JSON.stringify(key)}]`}`));
  }
  return same(recorded, current) ? [] : [{ path, recorded, current }];
}

/**
 * The places where a step's arguments differ from the recorded ones, or null
 * if history doesn't record any. Throws if a side can't be read.
 */
export function compareArguments(recorded: unknown, current: readonly unknown[], decodePayload: ((payload: unknown) => unknown) | undefined): ArgumentDifference[] | null {
  if (recorded === undefined || recorded === null) {
    return null;
  }
  const before = readArguments(recorded, decodePayload);
  try {
    // As history would give them back.
    return argumentDifferences(before, fromEnvelope(toEnvelope(withNulls(current)), { longs: 'bigint' }));
  } catch (error) {
    if (!(error instanceof CodecError)) {
      throw error;
    }
    // Arguments that can't be sent aren't the recorded ones.
    return [{ path: '', recorded: before, current: `can't be sent: ${error.message}` }];
  }
}

/** A renamed field is undefined, which the codec refuses. Null says the same here. */
function withNulls(value: unknown): unknown {
  if (value === undefined) {
    return null;
  }
  if (Array.isArray(value)) {
    return value.map(withNulls);
  }
  if (isMap(value) && [Object.prototype, null].includes(Object.getPrototypeOf(value))) {
    return Object.fromEntries(Object.entries(value).map(([key, field]) => [key, withNulls(field)]));
  }
  return value;
}

function readArguments(recorded: unknown, decodePayload: ((payload: unknown) => unknown) | undefined): unknown {
  const { codec, blob } = recorded as Record<string, unknown>;
  // An integer that a number can't hold must stay exact.
  if (codec === 'avro' && typeof blob === 'string') {
    return fromEnvelope(recorded, { longs: 'bigint' });
  }
  const decoded = codec === undefined || decodePayload === undefined ? recorded : decodePayload(recorded);
  if (!Array.isArray(decoded)) {
    throw new TypeError('the recorded arguments are not a list');
  }
  return decoded;
}

/** The step as messages name it. */
export function changedStep({ kind, name, sequence }: ChangedArguments): string {
  return `${kind} ${JSON.stringify(name)} (step ${sequence})`;
}

/** The places that differ, without any value: logs and task failures must not show one. */
export function changedPaths({ differences }: ChangedArguments): string {
  const more = differences.length - MAX_SHOWN_DIFFERENCES;
  return differences.slice(0, MAX_SHOWN_DIFFERENCES).map(({ path }) => path || 'all arguments').join(', ') + (more > 0 ? ` and ${more} more` : '');
}

/** The places that differ with both values, for the output of a test. */
export function changedValues({ differences }: ChangedArguments): string {
  const lines = differences.slice(0, MAX_SHOWN_DIFFERENCES).map(({ path, recorded, current }) => `  ${path || 'all arguments'}: ${shown(recorded)} -> ${shown(current)}`);
  const more = differences.length - lines.length;
  return [...lines, ...(more > 0 ? [`  and ${more} more`] : [])].join('\n');
}

function shown(value: unknown): string {
  if (value === MISSING) {
    return 'nothing';
  }
  const text = typeof value === 'bigint' ? String(value) : (JSON.stringify(value, (_key, inner: unknown) => (typeof inner === 'bigint' ? Number(inner) : inner instanceof Uint8Array ? `${inner.length} bytes` : inner)) ?? String(value));
  return text.length <= MAX_SHOWN_VALUE ? text : `${text.slice(0, MAX_SHOWN_VALUE)}…`;
}
