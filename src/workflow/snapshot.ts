/**
 * A copy of a value as it is now. The worker encodes a task's commands when
 * the task ends, and until then workflow code may change an object that it gave
 * to a command, or got from `ctx.sideEffect()`. History must hold what the
 * command was given.
 *
 * `replay()` also hands the workflow copies of a history's plain values and of
 * its input, so that a second replay reads the same ones.
 *
 * It copies what the codec takes: arrays, plain objects, maps with string keys
 * and bytes. Everything else stays as it is, also a value that can't be read,
 * and the codec refuses it with its own message.
 */
export function snapshot<T>(value: T): T {
  try {
    return copy(value, new Map(), 0, (text) => text) as T;
  } catch {
    return value;
  }
}

/**
 * A copy of a report's fields, in which "\uFFFD" stands for half an emoji, as
 * `text.slice(0, 100)` can leave it. JSON can't hold that, so the Server would
 * refuse the whole report, and nobody would hear of the failure. A value that
 * can't be copied stays as it is, as in `snapshot()`.
 */
export function wellFormed<T>(report: T): T {
  try {
    return copy(report, new Map(), 0, (text) => text.toWellFormed()) as T;
  } catch {
    return report;
  }
}

/** Deeper than the codec goes. */
const DEEPEST = 1_100;

function copy(value: unknown, seen: Map<object, unknown>, depth: number, write: (text: string) => string): unknown {
  if (typeof value === 'string') {
    return write(value);
  }
  if (typeof value !== 'object' || value === null || depth > DEEPEST) {
    return value;
  }
  const known = seen.get(value);
  if (known !== undefined) {
    return known;
  }
  const prototype: unknown = Object.getPrototypeOf(value);
  if (Array.isArray(value)) {
    if (prototype !== Array.prototype || Reflect.ownKeys(value).length !== value.length + 1) {
      return value; // a subclass, sparse, or with other properties
    }
    const items: unknown[] = [];
    seen.set(value, items);
    for (const item of value) {
      items.push(copy(item, seen, depth + 1, write));
    }
    return items;
  }
  if (value instanceof Uint8Array) {
    return Uint8Array.from(value);
  }
  if (prototype === Map.prototype) {
    const entries = new Map<unknown, unknown>();
    seen.set(value, entries);
    for (const [key, item] of value as Map<unknown, unknown>) {
      entries.set(key, copy(item, seen, depth + 1, write));
    }
    return entries;
  }
  if (prototype !== Object.prototype && prototype !== null) {
    return value;
  }
  const fields = Object.create(prototype) as object;
  seen.set(value, fields);
  for (const key of Reflect.ownKeys(value)) {
    const field = Object.getOwnPropertyDescriptor(value, key) as PropertyDescriptor;
    if ('value' in field) {
      field.value = copy(field.value, seen, depth + 1, write);
    }
    Object.defineProperty(fields, key, field);
  }
  return fields;
}
