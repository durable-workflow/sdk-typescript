// Typed references with explicit wire names.
//
// A workflow, activity, signal, query or update is identified on the wire by
// the string its author passes here. The SDK never derives an identity from
// `Function.name` or `Function.prototype.toString()`: both change under
// minification, bundling and refactoring, and a changed identity would break
// replay and cross-language calls.

import type { WorkflowContext } from './engine.ts';

const MAX_NAME_LENGTH = 255;

/** Checks a wire name and returns it. */
export function wireName(kind: string, name: unknown): string {
  if (typeof name !== 'string') {
    throw new TypeError(
      `a ${kind} needs an explicit string wire name; the SDK never uses Function.name or source text as an identity`,
    );
  }
  if (name.length === 0 || name.length > MAX_NAME_LENGTH) {
    throw new TypeError(`a ${kind} wire name must be 1 to ${MAX_NAME_LENGTH} characters`);
  }
  if (name.trim() !== name || /[\u0000-\u001f\u007f]/.test(name)) {
    throw new TypeError(`a ${kind} wire name must not start or end with whitespace or contain control characters`);
  }
  if (!name.isWellFormed()) {
    throw new TypeError(`a ${kind} wire name must be well-formed Unicode`);
  }
  return name;
}

declare const argsType: unique symbol;
declare const resultType: unique symbol;

export interface ActivityReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  readonly kind: 'activity';
  readonly name: string;
  readonly [argsType]?: Args;
  readonly [resultType]?: Result;
}

export interface SignalReference<Payload extends readonly unknown[] = readonly unknown[]> {
  readonly kind: 'signal';
  readonly name: string;
  readonly [argsType]?: Payload;
}

export interface QueryReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  readonly kind: 'query';
  readonly name: string;
  readonly [argsType]?: Args;
  readonly [resultType]?: Result;
}

export interface UpdateReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  readonly kind: 'update';
  readonly name: string;
  readonly [argsType]?: Args;
  readonly [resultType]?: Result;
}

export type WorkflowFunction<Args extends readonly unknown[], Result> = (
  ctx: WorkflowContext,
  ...args: Args
) => Promise<Result>;

export interface WorkflowDefinition<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  readonly kind: 'workflow';
  readonly name: string;
  readonly run: WorkflowFunction<Args, Result>;
  /** The signal, query and update names the worker declares for this type when it registers. */
  readonly signals: readonly string[];
  readonly queries: readonly string[];
  readonly updates: readonly string[];
}

export interface WorkflowMessages {
  /** Signals the workflow waits for or handles. Native refuses a signal the worker did not declare. */
  signals?: ReadonlyArray<SignalReference<readonly unknown[]>>;
  queries?: ReadonlyArray<QueryReference<readonly unknown[], unknown>>;
  updates?: ReadonlyArray<UpdateReference<readonly unknown[], unknown>>;
}

function messageNames(kind: 'signal' | 'query' | 'update', references: ReadonlyArray<{ kind: string; name: string }> | undefined): readonly string[] {
  if (references === undefined) {
    return Object.freeze([]);
  }
  if (!Array.isArray(references)) {
    throw new TypeError(`defineWorkflow() ${kind}s is an array of ${kind} references`);
  }
  const names = references.map((reference) => {
    if (reference === null || typeof reference !== 'object' || reference.kind !== kind) {
      throw new TypeError(`defineWorkflow() ${kind}s takes references from define${kind[0]?.toUpperCase()}${kind.slice(1)}(name)`);
    }
    return wireName(kind, reference.name);
  });
  return Object.freeze([...new Set(names)]);
}

/** An activity type, called from workflow code with `ctx.activity(reference, ...args)`. */
export function defineActivity<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
): ActivityReference<Args, Result> {
  return Object.freeze({ kind: 'activity', name: wireName('activity', name) });
}

export function defineSignal<Payload extends readonly unknown[] = readonly unknown[]>(
  name: string,
): SignalReference<Payload> {
  return Object.freeze({ kind: 'signal', name: wireName('signal', name) });
}

export function defineQuery<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
): QueryReference<Args, Result> {
  return Object.freeze({ kind: 'query', name: wireName('query', name) });
}

export function defineUpdate<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
): UpdateReference<Args, Result> {
  return Object.freeze({ kind: 'update', name: wireName('update', name) });
}

/**
 * A workflow type. The first argument is its wire name, never taken from
 * `run`. `messages` declares the signals, queries and updates it accepts.
 */
export function defineWorkflow<Args extends readonly unknown[], Result>(
  name: string,
  run: WorkflowFunction<Args, Result>,
  messages: WorkflowMessages = {},
): WorkflowDefinition<Args, Result> {
  const checked = wireName('workflow', name);
  if (typeof run !== 'function') {
    throw new TypeError('defineWorkflow(name, run) needs the workflow function as its second argument');
  }
  return Object.freeze({
    kind: 'workflow',
    name: checked,
    run,
    signals: messageNames('signal', messages.signals),
    queries: messageNames('query', messages.queries),
    updates: messageNames('update', messages.updates),
  });
}
