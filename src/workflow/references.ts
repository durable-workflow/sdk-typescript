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

/** A typed activity reference from {@link defineActivity}. */
export interface ActivityReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `activity`. */
  readonly kind: 'activity';
  /** The activity's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/** A typed signal reference from {@link defineSignal}. */
export interface SignalReference<Payload extends readonly unknown[] = readonly unknown[]> {
  /** Always `signal`. */
  readonly kind: 'signal';
  /** The signal's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Payload;
}

/** A typed query reference from {@link defineQuery}. */
export interface QueryReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `query`. */
  readonly kind: 'query';
  /** The query's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/** A typed update reference from {@link defineUpdate}. */
export interface UpdateReference<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `update`. */
  readonly kind: 'update';
  /** The update's wire name. */
  readonly name: string;
  /** Carries the argument types for type checking only; never set at runtime. */
  readonly [argsType]?: Args;
  /** Carries the result type for type checking only; never set at runtime. */
  readonly [resultType]?: Result;
}

/** A workflow implementation: receives the {@link WorkflowContext} followed by the workflow's arguments. */
export type WorkflowFunction<Args extends readonly unknown[], Result> = (
  ctx: WorkflowContext,
  ...args: Args
) => Promise<Result>;

/** A workflow type from {@link defineWorkflow}: its wire name, implementation and declared messages. */
export interface WorkflowDefinition<Args extends readonly unknown[] = readonly unknown[], Result = unknown> {
  /** Always `workflow`. */
  readonly kind: 'workflow';
  /** The workflow type's wire name. */
  readonly name: string;
  /** The workflow function the worker runs. */
  readonly run: WorkflowFunction<Args, Result>;
  /** The signal, query and update names the worker declares for this type when it registers. */
  readonly signals: readonly string[];
  /** The query names declared for this type. */
  readonly queries: readonly string[];
  /** The update names declared for this type. */
  readonly updates: readonly string[];
}

/** The signals, queries and updates a workflow type accepts, passed to {@link defineWorkflow}. */
export interface WorkflowMessages {
  /** Signals the workflow waits for or handles. Native refuses a signal the worker did not declare. */
  signals?: ReadonlyArray<SignalReference<readonly unknown[]>>;
  /** Queries the workflow answers. Native refuses a query the worker did not declare. */
  queries?: ReadonlyArray<QueryReference<readonly unknown[], unknown>>;
  /** Updates the workflow handles. Native refuses an update the worker did not declare. */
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

/** A signal type, sent with `handle.signal(reference, ...args)` and received with `ctx.waitForSignal` or `ctx.setSignalHandler`. */
export function defineSignal<Payload extends readonly unknown[] = readonly unknown[]>(
  name: string,
): SignalReference<Payload> {
  return Object.freeze({ kind: 'signal', name: wireName('signal', name) });
}

/** A query type, sent with `handle.query(reference, ...args)` and answered by `ctx.setQueryHandler`. */
export function defineQuery<Args extends readonly unknown[] = readonly unknown[], Result = unknown>(
  name: string,
): QueryReference<Args, Result> {
  return Object.freeze({ kind: 'query', name: wireName('query', name) });
}

/** An update type, sent with `handle.update(reference, args)` and handled by `ctx.setUpdateHandler`. */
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
