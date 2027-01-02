// A durable promise is the value a workflow awaits for a durable operation:
// an activity, a timer, an SDK combinator or a cancellation scope.
//
// It is a thenable, not a native Promise. Its settlement is plain state held
// by the workflow run, and a native promise exists only once workflow code
// calls `then` (directly, through `await`, or through a native combinator).
// Every such call registers both a fulfilment and a rejection path, so a
// durable promise that nobody awaits, such as a losing race member or a
// cancelled sibling, can never surface as an `unhandledRejection`.
//
// The run settles durable promises one history event at a time, so the order
// in which workflow continuations become runnable follows history order.

type Reaction = {
  resolve: (value: unknown) => void;
  reject: (reason: unknown) => void;
  /** When workflow code began to await it, on the clock of the promises. */
  at: number;
};

/** A place in the code, as a stack that is only formatted when it is read. */
export type CallSite = { stack?: unknown } | null;

/** A read of a property that a promise doesn't have. */
export interface MisRead {
  readonly property: string;
  readonly call: CallSite;
}

/** Remembers the line that called `callee`. */
export function callSite(callee: (...args: never[]) => unknown): CallSite {
  if (typeof Error.captureStackTrace !== 'function') {
    return null;
  }
  const holder: { stack?: unknown } = {};
  const limit = Error.stackTraceLimit;
  Reflect.set(Error, 'stackTraceLimit', 1);
  Error.captureStackTrace(holder, callee);
  Reflect.set(Error, 'stackTraceLimit', limit);
  return holder;
}

/** The innermost line of a stack: `at charge (file:///…/order.ts:12:9)`. */
export function lineOf(call: CallSite): string | null {
  const stack = call?.stack; // not a string if the application formats stacks itself
  return typeof stack === 'string' ? (stack.split('\n').find((each) => /^\s*at /.test(each))?.trim() ?? null) : null;
}

type Listener = (fulfilled: boolean, value: unknown) => void;

/** Gets the reason of a rejected promise that workflow code reads, and calls `goOn` when the code may have it. */
type LateRead = (reason: unknown, goOn: () => void) => void;

const PENDING = 0;
const FULFILLED = 1;
const REJECTED = 2;

let settleInternal: (promise: DurablePromise<unknown>, fulfilled: boolean, value: unknown) => boolean;
let turnAwayInternal: (promise: DurablePromise<unknown>, reason: unknown) => void;
let turnAwaySinceInternal: (promise: DurablePromise<unknown>, reason: unknown, since: number) => void;
let awaitsInternal: (promise: DurablePromise<unknown>) => readonly number[];
let listenInternal: (promise: DurablePromise<unknown>, listener: Listener) => void;
let consumedInternal: (promise: DurablePromise<unknown>) => boolean;
let stateInternal: (promise: DurablePromise<unknown>) => { settled: boolean; fulfilled: boolean; value: unknown };
let watchInternal: (promise: DurablePromise<unknown>, onObserved: (() => void) | null) => void;
let onReceivedInternal: (promise: DurablePromise<unknown>, listener: () => void) => void;
let abandonInternal: (promise: DurablePromise<unknown>) => void;
let orderInternal: (promise: DurablePromise<unknown>) => { made: number; passed: number };
/** Counts promises made and awaits passed, to tell which came first. */
let clock = 0;
let misuseInternal: (promise: DurablePromise<unknown>) => { ignored: boolean; reads: readonly MisRead[] };
let onLateReadInternal: (promise: DurablePromise<unknown>, listener: LateRead) => void;
let onTextInternal: (promise: DurablePromise<unknown>, listener: () => void) => void;

/**
 * The thenable a workflow awaits for a durable operation: an activity, a
 * timer, an SDK combinator or a cancellation scope. It is not a native
 * `Promise`; the run settles it one history event at a time, and a durable
 * promise nobody awaits never surfaces as an `unhandledRejection`.
 */
export class DurablePromise<T> implements PromiseLike<T> {
  #state: number = PENDING;
  #value: unknown = undefined;
  #reactions: Reaction[] | null = [];
  #listeners: Listener[] | null = [];
  #consumed = false;
  #onObserved: (() => void) | null = null;
  #onReceived: (() => void) | null = null;
  readonly #made = ++clock;
  #passed = 0;
  #ignored = false;
  #reads: MisRead[] = [];
  #onText: (() => void) | null = null;
  #onLateRead: LateRead = (_reason, goOn) => goOn();

  /** Always `DurablePromise`. */
  get [Symbol.toStringTag](): string {
    return 'DurablePromise';
  }

  /** Text made from a promise, as in `Hello ${name}`, is a missing `await`: the run refuses to send it. */
  [Symbol.toPrimitive](): string {
    this.#onText?.();
    return '[object DurablePromise]';
  }

  /**
   * Says that the workflow leaves out the `await` on purpose, so the worker
   * doesn't report the step as forgotten, and its failure is ignored. The step
   * isn't certain to run: if the workflow ends first, it's cancelled, or it
   * never starts. A last notification needs an `await`.
   *
   * ```ts
   * ctx.activity(warmUpCache, order).ignore();
   * ```
   */
  ignore(): void {
    this.#ignored = true;
  }

  then<R1 = T, R2 = never>(
    onFulfilled?: ((value: T) => R1 | PromiseLike<R1>) | null,
    onRejected?: ((reason: unknown) => R2 | PromiseLike<R2>) | null,
  ): Promise<R1 | R2> {
    this.#consumed = true;
    if (this.#state !== PENDING) {
      this.#passed = ++clock;
    }
    this.#onObserved?.();
    const inner = new Promise<T>((resolve, reject) => {
      if (this.#state === FULFILLED) {
        resolve(this.#value as T);
      } else if (this.#state === REJECTED) {
        this.#onLateRead(this.#value, () => reject(this.#value));
      } else if (this.#reactions !== null) {
        this.#reactions.push({ resolve: resolve as (value: unknown) => void, reject, at: ++clock });
      }
      // An abandoned promise (its run was disposed) never settles.
    });
    // The listener runs right before the code that goes on with the outcome.
    return inner.then(
      (value) => {
        this.#onReceived?.();
        return typeof onFulfilled === 'function' ? onFulfilled(value) : (value as unknown as R1);
      },
      (reason: unknown) => {
        this.#onReceived?.();
        if (typeof onRejected === 'function') {
          return onRejected(reason);
        }
        throw reason;
      },
    );
  }

  /** Attaches a rejection handler, like a native promise's `catch`. */
  catch<R = never>(onRejected?: ((reason: unknown) => R | PromiseLike<R>) | null): Promise<T | R> {
    return this.then(undefined, onRejected);
  }

  /** Attaches a handler that runs on either settlement, like a native promise's `finally`. */
  finally(onFinally?: (() => void) | null): Promise<T> {
    return this.then().finally(onFinally);
  }

  #settle(fulfilled: boolean, value: unknown): boolean {
    if (this.#state !== PENDING || this.#reactions === null) {
      return false;
    }
    this.#state = fulfilled ? FULFILLED : REJECTED;
    this.#value = value;
    if (this.#consumed) {
      this.#passed = ++clock;
    }
    const reactions = this.#reactions;
    const listeners = this.#listeners ?? [];
    this.#reactions = [];
    this.#listeners = [];
    for (const reaction of reactions) {
      if (fulfilled) {
        reaction.resolve(value);
      } else {
        reaction.reject(value);
      }
    }
    for (const listener of listeners) {
      listener(fulfilled, value);
    }
    return true;
  }

  static {
    settleInternal = (promise, fulfilled, value) => promise.#settle(fulfilled, value);
    turnAwayInternal = (promise, reason) => {
      if (promise.#settle(false, reason)) {
        promise.#state = PENDING;
        promise.#value = undefined;
        promise.#consumed = false;
      }
    };
    turnAwaySinceInternal = (promise, reason, since) => {
      const reactions = promise.#reactions ?? [];
      const later = reactions.filter(({ at }) => at > since);
      if (later.length > 0) {
        promise.#reactions = reactions.filter((reaction) => !later.includes(reaction));
        promise.#consumed = promise.#reactions.length > 0;
      }
      for (const { reject } of later) {
        reject(reason);
      }
    };
    awaitsInternal = (promise) => (promise.#reactions ?? []).map(({ at }) => at);
    listenInternal = (promise, listener) => {
      promise.#onObserved?.();
      if (promise.#state !== PENDING) {
        listener(promise.#state === FULFILLED, promise.#value);
      } else if (promise.#listeners !== null) {
        promise.#listeners.push(listener);
      }
    };
    consumedInternal = (promise) => promise.#consumed;
    stateInternal = (promise) => ({
      settled: promise.#state !== PENDING,
      fulfilled: promise.#state === FULFILLED,
      value: promise.#value,
    });
    watchInternal = (promise, onObserved) => {
      promise.#onObserved = onObserved;
    };
    onReceivedInternal = (promise, listener) => {
      promise.#onReceived = listener;
    };
    abandonInternal = (promise) => {
      promise.#reactions = null;
      promise.#listeners = null;
    };
    orderInternal = (promise) => ({ made: promise.#made, passed: promise.#passed });
    misuseInternal = (promise) => ({ ignored: promise.#ignored, reads: promise.#reads });
    onLateReadInternal = (promise, listener) => {
      promise.#onLateRead = listener;
    };
    onTextInternal = (promise, listener) => {
      promise.#onText = listener;
    };
    // Reads of a property that the promise doesn't have end up here, such as
    // `receipt.items` without the `await`.
    const missing = new Proxy(Object.create(Object.prototype) as object, {
      get: function noteRead(target, key, receiver: unknown): unknown {
        const known = typeof key === 'symbol' ? key !== Symbol.iterator && key !== Symbol.asyncIterator : key in target || key === 'toJSON';
        if (!known && typeof receiver === 'object' && receiver !== null && #reads in receiver) {
          const promise = receiver as DurablePromise<unknown>;
          promise.#reads = [...promise.#reads.slice(-7), { property: String(key), call: callSite(noteRead) }];
        }
        return Reflect.get(target, key, receiver);
      },
    });
    Object.setPrototypeOf(DurablePromise.prototype, missing);
  }
}

/** Settles a durable promise. Returns false when it was already settled. */
export function settle(promise: DurablePromise<unknown>, fulfilled: boolean, value: unknown): boolean {
  return settleInternal(promise, fulfilled, value);
}

/** Rejects each await there is now, and leaves the promise open for a later one. */
export function turnAway(promise: DurablePromise<unknown>, reason: unknown): void {
  turnAwayInternal(promise, reason);
}

/** Calls `listener` with a time on the clock of the promises: after each await that began before this call, and before each that follows. */
export function onTurn(listener: (at: number) => void): void {
  // An await calls `then` in a microtask of its own.
  queueMicrotask(() => listener(++clock));
}

/** Rejects each await that began after `since`. The step goes on, and so do its other awaits. */
export function turnAwaySince(promise: DurablePromise<unknown>, reason: unknown, since: number): void {
  turnAwaySinceInternal(promise, reason, since);
}

/** Whether workflow code awaits the open promise, and began to after `since`. */
export function awaitedSince(promise: DurablePromise<unknown>, since: number): boolean {
  return awaitsInternal(promise).some((at) => at > since);
}

/** Whether workflow code awaits the open promise, and only began to after `since`. */
export function onlyAwaitedSince(promise: DurablePromise<unknown>, since: number): boolean {
  const awaits = awaitsInternal(promise);
  return awaits.length > 0 && awaits.every((at) => at > since);
}

/**
 * Observes a durable promise for the SDK itself. A listener is not a
 * consumer: it never creates a native promise and never marks the promise as
 * awaited.
 */
export function listen(promise: DurablePromise<unknown>, listener: Listener): void {
  listenInternal(promise, listener);
}

/** Whether workflow code has called `then` on the promise. */
export function consumed(promise: DurablePromise<unknown>): boolean {
  return consumedInternal(promise);
}

/** Whether workflow code got the outcome of `promise` after it made `earlier`. */
export function passedSince(promise: DurablePromise<unknown>, earlier: DurablePromise<unknown>): boolean {
  return orderInternal(promise).passed > orderInternal(earlier).made;
}

/** Whether workflow code said that it doesn't await the promise, and the last reads of properties that a promise doesn't have. */
export function misuse(promise: DurablePromise<unknown>): { ignored: boolean; reads: readonly MisRead[] } {
  return misuseInternal(promise);
}

/** Calls `listener` when workflow code makes text from the promise. */
export function onText(promise: DurablePromise<unknown>, listener: () => void): void {
  onTextInternal(promise, listener);
}

/** Asks `listener` when workflow code reads the promise after it was rejected. */
export function onLateRead(promise: DurablePromise<unknown>, listener: LateRead): void {
  onLateReadInternal(promise, listener);
}

/** Calls `onObserved` whenever workflow code or a combinator starts to observe the promise; null stops that. */
export function watch(promise: DurablePromise<unknown>, onObserved: (() => void) | null): void {
  watchInternal(promise, onObserved);
}

/** Calls `listener` each time workflow code goes on with the promise's outcome. */
export function onReceived(promise: DurablePromise<unknown>, listener: () => void): void {
  onReceivedInternal(promise, listener);
}

export function inspect(promise: DurablePromise<unknown>): { settled: boolean; fulfilled: boolean; value: unknown } {
  return stateInternal(promise);
}

/** Drops every reaction and listener without running them. */
export function abandon(promise: DurablePromise<unknown>): void {
  abandonInternal(promise);
}
