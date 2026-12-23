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
};

type Listener = (fulfilled: boolean, value: unknown) => void;

const PENDING = 0;
const FULFILLED = 1;
const REJECTED = 2;

let settleInternal: (promise: DurablePromise<unknown>, fulfilled: boolean, value: unknown) => boolean;
let listenInternal: (promise: DurablePromise<unknown>, listener: Listener) => void;
let consumedInternal: (promise: DurablePromise<unknown>) => boolean;
let stateInternal: (promise: DurablePromise<unknown>) => { settled: boolean; fulfilled: boolean; value: unknown };
let watchInternal: (promise: DurablePromise<unknown>, onObserved: (() => void) | null) => void;
let abandonInternal: (promise: DurablePromise<unknown>) => void;
let misuseInternal: (promise: DurablePromise<unknown>) => { ignored: boolean; read: string | null };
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
  #ignored = false;
  #read: string | null = null;
  #onText: (() => void) | null = null;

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
   * doesn't report the step as forgotten. The step runs like any other, and
   * its failure is ignored. If the workflow ends first, the step is cancelled,
   * or never starts.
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
    this.#onObserved?.();
    const inner = new Promise<T>((resolve, reject) => {
      if (this.#state === FULFILLED) {
        resolve(this.#value as T);
      } else if (this.#state === REJECTED) {
        reject(this.#value);
      } else if (this.#reactions !== null) {
        this.#reactions.push({ resolve: resolve as (value: unknown) => void, reject });
      }
      // An abandoned promise (its run was disposed) never settles.
    });
    return inner.then(onFulfilled, onRejected);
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
    abandonInternal = (promise) => {
      promise.#reactions = null;
      promise.#listeners = null;
    };
    misuseInternal = (promise) => ({ ignored: promise.#ignored, read: promise.#read });
    onTextInternal = (promise, listener) => {
      promise.#onText = listener;
    };
    // Reads of a property that the promise doesn't have end up here, such as
    // `receipt.items` without the `await`.
    const missing = new Proxy(Object.create(Object.prototype) as object, {
      get(target, key, receiver: unknown) {
        const known = typeof key === 'symbol' ? key !== Symbol.iterator && key !== Symbol.asyncIterator : key in target || key === 'toJSON';
        if (!known && typeof receiver === 'object' && receiver !== null && #read in receiver) {
          (receiver as DurablePromise<unknown>).#read ??= String(key);
        }
        return Reflect.get(target, key, receiver) as unknown;
      },
    });
    Object.setPrototypeOf(DurablePromise.prototype, missing);
  }
}

/** Settles a durable promise. Returns false when it was already settled. */
export function settle(promise: DurablePromise<unknown>, fulfilled: boolean, value: unknown): boolean {
  return settleInternal(promise, fulfilled, value);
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

/** Whether workflow code said that it doesn't await the promise, and the first property it read that a promise doesn't have. */
export function misuse(promise: DurablePromise<unknown>): { ignored: boolean; read: string | null } {
  return misuseInternal(promise);
}

/** Calls `listener` when workflow code makes text from the promise. */
export function onText(promise: DurablePromise<unknown>, listener: () => void): void {
  onTextInternal(promise, listener);
}

/** Calls `onObserved` whenever workflow code or a combinator starts to observe the promise; null stops that. */
export function watch(promise: DurablePromise<unknown>, onObserved: (() => void) | null): void {
  watchInternal(promise, onObserved);
}

export function inspect(promise: DurablePromise<unknown>): { settled: boolean; fulfilled: boolean; value: unknown } {
  return stateInternal(promise);
}

/** Drops every reaction and listener without running them. */
export function abandon(promise: DurablePromise<unknown>): void {
  abandonInternal(promise);
}
