// Ties a rejected promise that nothing handles to the workflow run or the
// activity attempt whose code left it behind.
//
// Node.js ends the process for such a promise. A worker runs the code of many
// runs, and the Server offers a workflow task again after a crash, so one run
// could stop every worker of its task queue. Here the code runs in an
// `AsyncLocalStorage` context, Node.js reports the rejection in the context of
// its promise, and its owner fails instead of the process.
//
// Every other rejection is left to Node.js. A listener alone would switch off
// what Node.js does by default, so those are rejected once more while the
// listener is off.

interface ContextStorage {
  run<T>(store: RejectionOwner | undefined, body: () => T): T;
  getStore(): RejectionOwner | undefined;
}

interface AsyncHooks {
  AsyncLocalStorage: (new () => ContextStorage) & { snapshot(): <T>(body: () => T) => T };
}

/** The parts of the Node.js `process` this module uses. Other runtimes lack some of them. */
interface HostProcess {
  execArgv?: readonly string[];
  env?: Record<string, string | undefined>;
  getBuiltinModule?(id: string): unknown;
  on?(event: string, listener: (...args: unknown[]) => void): unknown;
  prependListener?(event: string, listener: (...args: unknown[]) => void): unknown;
  off?(event: string, listener: (...args: unknown[]) => void): unknown;
  listenerCount?(event: string): number;
}

/** What owns the promises that the code it runs creates. */
export class RejectionOwner {
  /** Whether a rejection is still this owner's. Once false, Node.js decides about it. */
  active = true;
  readonly #reject: (reason: unknown) => void;

  constructor(reject: (reason: unknown) => void) {
    this.#reject = reject;
  }

  take(reason: unknown): void {
    this.#reject(reason);
  }
}

/** One listener for all workers of the process, also of several copies of this package. */
interface Shared {
  storage: ContextStorage;
  users: number;
  listener: (reason: unknown) => void;
}

const SHARED = Symbol.for('durable-workflow.unhandled-rejections/v1');
const EVENT = 'unhandledRejection';

function hostProcess(): HostProcess | undefined {
  return (globalThis as { process?: HostProcess }).process;
}

/** Whether the process sets how Node.js treats these rejections. Then the worker leaves them alone. */
function modeIsSet(host: HostProcess): boolean {
  return [...(host.execArgv ?? []), host.env?.['NODE_OPTIONS'] ?? ''].some((option) => option.includes('--unhandled-rejections'));
}

function createShared(host: Required<HostProcess>, hooks: AsyncHooks): Shared {
  const storage = new hooks.AsyncLocalStorage();
  let foreign: Array<() => void> = [];
  const shared: Shared = {
    storage,
    users: 0,
    listener: (reason) => {
      const owner = storage.getStore();
      if (owner?.active === true) {
        owner.take(reason);
        return;
      }
      if (host.listenerCount(EVENT) > 1) {
        // The application listens too, and Node.js called it as well.
        return;
      }
      // Others may be reported in this same turn, and those of an owner must
      // not reach Node.js. So this waits for a turn in which nothing else runs.
      const inContext = hooks.AsyncLocalStorage.snapshot();
      foreign.push(() => {
        inContext(() => void Promise.reject(reason));
      });
      if (foreign.length === 1) {
        (globalThis as unknown as { setImmediate(callback: () => void): unknown }).setImmediate(rejectAgain);
      }
    },
  };
  const rejectAgain = (): void => {
    const reasons = foreign;
    foreign = [];
    host.off(EVENT, shared.listener);
    let left = reasons.length;
    // Node.js announces each of them here before it ends the process. If an
    // application handles uncaught exceptions the process goes on, and the
    // listener is back before any other code runs.
    const announced = (): void => {
      left--;
      if (left === 0) {
        host.off('uncaughtExceptionMonitor', announced);
        if (shared.users > 0) {
          host.on(EVENT, shared.listener);
        }
      }
    };
    host.prependListener('uncaughtExceptionMonitor', announced);
    for (const reject of reasons) {
      reject();
    }
  };
  return shared;
}

/** How a running worker takes the rejections of the code it runs. */
export interface RejectionScope {
  /** Runs `body` so that rejections its code leaves behind go to `owner`, or to nobody. */
  run<T>(owner: RejectionOwner | undefined, body: () => T): T;
  /** Stops taking them for this worker. Other workers of the process go on. */
  close(): void;
}

const NONE: RejectionScope = { run: (_owner, body) => body(), close: () => undefined };

/** Starts taking rejections, where the runtime can tell whose they are. */
export function openRejectionScope(): RejectionScope {
  const host = hostProcess();
  if (
    host === undefined ||
    typeof host.getBuiltinModule !== 'function' ||
    typeof host.on !== 'function' ||
    typeof host.listenerCount !== 'function' ||
    typeof (globalThis as { setImmediate?: unknown }).setImmediate !== 'function' ||
    modeIsSet(host)
  ) {
    return NONE;
  }
  const holder = globalThis as { [SHARED]?: Shared };
  if (holder[SHARED] === undefined) {
    const hooks = host.getBuiltinModule('node:async_hooks') as AsyncHooks | undefined;
    if (typeof hooks?.AsyncLocalStorage?.snapshot !== 'function') {
      return NONE;
    }
    holder[SHARED] = createShared(host as Required<HostProcess>, hooks);
  }
  const shared = holder[SHARED] as Shared;
  if (shared.users++ === 0) {
    host.on(EVENT, shared.listener);
  }
  let open = true;
  return {
    run: (owner, body) => shared.storage.run(owner, body),
    close: () => {
      if (open) {
        open = false;
        if (--shared.users === 0) {
          host.off?.(EVENT, shared.listener);
        }
      }
    },
  };
}
