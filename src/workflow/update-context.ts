// Which update's handler makes a call, also after the handler's own `await`s.
//
// The workflow's other code can run in between, so a flag can't tell. In an
// `AsyncLocalStorage` context, code keeps the context in which it began to
// wait, whoever wakes it.

/** An update that a handler works on. */
export interface HandledUpdate {
  /** Whether its handler has returned or thrown. */
  settled: boolean;
}

interface ContextStorage {
  run<T>(update: HandledUpdate, body: () => T): T;
  getStore(): HandledUpdate | undefined;
}

const host = (globalThis as { process?: { getBuiltinModule?(id: string): { AsyncLocalStorage: new () => ContextStorage } | undefined } }).process;
let storage: ContextStorage | undefined;

/** Calls the handler of `update`. */
export function handleUpdate<T>(update: HandledUpdate, handler: () => T): T {
  if (storage === undefined) {
    const hooks = host?.getBuiltinModule?.('node:async_hooks');
    storage = hooks === undefined ? undefined : new hooks.AsyncLocalStorage();
  }
  return storage === undefined ? handler() : storage.run(update, handler);
}

/** Whether the handler of an update that has no answer yet makes this call. */
export function inUpdateHandler(): boolean {
  return storage?.getStore()?.settled === false;
}
