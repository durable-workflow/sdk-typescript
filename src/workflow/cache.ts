// A bounded cache of warm workflow runs (sticky execution). A run that leaves
// the cache is disposed, so the cache is the only SDK structure that keeps a
// suspended workflow alive between tasks.

import type { WorkflowRun } from './engine.ts';

/**
 * A bounded cache of warm workflow runs, keyed by run id, for sticky execution.
 * When it is full the oldest run is evicted, and a run that leaves the cache is
 * disposed.
 */
export class RunCache {
  readonly #capacity: number;
  readonly #runs = new Map<string, WorkflowRun>();
  readonly #onEvict: ((runId: string) => void) | undefined;

  constructor(capacity: number, onEvict?: (runId: string) => void) {
    if (!Number.isSafeInteger(capacity) || capacity < 0) {
      throw new TypeError('RunCache capacity is a non-negative integer');
    }
    this.#capacity = capacity;
    this.#onEvict = onEvict;
  }

  /** The number of warm runs held. */
  get size(): number {
    return this.#runs.size;
  }

  /** Takes a warm run out of the cache for one task. Put it back with `set`. */
  take(runId: string): WorkflowRun | undefined {
    const run = this.#runs.get(runId);
    this.#runs.delete(runId);
    return run;
  }

  /** Keeps a run warm after a task. Closed and disposed runs are released instead. */
  set(runId: string, run: WorkflowRun): void {
    const previous = this.#runs.get(runId);
    if (previous !== undefined && previous !== run) {
      previous.dispose();
    }
    this.#runs.delete(runId);
    if (run.disposed || run.closed || this.#capacity === 0) {
      run.dispose();
      return;
    }
    this.#runs.set(runId, run);
    while (this.#runs.size > this.#capacity) {
      const [oldest, evicted] = this.#runs.entries().next().value as [string, WorkflowRun];
      this.#runs.delete(oldest);
      evicted.dispose();
      this.#onEvict?.(oldest);
    }
  }

  /** Removes a run and disposes it. */
  evict(runId: string): void {
    const run = this.#runs.get(runId);
    this.#runs.delete(runId);
    run?.dispose();
  }

  /** Disposes every warm run and empties the cache. */
  clear(): void {
    for (const run of this.#runs.values()) {
      run.dispose();
    }
    this.#runs.clear();
  }
}
