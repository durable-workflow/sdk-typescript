import type { HistoryEvent } from './protocol.ts';

/** The payload field that says what an event is about, for the events that the engine looks up. Null for one that is about the run. */
const KEYS = {
  CancellationScopeDelivered: 'scope_id',
  CancellationScopeOpened: 'sequence',
  CancellationScopeRequested: 'scope_id',
  ConditionWaitOpened: 'sequence',
  ConditionWaitSatisfied: 'sequence',
  CooperativeCancellationDelivered: null,
  ScopeCancellationRequested: 'sequence',
  SignalReceived: 'signal_id',
  UpdateAccepted: 'update_id',
} as const;

export type IndexedEvent = keyof typeof KEYS;

const NONE: readonly HistoryEvent[] = [];

/** Finds events of a run without reading its history again, so a replay takes time in proportion to its length. */
export class HistoryIndex {
  /** The highest sequence of a step in history, or 0. */
  lastStep = 0;
  /** The last event that a task goes on from without ending: a cancellation that it delivered or a local activity that it ran. Or 0. */
  lastInTask = 0;
  readonly #events = new Map<string, Map<unknown, HistoryEvent[]>>(Object.keys(KEYS).map((type) => [type, new Map()]));
  readonly #counts = new Map<string, number>();

  /** Adds the next event of the history. */
  add(event: HistoryEvent, { isStep, isInTask }: { isStep: boolean; isInTask: boolean }): void {
    const { event_type: type, payload, sequence } = event;
    if (isStep && typeof payload['sequence'] === 'number') {
      this.lastStep = Math.max(this.lastStep, payload['sequence']);
    }
    if (isInTask) {
      this.lastInTask = sequence;
    }
    const events = this.#events.get(type);
    if (events !== undefined) {
      const field = KEYS[type as IndexedEvent];
      const key = field === null ? null : payload[field];
      const same = events.get(key);
      if (same === undefined) {
        events.set(key, [event]);
      } else {
        same.push(event);
      }
      this.#counts.set(type, this.count(type as IndexedEvent) + 1);
    }
  }

  /** The events of `type` about `key`, in the order of history. */
  all(type: IndexedEvent, key: unknown): readonly HistoryEvent[] {
    return this.#events.get(type)?.get(key) ?? NONE;
  }

  count(type: IndexedEvent): number {
    return this.#counts.get(type) ?? 0;
  }
}
