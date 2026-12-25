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
  /** The last cancellation that a task delivered, or 0. */
  lastDelivery = 0;
  readonly #events = new Map<string, Map<unknown, HistoryEvent[]>>(Object.keys(KEYS).map((type) => [type, new Map()]));
  readonly #counts = new Map<string, number>();
  #localEnds: HistoryEvent[] = [];

  /** Adds the next event of the history. */
  add(event: HistoryEvent, { isStep, isDelivery, isLocalEnd }: { isStep: boolean; isDelivery: boolean; isLocalEnd: boolean }): void {
    const { event_type: type, payload, sequence } = event;
    if (isStep && typeof payload['sequence'] === 'number') {
      this.lastStep = Math.max(this.lastStep, payload['sequence']);
    }
    if (isDelivery) {
      this.lastDelivery = sequence;
    }
    if (isLocalEnd) {
      this.#localEnds.push(event);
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

  /** The ends of the local activities that ran after `sequence`. A later call never asks for earlier ones. */
  localEndsAfter(sequence: number): readonly HistoryEvent[] {
    this.#localEnds = this.#localEnds.filter((event) => event.sequence > sequence);
    return this.#localEnds;
  }

  count(type: IndexedEvent): number {
    return this.#counts.get(type) ?? 0;
  }
}
