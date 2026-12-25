// Logical workflow turns and staged patch decisions (worker protocol 1.24).
//
// Native numbers the tasks that advance a run: a turn covers the history
// between its start and end sequences, a retried attempt keeps its turn, and
// the turn a worker holds is open (it has no end yet). A staged patch is
// decided in the turn that runs its `patched()` call, from the patch state
// Native froze when that turn opened, so replay has to know which turn runs
// the code it is running.

import { UnsupportedWorkflowPatchError, WorkflowShapeError } from './errors.ts';
import type { HistoryEvent } from './protocol.ts';
import { wireName } from './references.ts';

/** The protocol version at which Native serves workflow-task turns and staged patches. */
export const WORKFLOW_TURNS_PROTOCOL_VERSION = '1.24';

/** One logical workflow turn, as Native projects it (`workflow_task_turn`). */
export interface WorkflowTaskTurn {
  /** The turn's one-based ordinal in the run. */
  turn_sequence: number;
  /** The last history sequence recorded before the turn's first attempt. */
  history_start_sequence: number;
  /** The last history sequence the turn committed, or null while the turn is open. */
  history_end_sequence: number | null;
}

/**
 * What Native froze for a staged patch when the turn opened: `unready` until
 * every live workflow worker on the task queue declares the patch, then
 * `inactive` until an operator activates it.
 */
export type StagedPatchState = 'unready' | 'inactive' | 'active';

/** The logical turns of a run, for one workflow task or one read-only replay. */
export interface WorkflowTurns {
  /** Every turn of the run, in order. Only the last one may be open. */
  turns: readonly WorkflowTaskTurn[];
  /** The open turn's frozen patch states by change id. A missing id is `unready`. */
  patchStates?: Readonly<Record<string, StagedPatchState>>;
}

/** The checked staged patch ids of a worker or a replay. */
export function checkStagedPatchIds(option: string, ids: unknown): ReadonlySet<string> {
  if (!Array.isArray(ids)) {
    throw new TypeError(`${option} must be an array of change ids`);
  }
  const checked = new Set(ids.map((id) => wireName('staged patch', id)));
  if (checked.size !== ids.length) {
    throw new TypeError(`${option} must not repeat a change id`);
  }
  return checked;
}

/** Throws for the first recorded staged patch decision whose id `declared` lacks. */
export function refuseUndeclaredPatches(history: readonly HistoryEvent[], declared: ReadonlySet<string>): void {
  for (const event of history) {
    if (event.event_type !== 'VersionMarkerRecorded' || event.payload['staged_workflow_patch'] !== true) {
      continue;
    }
    const { change_id: changeId, version } = event.payload;
    if (typeof changeId === 'string' && (version === 1 || version === -1) && !declared.has(changeId)) {
      throw new UnsupportedWorkflowPatchError(changeId, version);
    }
  }
}

/**
 * The Server refuses a marker for a staged patch until the worker declares
 * its id. `changeIds` has several when the Server didn't say which it was.
 */
export function undeclaredPatch(changeIds: readonly string[], patched = true): WorkflowShapeError {
  const ids = changeIds.map((id) => JSON.stringify(id)).join(', ');
  const single = changeIds.length === 1;
  return new WorkflowShapeError(
    'staged_patch_undeclared',
    `${single ? `patch ${ids}` : `one of the patches ${ids}`} is staged on the task queue, and the worker's supportedPatchIds doesn't list it. ${
      patched ? '' : 'Use ctx.patched() instead of ctx.getVersion() for it. '
    }Add ${single ? ids : 'the staged one'} to supportedPatchIds and deploy the worker again; the run waits, and goes on then`,
  );
}

function isSequence(value: unknown, least: number): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= least;
}

/**
 * Checks the turn list Native sent for a history of `length` events: ordinals
 * from 1 without a gap, starts and ends in order, and only the last turn open.
 * Returns why it is unusable, or null.
 */
export function turnListProblem(turns: readonly WorkflowTaskTurn[], length: number): string | null {
  let previousEnd = 0;
  for (const [index, turn] of turns.entries()) {
    if (turn === null || typeof turn !== 'object' || turn.turn_sequence !== index + 1) {
      return `workflow turn ${index + 1} is missing or out of order`;
    }
    const { history_start_sequence: start, history_end_sequence: end } = turn;
    if (!isSequence(start, previousEnd) || start > length) {
      return `workflow turn ${index + 1} has an invalid start`;
    }
    if (end === null) {
      if (index !== turns.length - 1) {
        return `workflow turn ${index + 1} is open, but a later turn exists`;
      }
      continue;
    }
    if (!isSequence(end, start) || end > length) {
      return `workflow turn ${index + 1} has an invalid end`;
    }
    previousEnd = end;
  }
  return null;
}

/**
 * Follows which logical turn runs workflow code while history is applied.
 *
 * The turn only moves forward. Where history cannot tell two turns apart (an
 * outcome recorded while another turn was leased), the later one is used: a
 * decision is then made in a turn that comes after it, and no recorded step
 * can contradict that, while an earlier turn could miss a recorded marker.
 *
 * Native also lists the input each turn applied. It hands them out one per
 * turn, while the engine applies every event its history holds, so the first
 * turn that opened after an event is the one that ran the code it woke.
 */
export class TurnCursor {
  #turns: readonly WorkflowTaskTurn[] = [];
  #index = 0;

  /** Takes the turns of the task being processed; earlier turns never change. */
  load(turns: readonly WorkflowTaskTurn[]): void {
    this.#turns = turns;
  }

  /** The turn workflow code runs in, or undefined without turns. */
  get current(): WorkflowTaskTurn | undefined {
    return this.#turns[this.#index];
  }

  /** Code runs in the newest turn: the claim this task holds. */
  enterLast(): void {
    this.#enter(this.#turns.length - 1);
  }

  /** Code runs in the turn that recorded the event at `sequence`. */
  enterWriterOf(sequence: number): void {
    this.#enter(this.#turns.findIndex((turn) => turn.history_end_sequence === null || turn.history_end_sequence >= sequence));
  }

  /** Code runs in the first turn that opened after the event at `sequence` was recorded. */
  enterAfter(sequence: number): void {
    this.#enter(this.#turns.findIndex((turn) => turn.history_start_sequence >= sequence));
  }

  /** Whether the turn that code runs in had ended when the event at `sequence` was recorded. */
  endedBefore(sequence: number): boolean {
    const end = this.current?.history_end_sequence ?? null;
    return end !== null && end < sequence;
  }

  /**
   * The last history sequence of the turn that held its lease when the event
   * at `sequence` was recorded (infinity while it is open), or null when the
   * event was recorded between two turns.
   */
  leaseEnd(sequence: number): number | null {
    const turn = this.#turns.find((candidate) => candidate.history_end_sequence === null || candidate.history_end_sequence >= sequence);
    return turn === undefined || sequence <= turn.history_start_sequence ? null : (turn.history_end_sequence ?? Number.POSITIVE_INFINITY);
  }

  /** Whether a committed turn covers the event at `sequence`, so workflow code can have seen it. */
  committed(sequence: number): boolean {
    return this.#turns.some((turn) => turn.history_end_sequence !== null && turn.history_end_sequence >= sequence);
  }

  #enter(index: number): void {
    this.#index = Math.max(this.#index, index < 0 ? this.#turns.length - 1 : index);
  }
}
