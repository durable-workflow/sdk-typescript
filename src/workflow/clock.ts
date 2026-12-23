// The replay-safe clock behind `ctx.now()`. The rules are the ones every SDK
// follows (https://github.com/durable-workflow/.github/tree/main/conformance/replay-clock).
// A JavaScript date counts milliseconds, which is what the rules compare too.

import type { HistoryEvent } from './protocol.ts';

const SCHEMA = 'durable-workflow.worker-replay-clock/v1';
const CANONICAL = /^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d\.\d{6}Z$/;

/** `value` as milliseconds since the epoch, or null when it is no time. */
export function instant(value: unknown): number | null {
  const at = value instanceof Date ? value.getTime() : typeof value === 'string' ? Date.parse(value) : Number.NaN;
  return Number.isFinite(at) ? at : null;
}

/**
 * When the run started, from its task's `replay_clock`, or null when that
 * doesn't prove it. A redriven run's names the start of the original run.
 */
export function provedStart(carrier: unknown, runId: unknown, history: readonly HistoryEvent[]): string | null {
  if (carrier === null || typeof carrier !== 'object') {
    return null;
  }
  const redriven = history.find((event) => event.event_type === 'WorkflowStarted')?.payload['recovery_kind'] === 'redrive';
  const { schema, workflow_run_id: run, started_at: startedAt, source } = carrier as Record<string, unknown>;
  const proved = schema === SCHEMA && run === runId && source === (redriven ? 'redrive_replayed_started_at' : 'run_started_at') && typeof startedAt === 'string' && CANONICAL.test(startedAt);
  return proved && instant(startedAt) !== null ? startedAt : null;
}

/** When the outcome that `event` records happened, or `NaN` when it doesn't say. A redrive copies outcomes and keeps their first time. */
export function outcomeInstant(event: HistoryEvent): number {
  return instant(event.payload['reused_recorded_at'] ?? event.recorded_at) ?? Number.NaN;
}

/** The later of two times. Null stands for none, and `NaN`, a missing one, wins. */
export function later(left: number | null, right: number | null): number | null {
  if (left === null || right === null) {
    return left ?? right;
  }
  return Math.max(left, right);
}
