// The pure part of the payload decode-recovery driver: the report each case
// writes and the pass criteria of the shared fixture
// (https://github.com/durable-workflow/.github/blob/main/conformance/payloads/payload-decode-recovery-v1.json).
// It imports nothing from the SDK, so the unit tests load it directly.

/** One accepted or refused `POST /worker/workflow-tasks/{id}/fail` the incompatible worker sent. */
export interface FaultView {
  task_id: string;
  /** The lease owner and attempt the poll answer gave this task. */
  polled: { lease_owner: string | null; workflow_task_attempt: number | null };
  lease_owner: string | null;
  workflow_task_attempt: number | null;
  /** The HTTP status of the fail request. */
  status: number;
  type: string | null;
  reason: string | null;
  sequence: number | null;
  message: string | null;
  /** The codec code the message names. */
  codec_error: string | null;
  /** Milliseconds from the case's start when the fail request was answered. */
  at_ms: number;
  /** `workflow_task_retry` from the run description right after the fault. */
  consecutive_fault_count: number | null;
  available_at: string | null;
  /** The run's status right after the fault. */
  run_status: string | null;
  /** Whether the run's whole history still equals the committed prefix right after the fault. */
  history_unchanged: boolean;
}

export interface CaseReport {
  case: string;
  boundary: string;
  status: 'pass' | 'fail' | 'not_supported';
  /** Why a case is not supported, or what failed. */
  notes: string[];
  binding: { incompatible: string; compatible: string } | null;
  payload: { golden_case: string; blob: string; value_pointer?: string } | null;
  workflow_id: string | null;
  run_id: string | null;
  fault_event: string | null;
  fault_sequence: number | null;
  /** The codec code this SDK reports, and the one the fixture names. */
  codec_error: { expected: string; fixture: string | null } | null;
  faults: FaultView[];
  second_attempt_delay_ms: number | null;
  prefix_preserved: boolean;
  final_status: string | null;
  settled_work: Record<string, number>;
  expected_settled_work: Record<string, number>;
  result_matches: boolean;
  offline_replay: string | null;
}

export const DECODE_FAULT_REASON = 'payload_type_mismatch';
export const MINIMUM_SECOND_ATTEMPT_DELAY_MS = 1000;

const CODEC_CODES = [
  'unsafe_integer',
  'value_kind_mismatch',
  'unsupported_value_type',
  'invalid_payload_framing',
  'unsupported_payload_schema',
  'payload_envelope_unsupported',
  'external_payload_sha256_mismatch',
  'external_payload_integrity_mismatch',
  'external_payload_not_found',
];

/** The first stable codec code a diagnostic names, or null. */
export function codecCode(text: string | null | undefined): string | null {
  if (typeof text !== 'string') {
    return null;
  }
  return CODEC_CODES.find((code) => text.includes(code)) ?? null;
}

/** A report for a case this SDK cannot express, with the reason. */
export function notSupported(id: string, boundary: string, reason: string): CaseReport {
  return { ...emptyReport(id, boundary), status: 'not_supported', notes: [reason] };
}

export function emptyReport(id: string, boundary: string): CaseReport {
  return {
    case: id,
    boundary,
    status: 'fail',
    notes: [],
    binding: null,
    payload: null,
    workflow_id: null,
    run_id: null,
    fault_event: null,
    fault_sequence: null,
    codec_error: null,
    faults: [],
    second_attempt_delay_ms: null,
    prefix_preserved: false,
    final_status: null,
    settled_work: {},
    expected_settled_work: {},
    result_matches: false,
    offline_replay: null,
  };
}

/**
 * Applies the fixture's pass criteria and sets `status`, adding a note for
 * each criterion the case missed:
 *
 * - two accepted, fenced workflow-task faults on distinct task attempts,
 *   with reason `payload_type_mismatch`, `sequence` at the undecodable event
 *   and the expected codec code;
 * - `consecutive_fault_count` 1 then 2, with at least 1,000 ms before the
 *   second attempt, the run open and its history unchanged after each;
 * - the committed prefix unchanged in the completed history, the run
 *   completed with the recovered value, no settled work repeated, and the
 *   completed history replayed offline.
 */
export function evaluate(report: CaseReport): CaseReport {
  if (report.status === 'not_supported') {
    return report;
  }
  const misses: string[] = [];
  const faults = report.faults.slice(0, 2);
  if (faults.length < 2) {
    misses.push(`observed ${faults.length} of 2 workflow-task faults`);
  }
  faults.forEach((fault, index) => {
    const label = `fault ${index + 1}`;
    if (fault.status < 200 || fault.status >= 300) {
      misses.push(`${label} was refused with HTTP ${fault.status}`);
    }
    if (fault.lease_owner === null || fault.lease_owner !== fault.polled.lease_owner || fault.workflow_task_attempt !== fault.polled.workflow_task_attempt) {
      misses.push(`${label} did not carry the polled lease owner and attempt`);
    }
    if (fault.reason !== DECODE_FAULT_REASON) {
      misses.push(`${label} reason is ${String(fault.reason)}`);
    }
    if (fault.sequence !== report.fault_sequence) {
      misses.push(`${label} sequence is ${String(fault.sequence)}, not ${String(report.fault_sequence)}`);
    }
    if (report.codec_error !== null && fault.codec_error !== report.codec_error.expected) {
      misses.push(`${label} codec code is ${String(fault.codec_error)}`);
    }
    if (fault.consecutive_fault_count !== index + 1) {
      misses.push(`${label} consecutive_fault_count is ${String(fault.consecutive_fault_count)}`);
    }
    if (fault.run_status === null || TERMINAL.has(fault.run_status)) {
      misses.push(`the run was not open after ${label}`);
    }
    if (!fault.history_unchanged) {
      misses.push(`the history changed by ${label}`);
    }
  });
  if (faults.length === 2) {
    const [first, second] = faults as [FaultView, FaultView];
    if (first.task_id === second.task_id && first.workflow_task_attempt === second.workflow_task_attempt) {
      misses.push('both faults came from the same task attempt');
    }
    if (report.second_attempt_delay_ms === null || report.second_attempt_delay_ms < MINIMUM_SECOND_ATTEMPT_DELAY_MS) {
      misses.push(`the second attempt came ${String(report.second_attempt_delay_ms)} ms after the first fault`);
    }
  }
  if (!report.prefix_preserved) {
    misses.push('the committed history prefix changed');
  }
  if (report.final_status !== 'completed') {
    misses.push(`the run finished as ${String(report.final_status)}`);
  }
  for (const [key, expected] of Object.entries(report.expected_settled_work)) {
    if (report.settled_work[key] !== expected) {
      misses.push(`${key} is ${String(report.settled_work[key])}, not ${expected}`);
    }
  }
  if (!report.result_matches) {
    misses.push('the completed run did not return the recovered value');
  }
  if (report.offline_replay !== 'pass') {
    misses.push(`offline replay: ${String(report.offline_replay)}`);
  }
  return { ...report, status: misses.length === 0 ? 'pass' : 'fail', notes: [...report.notes, ...misses] };
}

const TERMINAL = new Set(['completed', 'failed', 'cancelled', 'terminated', 'timed_out', 'continued']);

/** Whether a run status is terminal. */
export function isTerminal(status: string | null): boolean {
  return status !== null && TERMINAL.has(status);
}

/** A stable key per history event, to compare prefixes. */
export function eventKeys(events: ReadonlyArray<{ sequence: number; event_type: string; payload: unknown }>): string[] {
  return events.map((event) => `${event.sequence}:${event.event_type}:${JSON.stringify(event.payload)}`);
}

/**
 * The history that a task gets for a signal, as {@link eventKeys}: through the
 * two rows that the Server records when it hands out the task, before a worker
 * reads anything. These are the signal's own `SignalApplied` and the step of
 * the run's message cursor to it. Without exactly these two, it ends at the signal.
 */
export function throughHandOut(events: ReadonlyArray<{ sequence: number; event_type: string; payload: unknown }>, signal: number): string[] {
  const row = (sequence: number): { type: string | undefined; payload: Record<string, unknown> } => {
    const event = events.find((each) => each.sequence === sequence);
    return { type: event?.event_type, payload: (event?.payload ?? {}) as Record<string, unknown> };
  };
  const [received, applied, cursor] = [row(signal), row(signal + 1), row(signal + 2)];
  const { signal_id: id, command } = received.payload;
  const position = (command as Record<string, unknown> | undefined)?.['message_sequence'];
  const handedOut =
    applied.type === 'SignalApplied' && id !== undefined && applied.payload['signal_id'] === id
    && cursor.type === 'MessageCursorAdvanced' && String(cursor.payload['stream_key']).startsWith('instance:')
    && position !== undefined && cursor.payload['new_position'] === position;
  return prefixThrough(events, handedOut ? signal + 2 : signal);
}

/** The events through `sequence`, as keys. */
export function prefixThrough(events: ReadonlyArray<{ sequence: number; event_type: string; payload: unknown }>, sequence: number): string[] {
  return eventKeys(events.filter((event) => event.sequence <= sequence));
}

/**
 * Changes one character in the middle of a stored object to another of the
 * same class, keeping its length, as the fixture's same-length substitution
 * does.
 */
export function tamper(bytes: Uint8Array): Uint8Array {
  const altered = Uint8Array.from(bytes);
  const index = Math.floor(altered.length / 2);
  const value = altered[index] as number;
  const letterOrDigit = (value >= 0x30 && value <= 0x39) || (value >= 0x41 && value <= 0x5a) || (value >= 0x61 && value <= 0x7a);
  altered[index] = value === 0x41 ? 0x42 : letterOrDigit ? 0x41 : value ^ 0x01;
  return altered;
}
