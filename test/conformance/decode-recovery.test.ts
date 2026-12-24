// The pure half of the payload decode-recovery driver
// (scripts/conformance/decode_recovery/report.ts): the fixture's pass
// criteria and the same-length substitution for the external case. The
// driver itself runs against a Native Server.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  type CaseReport,
  codecCode,
  emptyReport,
  evaluate,
  eventKeys,
  type FaultView,
  notSupported,
  prefixThrough,
  tamper,
  throughHandOut,
} from '../../scripts/conformance/decode_recovery/report.ts';

function fault(count: number, overrides: Partial<FaultView> = {}): FaultView {
  return {
    task_id: `task-${count}`,
    polled: { lease_owner: 'worker-a', workflow_task_attempt: count },
    lease_owner: 'worker-a',
    workflow_task_attempt: count,
    status: 200,
    type: 'PayloadDecodeFailure',
    reason: 'payload_type_mismatch',
    sequence: 5,
    message: 'workflow history payload could not be decoded: unsafe_integer in ActivityCompleted at history sequence 5',
    codec_error: 'unsafe_integer',
    at_ms: count * 1000,
    consecutive_fault_count: count,
    available_at: null,
    run_status: 'running',
    history_unchanged: true,
    ...overrides,
  };
}

function passing(): CaseReport {
  return {
    ...emptyReport('activity_result_unsafe_long', 'activity_result'),
    codec_error: { expected: 'unsafe_integer', fixture: null },
    fault_event: 'ActivityCompleted',
    fault_sequence: 5,
    faults: [fault(1), fault(2)],
    second_attempt_delay_ms: 1500,
    prefix_preserved: true,
    final_status: 'completed',
    settled_work: { activity_executions: 1 },
    expected_settled_work: { activity_executions: 1 },
    result_matches: true,
    offline_replay: 'pass',
  };
}

test('a case that meets every criterion passes', () => {
  const report = evaluate(passing());
  assert.equal(report.status, 'pass');
  assert.deepEqual(report.notes, []);
});

test('each missed criterion fails the case with a note', () => {
  const changes: Array<[string, (report: CaseReport) => void, RegExp]> = [
    ['one fault', (report) => report.faults.pop(), /observed 1 of 2/],
    ['refused fault', (report) => ((report.faults[0] as FaultView).status = 409), /refused with HTTP 409/],
    ['stale lease', (report) => ((report.faults[1] as FaultView).lease_owner = 'worker-b'), /polled lease owner/],
    ['other reason', (report) => ((report.faults[0] as FaultView).reason = null), /reason is null/],
    ['other sequence', (report) => ((report.faults[1] as FaultView).sequence = 4), /sequence is 4, not 5/],
    ['other code', (report) => ((report.faults[0] as FaultView).codec_error = 'value_kind_mismatch'), /codec code is value_kind_mismatch/],
    ['fault count', (report) => ((report.faults[1] as FaultView).consecutive_fault_count = 1), /consecutive_fault_count is 1/],
    ['closed run', (report) => ((report.faults[0] as FaultView).run_status = 'failed'), /not open after fault 1/],
    ['history change', (report) => ((report.faults[1] as FaultView).history_unchanged = false), /history changed by fault 2/],
    ['same attempt', (report) => (report.faults[1] = fault(1, { consecutive_fault_count: 2 })), /same task attempt/],
    ['no backoff', (report) => (report.second_attempt_delay_ms = 200), /came 200 ms after/],
    ['prefix', (report) => (report.prefix_preserved = false), /prefix changed/],
    ['not completed', (report) => (report.final_status = 'failed'), /finished as failed/],
    ['repeated work', (report) => (report.settled_work = { activity_executions: 2 }), /activity_executions is 2, not 1/],
    ['result', (report) => (report.result_matches = false), /recovered value/],
    ['replay', (report) => (report.offline_replay = 'error: boom'), /offline replay: error: boom/],
  ];
  for (const [name, change, note] of changes) {
    const report = passing();
    change(report);
    const evaluated = evaluate(report);
    assert.equal(evaluated.status, 'fail', name);
    assert.ok(evaluated.notes.some((line) => note.test(line)), `${name}: ${evaluated.notes.join('; ')}`);
  }
});

test('a case this SDK cannot express stays not supported with its reason', () => {
  const report = evaluate(notSupported('signal_input', 'signal_input', 'no typed binding'));
  assert.equal(report.status, 'not_supported');
  assert.deepEqual(report.notes, ['no typed binding']);
});

test('codecCode finds the stable code in a diagnostic', () => {
  assert.equal(codecCode('fetch external payload: external_payload_integrity_mismatch: digest differs'), 'external_payload_integrity_mismatch');
  assert.equal(codecCode('workflow history payload could not be decoded: unsafe_integer in SignalReceived'), 'unsafe_integer');
  assert.equal(codecCode('something else'), null);
  assert.equal(codecCode(null), null);
});

test('prefixThrough keeps the events through a sequence', () => {
  const events = [
    { sequence: 1, event_type: 'StartAccepted', payload: {} },
    { sequence: 2, event_type: 'WorkflowStarted', payload: { a: 1 } },
    { sequence: 3, event_type: 'TimerScheduled', payload: null },
  ];
  assert.deepEqual(prefixThrough(events, 2), ['1:StartAccepted:{}', '2:WorkflowStarted:{"a":1}']);
});

test('tamper substitutes one character of the same class and keeps the length', () => {
  const original = new TextEncoder().encode('wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA==');
  const altered = tamper(original);
  assert.equal(altered.length, original.length);
  const changed = [...altered].flatMap((value, index) => (value === original[index] ? [] : [index]));
  assert.deepEqual(changed, [Math.floor(original.length / 2)]);
  assert.match(String.fromCharCode(altered[changed[0] as number] as number), /[A-Za-z0-9]/);
  assert.equal(original[changed[0] as number], 'wwHioz3/VYAiNw4EAjAKCHplcm8CMQoGb25lAA=='.charCodeAt(changed[0] as number));
  assert.deepEqual(tamper(new Uint8Array([0x41, 0x41, 0x41])), new Uint8Array([0x41, 0x42, 0x41]));
});

test('throughHandOut takes the two rows of the hand-out, and a third row still counts as a change', () => {
  const rows = (...later: Array<[string, Record<string, unknown>]>) =>
    ([
      ['WorkflowStarted', {}],
      ['SignalWaitOpened', { sequence: 1 }],
      ['SignalReceived', { signal_id: 'signal-1', command: { message_sequence: 4 } }],
      ...later,
    ] as Array<[string, Record<string, unknown>]>).map(([event_type, payload], index) => ({ sequence: index + 1, event_type, payload }));
  const applied: [string, Record<string, unknown>] = ['SignalApplied', { signal_id: 'signal-1' }];
  const cursor: [string, Record<string, unknown>] = ['MessageCursorAdvanced', { stream_key: 'instance:run', new_position: 4 }];
  const handedOut = eventKeys(rows(applied, cursor));
  assert.deepEqual(throughHandOut(rows(applied, cursor), 3), handedOut);
  for (const third of [cursor, ['TimerScheduled', { sequence: 2 }], ['SignalApplied', { signal_id: 'signal-2' }]] as Array<[string, Record<string, unknown>]>) {
    const events = rows(applied, cursor, third);
    assert.deepEqual(throughHandOut(events, 3), handedOut);
    assert.notDeepEqual(eventKeys(events), throughHandOut(events, 3), `${third[0]} after the hand-out is a change`);
  }
  const others: Array<Array<[string, Record<string, unknown>]>> = [
    [],
    [applied],
    [cursor, applied],
    [['SignalApplied', { signal_id: 'signal-2' }], cursor],
    [applied, ['MessageCursorAdvanced', { stream_key: 'instance:run', new_position: 5 }]],
    [applied, ['MessageCursorAdvanced', { stream_key: 'orders', new_position: 4 }]],
    [applied, ['TimerScheduled', { sequence: 2 }], cursor],
  ];
  for (const later of others) {
    assert.deepEqual(throughHandOut(rows(...later), 3), eventKeys(rows()), JSON.stringify(later));
  }
});
