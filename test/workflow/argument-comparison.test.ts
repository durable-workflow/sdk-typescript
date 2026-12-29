// Replay compares the arguments of recorded steps (.github#879). The rules
// come with shared cases; the history is a run of this SDK on Server 3.75.0.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay, toEnvelope } from '../../src/index.ts';
import { argumentDifferences, compareArguments } from '../../src/workflow/argument-comparison.ts';
import { conformanceFixture } from '../conformance/support.ts';

interface SharedCase {
  name: string;
  recorded_blob: string;
  current_blob: string;
  differences: string[];
}

interface Order {
  order: string;
  item: string;
  other: string;
}

const charge = defineActivity<[unknown], string>('charge');
const price = defineActivity<[unknown, unknown], number>('price');
const paid = defineSignal<[unknown]>('paid');

/** The recorded workflow; `changed` gives steps other arguments. */
const order = (changed: { charge?: unknown; price?: unknown; paid?: unknown; amount?: unknown } = {}) =>
  defineWorkflow('order', async (ctx, input: Order) => {
    const cost = await ctx.localActivity(price, 'price' in changed ? changed.price : input.item, null);
    const receipt = await ctx.activity(charge, 'charge' in changed ? changed.charge : { note: null, at: '2026-12-23', amount: 4200, order: input.order });
    await ctx.signalExternalWorkflow(input.other, paid, 'paid' in changed ? changed.paid : { receipt, cost });
    return receipt;
  });

const recorded = (): HistoryEvent[] => JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'argument-comparison', 'native-3.75.0.json'), 'utf8')) as HistoryEvent[];

describe('the shared cases', () => {
  for (const { name, recorded_blob, current_blob, differences } of conformanceFixture<{ cases: SharedCase[] }>('argument-comparison/cases-v1.json').cases) {
    test(name, () => {
      const [before, now] = [recorded_blob, current_blob].map((blob) => fromEnvelope({ codec: 'avro', blob }, { longs: 'bigint' }));
      const paths = (left: unknown, right: unknown): string[] => argumentDifferences(left, right).map(({ path }) => path);
      assert.deepEqual(paths(before, now), differences);
      assert.deepEqual(paths(now, before), differences);
    });
  }
});

describe('replay()', () => {
  test('accepts the recorded arguments, whatever the order of the keys', async () => {
    const result = await replay(order(), recorded());
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual(result.notCompared, []);
  });

  const message = async (changed: Parameters<typeof order>[0]): Promise<string> => {
    const result = await replay(order(changed), recorded());
    assert.equal(result.outcome, 'nondeterminism');
    assert.equal(result.nondeterminism.reason, 'changed_arguments');
    return `${result.nondeterminism.recorded_event_type} ${result.nondeterminism.message}`;
  };

  test('finds a changed argument of each kind of step, and shows both values', async () => {
    assert.match(await message({ charge: { order: 'o-1', amount: 0, at: '2026-12-23' } }), /^ActivityScheduled the arguments of activity "charge" \(step 2\) differ .*:\n {2}\[0\]\.amount: 4200 -> 0\n.*acceptChangedArguments: \["charge"\]/);
    assert.match(await message({ price: 'pen' }), /^ActivityScheduled the arguments of local activity "price" \(step 1\) differ .*:\n {2}\[0\]: "book" -> "pen"\n/);
    assert.match(await message({ paid: null }), /^ExternalSignalRequested the arguments of signal "paid" \(step 3\) differ .*:\n {2}\[0\]: \{.*\} -> null\n/);
  });

  test('a field that reads as undefined is a change, and so is a value that no payload can hold', async () => {
    assert.match(await message({ charge: { order: undefined, amount: 4200, at: '2026-12-23' } }), /\[0\]\.order: "o-1" -> null/);
    assert.match(await message({ charge: { order: () => 1, amount: 4200, at: '2026-12-23' } }), /all arguments: .* -> "can't be sent: unsupported_value_type/);
  });

  test('goes on with a change that is accepted by name', async () => {
    const changed = order({ charge: 1, paid: 2 });
    assert.equal((await replay(changed, recorded(), { acceptChangedArguments: ['charge'] })).outcome, 'nondeterminism');
    assert.equal((await replay(changed, recorded(), { acceptChangedArguments: ['charge', 'paid'] })).outcome, 'completed');
  });

  test('names a step that it cannot compare, and skips one without recorded arguments', async () => {
    const arrange = (edit: (activity: Record<string, unknown>) => void): HistoryEvent[] => {
      const events = recorded();
      edit(events.find((event) => event.event_type === 'ActivityScheduled' && event.payload['activity_type'] === 'charge')?.payload['activity'] as Record<string, unknown>);
      return events;
    };
    const unreadable = await replay(order({ charge: 1 }), arrange((activity) => (activity['arguments'] = { codec: 'avro', external_payload: { uri: 's3://a' } })));
    assert.equal(unreadable.outcome, 'completed');
    assert.equal(unreadable.notCompared.length, 1);
    assert.match(unreadable.notCompared[0] as string, /^activity "charge" \(step 2\): /);
    const absent = await replay(order({ charge: 1 }), arrange((activity) => delete activity['arguments']));
    assert.deepEqual([absent.outcome, absent.notCompared], ['completed', []]);
  });
});

test('encrypted arguments are compared once they are decoded', () => {
  const decode = (payload: unknown): unknown => [(payload as { secret: number }).secret];
  assert.deepEqual(compareArguments({ codec: 'vault', secret: 7 }, [7], decode), []);
  assert.equal(compareArguments({ codec: 'vault', secret: 7 }, [8], decode)?.length, 1);
});

describe('child workflow argument comparison (server#2042)', () => {
  const child = defineWorkflow('invoice', async (_ctx, _input: unknown) => 'inv-1');
  const parent = (arg: unknown) =>
    defineWorkflow('billing', async (ctx) => ctx.child(child, { args: [arg] }));

  const childHistory = (withArguments: boolean): HistoryEvent[] => [
    { sequence: 1, event_type: 'WorkflowStarted', payload: { workflow_type: 'billing', arguments: toEnvelope([]) } },
    {
      sequence: 2,
      event_type: 'ChildWorkflowScheduled',
      payload: {
        sequence: 1,
        child_workflow_type: 'invoice',
        child_workflow_instance_id: 'child-1',
        cancellation_policy: 'abandon',
        ...(withArguments ? { arguments: toEnvelope([{ order: 'o-1', amount: 4200 }]), payload_codec: 'avro' } : {}),
      },
    },
    { sequence: 3, event_type: 'ChildRunStarted', payload: { sequence: 1, child_workflow_type: 'invoice', child_workflow_instance_id: 'child-1', child_workflow_run_id: 'run-child-1' } },
    { sequence: 4, event_type: 'ChildRunCompleted', payload: { sequence: 1, result: toEnvelope('inv-1') } },
    { sequence: 5, event_type: 'WorkflowCompleted', payload: { output: toEnvelope('inv-1') } },
  ];

  test('accepts matching child arguments regardless of key order and detects changes', async () => {
    const ok = await replay(parent({ amount: 4200, order: 'o-1', note: null }), childHistory(true));
    assert.equal(ok.outcome, 'completed', JSON.stringify(ok));
    assert.deepEqual(ok.notCompared, []);

    const changed = await replay(parent({ order: 'o-1', amount: 99 }), childHistory(true));
    assert.equal(changed.outcome, 'nondeterminism');
    assert.equal(changed.nondeterminism.reason, 'changed_arguments');
    assert.equal(changed.nondeterminism.recorded_event_type, 'ChildWorkflowScheduled');
    assert.match(changed.nondeterminism.message, /the arguments of child workflow "invoice" \(step 1\) differ .*:\n {2}\[0\]\.amount: 4200 -> 99\n.*acceptChangedArguments: \["invoice"\]/);

    const accepted = await replay(parent({ order: 'o-1', amount: 99 }), childHistory(true), { acceptChangedArguments: ['invoice'] });
    assert.equal(accepted.outcome, 'completed');
  });

  test('keeps histories without recorded child arguments valid and reports them as not compared', async () => {
    const legacy = await replay(parent({ order: 'different' }), childHistory(false));
    assert.equal(legacy.outcome, 'completed', JSON.stringify(legacy));
    assert.equal(legacy.notCompared.length, 1);
    assert.match(legacy.notCompared[0] as string, /^child workflow "invoice" \(step 1\): /);
  });
});
