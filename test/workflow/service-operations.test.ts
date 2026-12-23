// Service operations in workflow code: the command, the outcomes it settles
// at, replay, and the shapes refused before anything is sent.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  defineServiceOperation,
  defineWorkflow,
  fromEnvelope,
  replay,
  ServiceOperationFailure,
  type Step,
  toWireCommand,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';
import { capabilities } from '../corpus/harness.ts';
import { drive, options } from './support.ts';

const charge = defineServiceOperation<[number], string>('billing', 'invoices', 'charge');
const missing = defineServiceOperation<[], never>('billing', 'invoices', 'missing');

function commands(result: ActivationResult | undefined): Extract<Step, { kind: 'command' }>['command'][] {
  return (result?.steps ?? []).filter((step): step is Extract<Step, { kind: 'command' }> => step.kind === 'command').map((step) => step.command);
}

const granted = () => options({ capabilities: { ...capabilities(), service_operations: true } });

const caller = defineWorkflow('test.service.caller', async (ctx) => {
  const receipt = await ctx.serviceOperation(charge, { namespace: 'billing-prod', args: [12], taskQueue: 'q', labels: { a: 'b' }, duplicatePolicy: 'use-existing' });
  const started = await ctx.startServiceOperation(charge, { args: [13] });
  const failures: unknown[] = [];
  for (const operation of [charge, missing]) {
    await ctx.serviceOperation(operation as typeof charge, { args: [14] }).catch((error: unknown) => {
      assert.ok(error instanceof ServiceOperationFailure);
      failures.push([error.operation, error.failureType, error.closedReason, error.outcome, error.serviceCallId, error.message]);
    });
  }
  return { receipt, started, failures };
});

async function refusal(body: (ctx: WorkflowContext) => Promise<unknown>, runOptions = granted()): Promise<unknown> {
  const { results } = await drive(defineWorkflow('test.service.refused', body) as WorkflowDefinition<readonly unknown[], unknown>, [], runOptions);
  const last = results.at(-1);
  assert.equal(last?.outcome, 'refused', JSON.stringify(last));
  return last?.outcome === 'refused' ? [last.refusal.kind, last.refusal.capability] : null;
}

describe('service operations in workflow code', () => {
  test('settle at the recorded outcome, and replay calls nothing again', async () => {
    for (const mode of ['warm', 'cold'] as const) {
      const { results, history } = await drive(
        caller,
        [(h) => h.serviceCallEnded(1, 'Completed', { response_payload: 'paid' }), (h) => h, (h) => h.serviceCallEnded(3, 'Cancelled'), (h) => h],
        granted(),
        mode,
      );
      const [first] = commands(results[0]);
      assert.deepEqual(first, {
        type: 'start_service_operation',
        endpoint_name: 'billing',
        service_name: 'invoices',
        operation_name: 'charge',
        request_payload: [12],
        mode_override: 'sync',
        wait_for: 'completed',
        metadata: { caller_sdk_language: 'sdk-typescript' },
        namespace: 'billing-prod',
        queue: 'q',
        labels: { a: 'b' },
        duplicate_start_policy: 'return_existing_active',
      });
      assert.deepEqual(fromEnvelope(toWireCommand(first as never)['request_payload']), [12]);
      const second = commands(results[1])[0];
      assert.deepEqual([second?.['wait_for'], second?.['mode_override'], second?.['namespace']], ['accepted', 'async', undefined]);
      assert.deepEqual(commands(results.at(-1)), [
        {
          type: 'complete_workflow',
          result: {
            receipt: 'paid',
            started: { serviceCallId: 'call-2', status: 'started', linkedWorkflowId: 'target-1', linkedRunId: null },
            failures: [
              ['charge', 'service_call_cancelled', 'cancelled', null, 'call-3', 'service operation billing/invoices/charge was cancelled'],
              ['missing', 'unknown_target', 'failed', 'rejected_not_found', 'call-4', "no such operation (service operation billing/invoices/missing in the workflow's own namespace)"],
            ],
          },
        },
      ]);
      const replayed = await replay(caller, history.events, { capabilities: capabilities() });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
    }
  });

  test('a changed operation, namespace or wait is nondeterministic', async () => {
    const { history } = await drive(caller, [], granted());
    const other = defineServiceOperation<[number], string>('billing', 'invoices', 'refund');
    const changes: ((ctx: WorkflowContext) => Promise<unknown>)[] = [
      (ctx) => ctx.serviceOperation(other, { namespace: 'billing-prod', args: [12] }),
      (ctx) => ctx.serviceOperation(charge, { namespace: 'billing-test', args: [12] }),
      (ctx) => ctx.serviceOperation(charge, { args: [12] }),
      (ctx) => ctx.startServiceOperation(charge, { namespace: 'billing-prod', args: [12] }),
      (ctx) => ctx.sleep(1),
    ];
    for (const change of changes) {
      const replayed = await replay(defineWorkflow(caller.name, async (ctx) => await change(ctx)), history.events, { capabilities: capabilities() });
      assert.equal(replayed.outcome, 'nondeterminism', String(change));
    }
  });

  test('are refused where the Server takes none', async () => {
    assert.deepEqual(await refusal(async (ctx) => await ctx.serviceOperation(charge, { args: [1] }), options({ capabilities: capabilities() })), ['unsupported_capability', 'start_service_operation']);
    assert.deepEqual(await refusal(async (ctx) => await ctx.cancellationScope((scope) => scope.serviceOperation(charge, { args: [1] }))), ['unsupported_operation', 'start_service_operation']);
    assert.deepEqual(await refusal(async (ctx) => await ctx.all([ctx.serviceOperation(charge, { args: [1] }), ctx.sleep(1)])), ['unsupported_group_member', undefined]);
  });

  test('wrong options are a TypeError', async () => {
    const wrong: ((ctx: WorkflowContext) => unknown)[] = [
      (ctx) => ctx.serviceOperation('charge' as never),
      (ctx) => ctx.serviceOperation(charge, null as never),
      (ctx) => ctx.serviceOperation(charge, { args: 1 as never }),
      (ctx) => ctx.serviceOperation(charge, { args: [1], namespace: ' ' }),
      (ctx) => ctx.serviceOperation(charge, { args: [1], memo: [] as never }),
      (ctx) => ctx.startServiceOperation(charge, { args: [1], duplicatePolicy: 'both' as never }),
    ];
    const checked = defineWorkflow('test.service.checked', async (ctx) => {
      for (const call of wrong) {
        assert.throws(() => call(ctx), TypeError);
      }
      return 'checked';
    });
    const { results } = await drive(checked, [], granted());
    assert.deepEqual(commands(results[0]), [{ type: 'complete_workflow', result: 'checked' }]);
  });
});
