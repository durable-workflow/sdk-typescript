// Service operations: workflow code calls what another namespace publishes.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';

import {
  ApplicationFailure,
  CancelledError,
  Client,
  defineActivity,
  defineServiceOperation,
  defineSignal,
  defineWorkflow,
  HttpTransport,
  implementActivity,
  ServiceOperationFailure,
  replay,
  type ServiceCall,
} from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

const NAMESPACE = `ts-services-${process.pid}`;
const QUEUE = unique('billing');
const target = (): Client => new Client({ endpoint: serverUrl as string, token: serverToken, namespace: NAMESPACE });

const create = defineServiceOperation<[{ amount: number }], { id: string; amount: number }>('billing', 'invoices', 'create');
const refuse = defineServiceOperation<[], never>('billing', 'invoices', 'refuse');
const missing = defineServiceOperation<[], never>('billing', 'invoices', 'missing');
const hold = defineServiceOperation<[], string>('billing', 'invoices', 'hold');
const total = defineServiceOperation<[number, number], number>('billing', 'invoices', 'total');
const poke = defineServiceOperation<[string], null>('billing', 'invoices', 'poke');

const poked = defineSignal<[string]>('billing.poked');
const sum = defineActivity<[number, number], number>('billing.sum');
const released: string[] = [];
const saw = new Map<string, string>();
const targets = [
  defineWorkflow('billing.create', async (ctx, invoice: { amount: number }) => {
    await ctx.sleep(1);
    return { id: 'inv-1', amount: invoice.amount };
  }),
  defineWorkflow('billing.refuse', async () => {
    throw new ApplicationFailure('no credit', { type: 'NoCredit' });
  }),
  defineWorkflow('billing.hold', async (ctx) => {
    try {
      const [who] = await ctx.waitForSignal(poked);
      return who;
    } catch (error) {
      await ctx.sleep(1);
      released.push(ctx.workflowId);
      throw error;
    }
  }, { signals: [poked] }),
];

const caller = defineWorkflow('it.services.caller', async (ctx) => {
  const invoice = await ctx.serviceOperation(create, { namespace: NAMESPACE, args: [{ amount: 12 }] });
  const seven = await ctx.serviceOperation(total, { namespace: NAMESPACE, args: [3, 4] });
  const failures: unknown[] = [];
  for (const operation of [refuse, missing]) {
    try {
      await ctx.serviceOperation(operation, { namespace: NAMESPACE });
    } catch (error) {
      assert.ok(error instanceof ServiceOperationFailure);
      failures.push([error.operation, error.failureType, error.closedReason, error.outcome, error.message]);
    }
  }
  await ctx.sleep(1);
  return { invoice, seven, failures };
});

const starter = defineWorkflow('it.services.starter', async (ctx, held: string) => {
  const call = await ctx.startServiceOperation(hold, { namespace: NAMESPACE, idempotencyKey: held });
  await ctx.sleep(1);
  const signalled = await ctx.serviceOperation(poke, { namespace: NAMESPACE, targetWorkflowId: call.linkedWorkflowId as string, args: ['Ada'] });
  return { call, signalled };
});

const waiter = defineWorkflow('it.services.waiter', async (ctx) => {
  try {
    return await ctx.serviceOperation(hold, { namespace: NAMESPACE });
  } catch (error) {
    if (error instanceof CancelledError) {
      await ctx.sleep(1);
    }
    throw error;
  }
});

// The run's cancellation waits behind the shield. The scope that opens then sends the call ahead in a checkpoint, and the call may end there.
const shielded = defineWorkflow('it.services.shielded', async (ctx, which: 'accepted' | 'refused' | 'open') => {
  await ctx.cancellationShield(() => ctx.waitForSignal(poked));
  const at = { namespace: NAMESPACE };
  const call = which === 'open' ? ctx.serviceOperation(hold, at) : which === 'accepted' ? ctx.startServiceOperation(create, { ...at, args: [{ amount: 12 }] }) : ctx.startServiceOperation(missing, at);
  call.ignore();
  const ended = await ctx.cancellationScope(async () => {
    try {
      await call;
      return 'accepted';
    } catch (error) {
      return error instanceof ServiceOperationFailure ? 'refused' : 'cancelled';
    }
  });
  saw.set(ctx.workflowId, ended);
  await ctx.sleep(1);
}, { signals: [poked] });

const callers = [caller, starter, waiter, shielded];

describe('service operations', { skip }, () => {
  before(async () => {
    await client().createNamespace(NAMESPACE, { retentionDays: 1 });
    const catalog = new HttpTransport({ endpoint: serverUrl as string, token: serverToken, namespace: NAMESPACE });
    const post = (path: string, body: Record<string, unknown>) => catalog.request('register a service', `/service-endpoints${path}`, { plane: 'control', body });
    await post('', { endpoint_name: 'billing' });
    await post('/billing/services', { service_name: 'invoices' });
    const operation = (name: string, kind: string, binding: Record<string, unknown>, more: Record<string, unknown> = {}) =>
      post('/billing/services/invoices/operations', { operation_name: name, operation_mode: 'sync', handler_binding_kind: kind, handler_target_reference: `billing.${name}`, handler_binding: binding, ...more });
    for (const name of ['create', 'refuse']) {
      await operation(name, 'start_workflow', { workflow_type: `billing.${name}`, queue: QUEUE }, { deadline_policy: { timeout_seconds: 60 } });
    }
    await operation('hold', 'start_workflow', { workflow_type: 'billing.hold', queue: QUEUE }, { cancellation_policy: { allow_cancel: true, propagate_to_linked_workflow: true } });
    await operation('total', 'activity_execution', { activity_type: sum.name, queue: QUEUE });
    await operation('poke', 'signal_workflow', { signal_name: poked.name });
  });

  after(async () => {
    await client().deleteNamespace(NAMESPACE).catch(() => undefined);
  });

  for (const stickyCacheSize of [100, 0]) {
    test(`results and failures come back, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('services');
      await withWorker({ namespace: NAMESPACE, taskQueue: QUEUE, workflows: targets, activities: [implementActivity(sum, async (_ctx, a, b) => a + b)] }, async () => {
        await withWorker({ taskQueue, workflows: callers, stickyCacheSize }, async () => {
          const handle = await client().start(caller, { workflowId: taskQueue, taskQueue });
          assert.deepEqual(await handle.result({ timeoutMs: 40_000 }), {
            invoice: { id: 'inv-1', amount: 12 },
            seven: 7,
            failures: [
              ['refuse', 'NoCredit', 'failed', 'handler_failed', 'no credit'],
              ['missing', 'unknown_target', 'failed', 'rejected_not_found', `Service contract component [operation] did not resolve. (service operation billing/invoices/missing in the namespace ${NAMESPACE})`],
            ],
          });
          const types = eventTypes(await history(handle.workflowId, handle.runId as string));
          assert.equal(types.filter((type) => type === 'ServiceCallCompleted').length, 2);
          assert.ok(!types.includes('WorkflowTaskFailed'));
        });
      });
    });

    test(`a started call returns at once, and a signal operation reaches its workflow, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('services');
      await withWorker({ namespace: NAMESPACE, taskQueue: QUEUE, workflows: targets }, async () => {
        await withWorker({ taskQueue, workflows: callers, stickyCacheSize }, async () => {
          const handle = await client().start(starter, { workflowId: taskQueue, taskQueue, args: [taskQueue] });
          const { call, signalled } = (await handle.result({ timeoutMs: 40_000 })) as { call: ServiceCall; signalled: unknown };
          assert.equal(call.status, 'started');
          assert.equal(signalled, null);
          assert.equal(await target().handle(call.linkedWorkflowId as string).result({ timeoutMs: 20_000 }), 'Ada');
        });
      });
    });

    test(`the run's cancellation reaches the workflow the call started, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
      const taskQueue = unique('services');
      await withWorker({ namespace: NAMESPACE, taskQueue: QUEUE, workflows: targets }, async () => {
        await withWorker({ taskQueue, workflows: callers, stickyCacheSize }, async () => {
          const before = released.length;
          const handle = await client().start(waiter, { workflowId: taskQueue, taskQueue });
          for (let open = false; !open; open = eventTypes(await history(handle.workflowId, handle.runId as string)).includes('ServiceCallStarted')) {
            await new Promise((resolve) => setTimeout(resolve, 200));
          }
          await new Promise((resolve) => setTimeout(resolve, 1_000));
          const { requestedAt, cleanupDeadlineAt } = await handle.cancel('enough');
          assert.equal(Date.parse(cleanupDeadlineAt as string) - Date.parse(requestedAt as string), 600_000);
          await assert.rejects(handle.result({ timeoutMs: 40_000 }), /cancel/i);
          assert.equal((await handle.describe()).status, 'cancelled');
          assert.equal(released.length, before + 1);
        });
      });
    });

    for (const [which, ended] of [['accepted', 'accepted'], ['refused', 'refused'], ['open', 'cancelled']] as const) {
      test(`a call that a scope sends ahead, ${which}, and the run's cancellation, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('services');
        const { failed, logger } = failedTasks();
        await withWorker({ namespace: NAMESPACE, taskQueue: QUEUE, workflows: targets }, async () => {
          await withWorker({ taskQueue, workflows: callers, stickyCacheSize, logger }, async () => {
            const handle = await client().start(shielded, { workflowId: taskQueue, taskQueue, args: [which] });
            const recorded = async () => await history(handle.workflowId, handle.runId as string);
            await eventually(async () => (eventTypes(await recorded()).includes('SignalWaitOpened') ? true : undefined));
            await handle.cancel('enough');
            await handle.signal(poked, 'go on');
            await handle.result({ timeoutMs: 20_000 }).catch(() => undefined);
            const events = await recorded();
            const live = saw.get(taskQueue);
            assert.deepEqual([(await handle.describe()).status, live, failed], ['cancelled', ended, []], eventTypes(events).join(' '));
            const replayed = await replay(shielded, events);
            assert.deepEqual([replayed.outcome !== 'nondeterminism', saw.get(taskQueue)], [true, live], JSON.stringify(replayed));
          });
        });
      });
    }
  }
});
