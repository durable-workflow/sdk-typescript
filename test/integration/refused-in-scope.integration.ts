// A cleanup in a shield reaches a step that can't run in a cancellation scope.
// The run stops there and says why, and with corrected code the cleanup goes
// on where it stopped. The shield protects such a cleanup only on a Server
// that delivers a scope's cancellation late.

import assert from 'node:assert/strict';
import { before, describe, type TestContext, test } from 'node:test';

import {
  type ActivityImplementation,
  defineActivity,
  defineSignal,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  type ScopeContext,
  type WorkflowContext,
} from '../../src/index.ts';
import { client, control, eventually, eventTypes, history, registered, skip, unique, withWorker } from './support.ts';

const undo = defineActivity<[string], string>('it.refused-in-scope.undo');
const note = defineSignal<[]>('it.refused-in-scope.note');
const child = defineWorkflow('it.refused-in-scope.child', async () => 'child');
const listener = defineWorkflow('it.refused-in-scope.listener', async (ctx) => {
  await ctx.waitForSignal(note);
}, { signals: [note] });

type Step = (scope: ScopeContext, ctx: WorkflowContext, id: string) => PromiseLike<unknown>;

/** Steps that can't run in a scope, what the run says, and what the message advises. */
const cases: Record<string, { refused: Step; says: RegExp; corrected: Record<string, Step> }> = {
  'a child workflow in a group': {
    refused: (scope) => scope.all([scope.activity(undo, 'second'), scope.child(child)]),
    says: /^ctx\.all\(\) member 1 \(child workflow it\.refused-in-scope\.child\) belongs to cancellation scope \w+, where a child workflow can't be in a group \(called at .*refused-in-scope\.integration\.ts:\d+:\d+\)+\. Await the child by itself there: /,
    corrected: {
      'the child by itself': async (scope) => {
        await scope.activity(undo, 'second');
        await scope.child(child);
      },
      'the group outside the scope': (_scope, ctx) => ctx.all([ctx.activity(undo, 'second'), ctx.child(child)]),
    },
  },
  'a local activity': {
    refused: (scope) => scope.localActivity(undo, 'second'),
    says: /^local activity it\.refused-in-scope\.undo was called through cancellation scope \w+, where a local activity can't run \(called at .*refused-in-scope\.integration\.ts:\d+:\d+\)+\. Use an ordinary activity there: /,
    corrected: {
      'an ordinary activity': (scope) => scope.activity(undo, 'second'),
      'the local activity outside the scope': (_scope, ctx) => ctx.localActivity(undo, 'second'),
    },
  },
  'a signal to another workflow': {
    refused: (scope, _ctx, id) => scope.signalExternalWorkflow(`${id}-listener`, note),
    says: /^signal it\.refused-in-scope\.note to workflow \S+ was sent through cancellation scope \w+, where a signal to another workflow can't be sent \(called at .*refused-in-scope\.integration\.ts:\d+:\d+\)+\. Send it outside the scope: /,
    corrected: {
      'the signal outside the scope': async (_scope, ctx, id) => {
        await ctx.signalExternalWorkflow(`${id}-listener`, note);
        await ctx.activity(undo, 'second');
      },
    },
  },
};

const flowWith = (step: Step) => defineWorkflow('it.refused-in-scope.flow', async (ctx, id: string) => {
  try {
    await ctx.cancellationScope(async (scope) => {
      await scope.activity(undo, 'booked');
      scope.cancel('enough');
      await ctx.cancellationShield(async () => {
        await scope.activity(undo, 'first');
        await step(scope, ctx, id);
        await scope.activity(undo, 'last');
      });
      await scope.sleep(600);
    });
  } catch (error) {
    return (error as Error).name;
  }
  return 'not cancelled';
});

let late = false;

before(async () => {
  if (skip === false) {
    late = /"late_delivery":true/.test(JSON.stringify(await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' })));
  }
});

describe("a shielded cleanup with a step that can't run in a scope", { skip, concurrency: 6 }, () => {
  async function corrects(t: TestContext, { refused, says }: (typeof cases)[string], corrected: Step): Promise<void> {
    if (!late) {
      t.skip('the Server takes no scope delivery after the cleanup time, so the shield does not protect such a cleanup');
      return;
    }
    const taskQueue = unique('ts-it-refused-in-scope');
    const ran: string[] = [];
    const activities = [implementActivity(undo, async (_ctx, what) => {
      ran.push(what);
      return what;
    })] as unknown as ActivityImplementation<readonly never[], unknown>[];
    await withWorker({ taskQueue, workflows: [flowWith(refused), child, listener], activities }, async () => {
      await registered(taskQueue);
      await client().start(listener, { workflowId: `${taskQueue}-listener`, taskQueue });
      await client().start(flowWith(refused), { workflowId: taskQueue, taskQueue, args: [taskQueue] });
      // The Server shows a task's failure in the run once it has failed five times with the same text.
      const attention = await eventually(async () => {
        const found = (await client().handle(taskQueue).describe()).raw['task_attention'];
        return found === null || found === undefined ? undefined : found as Record<string, unknown>;
      }, 60_000);
      assert.match(String(attention['message']), says);
      assert.deepEqual(ran, ['booked', 'first']);
    });
    const step = flowWith(corrected);
    await withWorker({ taskQueue, workflows: [step, child, listener], activities }, async () => {
      const handle = client().handle(taskQueue);
      assert.equal(await handle.result({ signal: AbortSignal.timeout(60_000) }), 'CancelledError');
      assert.deepEqual(ran, ['booked', 'first', 'second', 'last']);
      const events = await history(taskQueue, (await handle.describe()).runId as string) as unknown as HistoryEvent[];
      assert.equal(eventTypes(events as never).filter((type) => type === 'CancellationScopeDelivered').length, 1);
      await replay(step, events, { decodePayload: (value) => fromEnvelope(value as never) });
      await client().handle(`${taskQueue}-listener`).terminate('done').catch(() => undefined);
    });
  }

  for (const [name, entry] of Object.entries(cases)) {
    for (const [what, step] of Object.entries(entry.corrected)) {
      test(`${name}, corrected to ${what}`, async (t) => corrects(t, entry, step));
    }
  }
});
