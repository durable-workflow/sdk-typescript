// A task has a condition recorded and is then tried again, now with an update.
// Neither the condition nor the answer to an update takes a sequence, so the
// checkpoints of both attempts start at the same one. They had the same ID, and
// the Server refused the second one on every attempt.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineUpdate, defineWorkflow } from '../../src/index.ts';
import { client, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

const add = defineUpdate<[], number>('it.checkpoints.add');
const go = defineSignal<[]>('it.checkpoints.go');

const flow = defineWorkflow(
  'it.checkpoints.flow',
  async (ctx) => {
    let added = 0;
    let gone = false;
    ctx.setUpdateHandler(add, () => ++added);
    ctx.setSignalHandler(go, () => {
      gone = true;
    });
    await ctx.condition('gone', () => gone);
    return ctx.cancellationScope(async (scope) => scope.sideEffect(() => 'done'));
  },
  { signals: [go], updates: [add] },
);

describe('two checkpoints of one task start at the same sequence', { skip }, () => {
  for (const lost of [false, true]) {
    for (const stickyCacheSize of [100, 0]) {
      test(`${lost ? 'their answers are lost, ' : ''}sticky cache ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('checkpoints');
        const { failed, logger } = failedTasks();
        const sent: { task: string; id: string; start: number }[] = [];
        let runId = '';
        let answer: Promise<number> | undefined;
        const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, runId));
        const seen = async (type: string): Promise<unknown> => eventually(async () => ((await types()).includes(type) ? true : undefined));
        const send: typeof fetch = async (input, init) => {
          const url = String(input);
          if (url.endsWith('/cancellation-scopes/open') && !(await types()).includes('UpdateApplied')) {
            answer ??= client().handle(taskQueue).update(add, []);
            answer.catch(() => undefined);
            await seen('UpdateAccepted');
            return Response.json({ reason: 'refused_by_the_test' }, { status: 409 });
          }
          const response = await fetch(input, init);
          if (url.endsWith('/cancellation-scopes/checkpoint')) {
            const { checkpoint_id: id, start_sequence: start } = JSON.parse(String(init?.body)) as { checkpoint_id: string; start_sequence: number };
            const repeated = sent.some((other) => other.id === id);
            sent.push({ task: url, id, start });
            if (lost && !repeated && response.ok) {
              throw new TypeError('the answer is lost');
            }
          }
          return response;
        };
        await withWorker({ taskQueue, workflows: [flow], stickyCacheSize, fetch: send, logger }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue });
          runId = String(handle.runId);
          await seen('ConditionWaitOpened');
          await handle.signal(go);
          const result = await handle.result({ timeoutMs: 30_000 }).catch(String);
          const told = `${JSON.stringify(sent)} ${failed.join(' ')} ${(await types()).join(' ')}`;
          assert.equal(result, 'done', told);
          assert.equal(await answer, 1);
          assert.ok(failed.every((each) => each.includes('refused_by_the_test')), told);
          const checkpoints = [...new Map(sent.map((request) => [request.id, request])).values()];
          assert.deepEqual(checkpoints.map(({ task, start }) => [task, start]), Array(2).fill([sent[0]?.task, sent[0]?.start]), told);
          assert.equal(sent.length, lost ? 4 : 2, told);
          for (const once of ['ConditionWaitSatisfied', 'UpdateCompleted', 'CancellationScopeOpened', 'SideEffectRecorded']) {
            assert.equal((await types()).filter((type) => type === once).length, 1, `${once}: ${told}`);
          }
        });
      });
    }
  }
});
