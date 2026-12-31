// A signal that the worker can't read is rejected, and the run goes on as if
// it hadn't come. Needs Server 3.83.0.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, encodeArguments, segment, type WorkflowContext } from '../../src/index.ts';
import { client, control, eventTypes, eventually, failedTasks, history, skip, unique, withWorker } from './support.ts';

// The Server takes an encrypted value without opening it. This SDK can't open one.
const encrypted = 'wwELpww/1sMRygIseGNoYWNoYTIwcG9seTEzMDUtaWV0ZgprZXktMTAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=';

const go = defineSignal<[string]>('it.unreadable.go');
const other = defineSignal<[string]>('it.unreadable.other');

const waits: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
  wait: async (ctx) => (await ctx.waitForSignal(go))[0],
  'wait with a time limit': async (ctx) => (await ctx.waitForSignal(go, { timeout: 40 }))?.[0],
  race: async (ctx) => {
    const { key, value } = await ctx.race({ go: ctx.waitForSignal(go), other: ctx.waitForSignal(other) });
    return `${key} ${(value as string[])[0]}`;
  },
  handler: async (ctx) => {
    const got: string[] = [];
    ctx.setSignalHandler(go, (value) => void got.push(value));
    await ctx.condition('one', () => got.length > 0);
    return got.join();
  },
};

const sendEncrypted = (workflowId: string): Promise<unknown> =>
  control().request('signal', `/workflows/${segment(workflowId)}/signal/${segment(go.name)}`, { plane: 'control', body: { input: { codec: 'avro', blob: encrypted } } });

const flow = defineWorkflow('it.unreadable-signal', async (ctx, how: string) => (waits[how] as (ctx: WorkflowContext) => Promise<unknown>)(ctx), { signals: [go, other] });

describe('a signal that this SDK cannot read', { skip }, () => {
  for (const how of Object.keys(waits)) {
    for (const stickyCacheSize of [100, 0]) {
      test(`is rejected, and the ${how} goes on, with a cache of ${stickyCacheSize}`, { timeout: 60_000 }, async () => {
        const taskQueue = unique('unreadable');
        const { failed, logger } = failedTasks();
        /** Whether the task with the signal had only the events that are new to a kept run. */
        let onlyNew: boolean | undefined;
        const send: typeof fetch = async (input, init) => {
          const response = await fetch(input, init);
          const text = await response.clone().text();
          if (String(input).endsWith('/workflow-tasks/poll') && text.includes(encrypted)) {
            onlyNew ??= ((JSON.parse(text) as { task: { history_after_sequence?: number } }).task.history_after_sequence ?? 0) > 0;
          }
          return response;
        };
        await withWorker({ taskQueue, workflows: [flow], stickyCacheSize, logger, fetch: send }, async () => {
          const handle = await client().start(flow, { workflowId: taskQueue, taskQueue, args: [how] });
          const events = async (): Promise<string[]> => eventTypes(await history(taskQueue, handle.runId as string));
          await eventually(async () => ((await events()).some((type) => /WaitOpened$/.test(type)) ? true : undefined));
          await sendEncrypted(taskQueue);
          await eventually(async () => ((await events()).includes('SignalRejected') ? true : undefined));
          const next = how === 'race' ? other : go;
          await handle.signal(next, 'good');
          assert.equal(await handle.result({ timeoutMs: 30_000 }), how === 'race' ? 'other good' : 'good');
          const [rejected, ...more] = (await history(taskQueue, handle.runId as string)).filter(({ event_type: type }) => type === 'SignalRejected');
          assert.deepEqual([rejected?.payload['rejection_reason'], more], ['invalid_signal_arguments', []]);
          assert.equal(onlyNew, stickyCacheSize > 0);
          assert.equal(failed.length, 1);
          assert.match(String(failed[0]), /it\.unreadable\.go.* the TypeScript SDK doesn't support encrypted payloads/);
        });
      });
    }
  }

  test('stays once a worker that could read it has recorded a step behind it', { timeout: 60_000 }, async () => {
    const taskQueue = unique('unreadable');
    const steps = defineWorkflow('it.unreadable-signal.step', async (ctx) => {
      const [value] = await ctx.waitForSignal(go);
      await ctx.sleep(1);
      return value;
    }, { signals: [go] });
    /** Gets the arguments as a worker with the key would read them. */
    const withKey: typeof fetch = async (input, init) => {
      const response = await fetch(input, init);
      return new Response((await response.text()).replaceAll(encrypted, encodeArguments(['good']).blob), { status: response.status, headers: response.headers });
    };
    const handle = await client().start(steps, { workflowId: taskQueue, taskQueue });
    const types = async (): Promise<string[]> => eventTypes(await history(taskQueue, handle.runId as string));
    await sendEncrypted(taskQueue);
    await withWorker({ taskQueue, workflows: [steps], fetch: withKey }, () => eventually(async () => ((await types()).includes('TimerScheduled') ? true : undefined)));
    const { failed, logger } = failedTasks();
    await withWorker({ taskQueue, workflows: [steps], logger }, () => eventually(async () => (failed.length > 0 ? true : undefined)));
    assert.match(String(failed[0]), /payload_type_mismatch/);
    assert.ok(!(await types()).includes('SignalRejected'));
    assert.equal(await withWorker({ taskQueue, workflows: [steps], fetch: withKey }, () => handle.result({ timeoutMs: 30_000 })), 'good');
  });
});
