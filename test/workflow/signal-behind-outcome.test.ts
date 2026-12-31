// The run is cancelled, its timer fires, and a signal arrives whose handler
// starts a step, all before a worker delivers the cancellation. SDK 0.11.0
// took the handler's step for one that the workflow made after the timer (#316).

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { describe, test } from 'node:test';

import { type ActivationResult, CancelledError, defineActivity, defineSignal, defineWorkflow, fromEnvelope, type HistoryEvent, replay } from '../../src/index.ts';
import { drive, History, options, task } from './support.ts';

const log = defineActivity('it.overtaken.log');
const clean = defineActivity<[at: string], string>('it.overtaken.clean');
const note = defineSignal('note');
const flow = (goesOn: boolean) =>
  defineWorkflow(
    'it.overtaken.flow',
    async (ctx) => {
      ctx.setSignalHandler(note, () => ctx.activity(log).ignore());
      let at = 'the wait';
      try {
        await ctx.sleep(4);
        at = 'the next step';
        if (goesOn) {
          await ctx.activity(log);
        }
        return 'finished';
      } catch (error) {
        if (error instanceof CancelledError) {
          await ctx.activity(clean, at);
        }
        throw error;
      }
    },
    { signals: [note] },
  );

const recording = JSON.parse(readFileSync(join(import.meta.dirname, 'fixtures', 'recorded', 'signal-behind-outcome.json'), 'utf8')) as {
  readonly server: string;
  readonly sdk: string;
  readonly runs: ReadonlyArray<{ readonly name: string; readonly history: HistoryEvent[] }>;
};
const steps = ({ steps: all }: ActivationResult): string[] => all.map((step) => (step.kind === 'route' ? `${step.route}${'sequence' in step ? ` ${step.sequence}` : ''}` : step.kind === 'command' ? step.command.type : 'other'));

describe(`A signal behind an outcome behind a cancellation, recorded with ${recording.sdk} on ${recording.server}`, () => {
  for (const [index, { name, history }] of recording.runs.entries()) {
    const next = (events: HistoryEvent[]): Promise<ActivationResult> => task(flow(index === 1), events, { decodePayload: (payload) => fromEnvelope(payload) });
    const handler = history.findIndex(({ event_type: type }) => type === 'ActivityScheduled');

    test(`${name}: the cancellation arrives at the timer`, async () => {
      // Without the handler's step, and with it, as when a worker is lost right after it sent the step.
      for (const [events, sent] of [[history.slice(0, handler), ['cancellation-scopes/checkpoint']], [history.slice(0, handler + 1), []]] as const) {
        assert.deepEqual(steps(await next(events)), [...sent, 'deliver-cancellation 1', 'schedule_activity']);
      }
    });

    test(`${name}: the recorded run keeps its course`, async () => {
      const result = await next(history);
      assert.deepEqual(steps(result), []);
      assert.equal(result.outcome, index === 1 ? 'failed' : 'completed');
    });
  }
});

test('the outcome is a signal too: a replay has the delivery behind the step of the handler', async () => {
  const go = defineSignal('go');
  const waits = defineWorkflow(
    'test.waits',
    async (ctx) => {
      ctx.setSignalHandler(note, () => ctx.activity(log).ignore());
      await ctx.waitForSignal(go);
    },
    { signals: [go, note] },
  );
  const turn = (history: History): void => {
    history.requestRunCancellation('stop');
    history.signal('go');
    history.signal('note');
  };
  const { results, history } = await drive(waits, [turn], options(), 'cold', undefined, new History({ whole: true }));
  assert.equal(results.at(-1)?.outcome, 'failed', JSON.stringify(results.at(-1)));
  assert.deepEqual(history.events.flatMap(({ event_type: type }) => (/^(ActivityScheduled|CooperativeCancellationDelivered)$/.test(type) ? [type] : [])), ['ActivityScheduled', 'CooperativeCancellationDelivered']);
  assert.equal((await replay(waits, history.events)).outcome, 'failed');
});
