// A call that gets something it doesn't take fails the workflow task with the
// reason, whatever the code does with the error. So the run waits for corrected
// code, and never goes another way.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { ApplicationFailure, defineActivity, defineServiceOperation, defineSignal, defineUpdate, defineWorkflow, withActivityOptions, type WorkflowContext } from '../../src/index.ts';
import { toWireCommands } from '../../src/worker/wire.ts';
import { drive, type History } from './support.ts';

const act = defineActivity<[], string>('test.act');
const child = defineWorkflow('test.child', async () => 'child');
const charge = defineServiceOperation('payments', 'ledger', 'charge');
const change = defineUpdate<[], string>('change');
const other = defineUpdate<[], string>('other');
const go = defineSignal('go');
const answers = (history: History): string[] =>
  history.events.filter(({ event_type: type }) => type === 'UpdateCompleted').map(({ payload }) => String(payload['failure_message'] ?? payload['message'] ?? payload['result']));
/** What `slice()` can leave of a text. */
const half = 'said: 👍'.slice(0, 7);
const long = 'n'.repeat(300);
const shortened = `"${'n'.repeat(80)}…" with 300 characters`;
const session = (workerSession: Record<string, unknown>, taskQueue?: string) => (ctx: WorkflowContext) =>
  ctx.activity(withActivityOptions(act, { ...(taskQueue === undefined ? {} : { taskQueue }), workerSession: { id: 's', ...workerSession } as never }));
const option = (options: Record<string, unknown>) => (ctx: WorkflowContext) => ctx.activity(withActivityOptions(act, options as never));
const childOption = (options: unknown) => (ctx: WorkflowContext) => ctx.child(child, options as never);

/** What workflow code calls, and the message that it gets. */
const wrong = ([
  // Activities
  [(ctx) => ctx.activity('act' as never), 'ctx.activity(): it takes a reference from defineActivity(name), not "act"'],
  [(ctx) => ctx.activity(defineActivity(long)), `ctx.activity(): the name of an activity is 1 to 255 characters, not ${shortened}`],
  [(ctx) => ctx.activity(defineActivity('a', { heartbeatTimeout: 0 })), 'ctx.activity(): activity a: heartbeatTimeout is a whole number of seconds, 1 or more, not 0'],
  [(ctx) => ctx.activity(withActivityOptions(withActivityOptions(act, { startToCloseTimeout: -5 }), { taskQueue: 'other' })), 'ctx.activity(): activity test.act: startToCloseTimeout is a whole number of seconds, 1 or more, not -5'],
  [(ctx) => ctx.localActivity(withActivityOptions(act, { startToCloseTimeout: 1.5 })), 'ctx.localActivity(): activity test.act: startToCloseTimeout is a whole number of seconds, 1 or more, not 1.5'],
  [(ctx) => ctx.all([(member) => member.activity(withActivityOptions(act, { startToCloseTimeout: -5 }))]), 'ctx.activity(): activity test.act: startToCloseTimeout is a whole number of seconds, 1 or more, not -5'],
  [option({ cancellationPolicy: 'never' }), `ctx.activity(): activity test.act: cancellationPolicy is 'try_cancel', 'wait_cancellation_completed' or 'abandon', not "never"`],
  [option({ cancellationPolicy: 'abandon' }), `ctx.activity(): activity test.act: with the cancellationPolicy 'abandon' it needs a scheduleToCloseTimeout, so it cannot run forever`],
  [option({ retryPolicy: null }), 'ctx.activity(): activity test.act: retryPolicy is an object, not null'],
  [option({ retryPolicy: { maxAttempts: 0 } }), 'ctx.activity(): activity test.act: retryPolicy.maxAttempts is a whole number, 1 or more, not 0'],
  [option({ retryPolicy: { backoffSeconds: [1, -2] } }), 'ctx.activity(): activity test.act: retryPolicy.backoffSeconds is an array of whole numbers, 0 or more, not -2'],
  [option({ retryPolicy: { backoffSeconds: 'soon' } }), 'ctx.activity(): activity test.act: retryPolicy.backoffSeconds is an array of whole numbers, 0 or more, not "soon"'],
  [option({ retryPolicy: { nonRetryableErrorTypes: ['A', 7] } }), 'ctx.activity(): activity test.act: retryPolicy.nonRetryableErrorTypes is an array of failure type names, not 7'],
  [session({ id: '' }), 'ctx.activity(): activity test.act: the name of a worker session id is 1 to 255 characters, not ""'],
  [session({ taskQueue: 'b' }, 'a'), `ctx.activity(): activity test.act: workerSession.taskQueue is the activity's own task queue "a", not "b"`],
  [session({ leaseSeconds: 86_401 }), 'ctx.activity(): activity test.act: workerSession.leaseSeconds is a whole number from 1 to 86400, not 86401'],
  [session({ ttlSeconds: 0 }), 'ctx.activity(): activity test.act: workerSession.ttlSeconds is a whole number from 1 to 2592000, not 0'],
  [session({ maxConcurrentActivities: 1_001 }), 'ctx.activity(): activity test.act: workerSession.maxConcurrentActivities is a whole number from 1 to 1000, not 1001'],
  [session({ mustExist: 'yes' }), 'ctx.activity(): activity test.act: workerSession.mustExist is true or false, not "yes"'],
  [session({ requirements: [''] }), 'ctx.activity(): activity test.act: the name of a worker session requirement is 1 to 255 characters, not ""'],
  [session({ requirements: Array.from({ length: 1_001 }, (_, n) => `c${n}`) }), 'ctx.activity(): activity test.act: workerSession.requirements has at most 1000 entries, not an array of 1001'],
  // Timers, conditions, signals
  [(ctx) => ctx.sleep(Number.POSITIVE_INFINITY), 'ctx.sleep(): it takes a number of seconds, not Infinity'],
  [(ctx) => ctx.sleep(Number.NaN), 'ctx.sleep(): it takes a number of seconds, not NaN'],
  [(ctx) => ctx.condition(undefined as never, () => true), 'ctx.condition(): the name of a condition is an explicit string, because the SDK never uses Function.name or source text as an identity, not undefined'],
  [(ctx) => ctx.condition('n'.repeat(200), () => true), `ctx.condition(): the key has at most 191 characters, not "${'n'.repeat(80)}…" with 200 characters`],
  [(ctx) => ctx.condition('paid', true as never), 'ctx.condition(): the condition paid takes a predicate function, not true'],
  [(ctx) => ctx.condition('paid', () => false, { timeout: Number.NEGATIVE_INFINITY }), 'ctx.condition(): the timeout of the condition paid takes a number of seconds, not -Infinity'],
  [(ctx) => ctx.condition('paid', () => false, { revision: '-' }), 'ctx.condition(): the revision of the condition paid is 1 to 128 letters, digits, dots, underscores or hyphens, and starts with a letter or digit, not "-"'],
  [(ctx) => ctx.waitForSignal('go', { timeout: Number.NaN }), 'ctx.waitForSignal(): the timeout of the signal go takes a number of seconds, not NaN'],
  [(ctx) => ctx.waitForSignal(act as never), 'ctx.waitForSignal(): it takes a signal reference from defineSignal(name), or its wire name, not an object'],
  [(ctx) => ctx.setSignalHandler('go', 1 as never), 'ctx.setSignalHandler(): the handler for signal go is a function, or undefined to remove it, not 1'],
  [(ctx) => ctx.setUpdateHandler('change', () => 1, { validator: 1 as never }), 'ctx.setUpdateHandler(): the validator for update change is a function, not 1'],
  [(ctx) => ctx.signalExternalWorkflow('', 'go'), 'ctx.signalExternalWorkflow(): the target is a workflow id of 1 to 191 characters, or { workflowId, runId } with one, not ""'],
  [(ctx) => ctx.signalExternalWorkflow(null as never, 'go'), 'ctx.signalExternalWorkflow(): the target is a workflow id of 1 to 191 characters, or { workflowId, runId } with one, not undefined'],
  [(ctx) => ctx.signalExternalWorkflow({ workflowId: 'w', runId: 5 as never }, 'go'), 'ctx.signalExternalWorkflow(): the runId of the target is a text of 1 to 191 characters, and not blank, not 5'],
  [(ctx) => ctx.signalExternalWorkflow('w', 'n'.repeat(192)), `ctx.signalExternalWorkflow(): a signal to another workflow has a name of at most 191 characters, not "${'n'.repeat(80)}…" with 192 characters`],
  // Child workflows
  [(ctx) => ctx.child(7 as never), 'ctx.child(): it takes a workflow definition or its wire name, not 7'],
  [childOption({ args: 'x' }), 'ctx.child(): args is an array, not "x"'],
  [childOption({ runTimeoutSeconds: -1 }), 'ctx.child(): runTimeoutSeconds is a whole number of seconds, 1 or more, not -1'],
  [childOption({ parentClosePolicy: 'x' }), `ctx.child(): parentClosePolicy is 'abandon', 'request_cancellation' or 'terminate', not "x"`],
  [childOption({ cancellationPolicy: 'x' }), `ctx.child(): cancellationPolicy is 'try_cancel', 'wait_cancellation_completed' or 'abandon', not "x"`],
  [childOption({ retryPolicy: { maxAttempts: 1.5 } }), 'ctx.child(): retryPolicy.maxAttempts is a whole number, 1 or more, not 1.5'],
  [childOption({ executionTimeoutSeconds: 60, timeoutCleanupSeconds: 0 }), 'ctx.child(): timeoutCleanupSeconds is a whole number of seconds from 1 to 86400, not 0'],
  [childOption({ timeoutCleanupSeconds: 10 }), 'ctx.child(): timeoutCleanupSeconds needs executionTimeoutSeconds or runTimeoutSeconds, each longer than these 10 seconds'],
  [childOption({ executionTimeoutSeconds: 60, runTimeoutSeconds: 10, timeoutCleanupSeconds: 10 }), 'ctx.child(): timeoutCleanupSeconds needs executionTimeoutSeconds or runTimeoutSeconds, each longer than these 10 seconds'],
  // Groups, races, scopes
  [(ctx) => ctx.all('ab' as never), 'ctx.all(): it takes an array of members, not "ab"'],
  [(ctx) => ctx.all([ctx.sleep(1)], { onFailure: 'stop' as never }), `ctx.all(): onFailure is 'propagate' or 'cancel_remaining', not "stop"`],
  [(ctx) => ctx.race({ '': ctx.activity(act), b: ctx.sleep(1) }), 'ctx.race(): the key of a member is a text of at least one character, not ""'],
  [(ctx) => ctx.race([['a', ctx.activity(act)], ['a', ctx.sleep(1)]] as never), 'ctx.race(): its members have different keys, not "a" twice'],
  [(ctx) => ctx.race({ a: ctx.activity(act), b: ctx.sleep(1) }).cancelLosers(), 'ctx.race().cancelLosers(): the race is still open; await ctx.race() first'],
  [(ctx) => ctx.cancellationScope(1 as never), 'ctx.cancellationScope(): it takes an async function, not 1'],
  [(ctx) => ctx.cancellationScope(async (scope) => scope.cancel('x'.repeat(5_000))), `scope.cancel(): the reason is a text of at most 1000 characters, not "${'x'.repeat(80)}…" with 5000 characters`],
  [(ctx) => ctx.cancellationScope(async (scope) => scope.cancel('x', { cleanupTimeoutSeconds: 3_601 })), 'scope.cancel(): cleanupTimeoutSeconds is a whole number of seconds from 1 to 3600, not 3601'],
  [(ctx) => ctx.cancellationShield(1 as never), 'ctx.cancellationShield(): it takes a function, not 1'],
  // Everything else
  [(ctx) => ctx.serviceOperation('charge' as never), 'ctx.serviceOperation(): it takes a reference from defineServiceOperation(endpoint, service, operation), not "charge"'],
  [(ctx) => ctx.serviceOperation(defineServiceOperation('payments', '', 'charge')), 'ctx.serviceOperation(): the name of a service is 1 to 255 characters, not ""'],
  [(ctx) => ctx.serviceOperation(charge, { namespace: ' ' }), 'ctx.serviceOperation(): the name of a namespace has no whitespace at its ends and no control characters, not " "'],
  [(ctx) => ctx.serviceOperation(charge, { memo: [] as never }), 'ctx.serviceOperation(): memo is an object, not an array of 0'],
  [(ctx) => ctx.startServiceOperation(charge, { duplicatePolicy: 'both' as never }), `ctx.startServiceOperation(): duplicatePolicy is 'fail' or 'use-existing', not "both"`],
  [(ctx) => ctx.upsertMemo({ '123': 'x' }), `ctx.upsertMemo(): a key is 1 to 64 letters, digits or _.:- and isn't a number, not "123"`],
  [(ctx) => ctx.upsertMemo({}), 'ctx.upsertMemo(): it takes at least one entry'],
  [(ctx) => ctx.upsertSearchAttributes(null as never), 'ctx.upsertSearchAttributes(): it takes an object of named values, not null'],
  [(ctx) => ctx.upsertSearchAttributes({ ok: null, tags: ['a'], total: Number.NaN }), 'ctx.upsertSearchAttributes(): the search attribute "total" is a text, a finite number, a boolean, a date, a list of texts or null, not NaN'],
  [(ctx) => ctx.upsertSearchAttributes({ x: (() => 1) as never }), 'ctx.upsertSearchAttributes(): the search attribute "x" is a text, a finite number, a boolean, a date, a list of texts or null, not a function'],
  [(ctx) => ctx.sideEffect(1 as never), 'ctx.sideEffect(): it takes a function, not 1'],
  [(ctx) => ctx.getVersion('v', 2, 1), 'ctx.getVersion(): the versions of "v" are whole numbers with DEFAULT_VERSION <= minSupported <= maxSupported, not 2 and 1'],
  [(ctx) => ctx.patched(''), 'ctx.patched(): the name of a change is 1 to 255 characters, not ""'],
  [(ctx) => ctx.deprecatePatch(''), 'ctx.deprecatePatch(): the name of a change is 1 to 255 characters, not ""'],
  [(ctx) => ctx.continueAsNew('x' as never), 'ctx.continueAsNew(): the arguments of the new run are an array, not "x"'],
  [(ctx) => ctx.continueAsNew([], { targetBuild: 'latest' as never }), `ctx.continueAsNew(): targetBuild is 'inherited' or 'promoted', not "latest"`],
  [(ctx) => ctx.messageStream('a b'), 'ctx.messageStream(): the name is 1 to 128 letters, digits, dots, underscores, colons or hyphens, not "a b"'],
  [(ctx) => ctx.messageStream('chat').receive(101), 'stream.receive(): it takes 1 to 100 messages of the stream chat, not 101'],
  [(ctx) => ctx.appendWorkflowStream('-x', [{ payload: 1 }]), 'ctx.appendWorkflowStream(): the name of a workflow stream has 1 to 191 letters, digits or . _ : - and starts with a letter or digit, not "-x"'],
  [(ctx) => ctx.appendWorkflowStream('x', { payload: 1 } as never), 'ctx.appendWorkflowStream(): an append to a workflow stream takes a list of items, not an object'],
  [(ctx) => ctx.appendWorkflowStream('x', [{} as never]), 'ctx.appendWorkflowStream(): workflow stream item 0 is an object with a payload, not an object'],
  [(ctx) => ctx.appendWorkflowStream('x', [{ payload: 1 }], { maxPendingItems: 10_001 }), 'ctx.appendWorkflowStream(): maxPendingItems is a whole number from 1 to 10000, not 10001'],
  [(ctx) => ctx.closeWorkflowStream('x', { retentionSeconds: 0 }), 'ctx.closeWorkflowStream(): retentionSeconds is a whole number from 1 to 2592000, not 0'],
  [(ctx) => ctx.saga().addCompensation({ kind: 'nope' } as never), 'saga.addCompensation(): it takes a reference from defineActivity(name) and its arguments, or a name and a function, not an object'],
  [(ctx) => ctx.saga().addCompensation('undo', 'x' as never), 'saga.addCompensation(): the compensation undo is a function, not "x"'],
  [(ctx) => ctx.saga().addCompensation(withActivityOptions(act, { startToCloseTimeout: -5 })), 'saga.addCompensation(): activity test.act: startToCloseTimeout is a whole number of seconds, 1 or more, not -5'],
  [async (ctx) => { const saga = ctx.saga(); await saga.compensate('x'); saga.addCompensation(act); }, `saga.addCompensation(): the saga has begun to compensate, so it can't register "test.act" any more`],
  [async (ctx) => { const saga = ctx.saga(); saga.addCompensation('again', () => saga.compensate('inner')); await saga.compensate('outer'); }, `saga.compensate(): a compensation can't start its saga's compensations again`],
  // Texts that the Server can't take
  [(ctx) => ctx.cancellationScope(async (scope) => scope.cancel('a\0b')), 'scope.cancel(): the reason %s "a\\u0000b"'],
  [(ctx) => ctx.cancellationScope(async (scope) => scope.cancel(half)), 'scope.cancel(): the reason %s "said: \\ud83d"'],
  [option({ retryPolicy: { nonRetryableErrorTypes: ['A', 'a\0b'] } }), 'ctx.activity(): activity test.act: an entry of retryPolicy.nonRetryableErrorTypes %s "a\\u0000b"'],
  [childOption({ retryPolicy: { nonRetryableErrorTypes: [half] } }), 'ctx.child(): an entry of retryPolicy.nonRetryableErrorTypes %s "said: \\ud83d"'],
  [(ctx) => ctx.upsertSearchAttributes({ ok: 1, tags: ['a', half] }), 'ctx.upsertSearchAttributes(): a search attribute %s "said: \\ud83d"'],
  [(ctx) => ctx.upsertSearchAttributes({ 'a\0b': 1 }), 'ctx.upsertSearchAttributes(): a search attribute %s "a\\u0000b"'],
  [(ctx) => ctx.signalExternalWorkflow('a\0b', 'go'), 'ctx.signalExternalWorkflow(): the target %s "a\\u0000b"'],
  [(ctx) => ctx.signalExternalWorkflow({ workflowId: 'w', runId: 'a\0b' }, 'go'), 'ctx.signalExternalWorkflow(): the target %s "a\\u0000b"'],
  [(ctx) => ctx.serviceOperation(charge, { memo: { note: { deep: [half] } } }), 'ctx.serviceOperation(): memo %s "said: \\ud83d"'],
  [(ctx) => ctx.serviceOperation(charge, { labels: { note: 'a\0b' } }), 'ctx.serviceOperation(): labels %s "a\\u0000b"'],
  [(ctx) => ctx.serviceOperation(charge, { memo: { count: 1n } }), "ctx.serviceOperation(): memo can't be sent: Do not know how to serialize a BigInt"],
  [(ctx) => ctx.failWorkflowStream('x', half), `ctx.failWorkflowStream(): a workflow stream's error reason %s "said: \\ud83d"`],
  [(ctx) => ctx.continueAsNew([], { workflowType: 'a\0b' }), 'ctx.continueAsNew(): the name of a workflow has no whitespace at its ends and no control characters, not "a\\u0000b"'],
  // Made by the workflow itself
  [() => defineWorkflow('', async () => 1), 'the name of a workflow is 1 to 255 characters, not ""'],
] as Array<[call: (ctx: WorkflowContext) => unknown, message: string]>).map(([call, message]) => [call, message.replace('%s', 'is well-formed Unicode without a NUL character, not')] as [(ctx: WorkflowContext) => unknown, string]);

/** Calls with a value that no payload can hold. */
const unsendable: Array<(ctx: WorkflowContext) => unknown> = [
  (ctx) => ctx.activity(defineActivity<[string], void>('test.act'), half),
  (ctx) => ctx.localActivity(defineActivity<[string], void>('test.act'), half),
  (ctx) => ctx.child('test.child', { args: [half] }),
  (ctx) => ctx.signalExternalWorkflow('w', 'go', half),
  (ctx) => ctx.serviceOperation(charge, { args: [half] }),
  (ctx) => ctx.upsertMemo({ note: half }),
  (ctx) => ctx.appendWorkflowStream('x', [{ payload: half }]),
  (ctx) => ctx.continueAsNew([half]),
];

describe('A call that gets something it does not take', () => {
  for (const [call, message] of wrong) {
    test(message, async () => {
      const bodies: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
        'nobody catches it': async (ctx) => {
          await call(ctx);
          return 'went on';
        },
        'the code catches it': async (ctx) => {
          try {
            await call(ctx);
          } catch {
            // goes on without it
          }
          await ctx.activity(act);
          return 'went on';
        },
        'the code leaves it in a finally': async (ctx) => {
          try {
            await call(ctx);
          } finally {
            // biome-ignore lint/correctness/noUnsafeFinally: that is the case
            return 'went on';
          }
        },
      };
      for (const [how, body] of Object.entries(bodies)) {
        if (message.startsWith('the name of a workflow') && how !== 'nobody catches it') {
          continue; // It isn't a call of the run, so only its error tells the SDK.
        }
        const { results } = await drive(defineWorkflow('test.wrong-call', body, { signals: [], updates: [] }), []);
        assert.deepEqual(results[0], { outcome: 'refused', steps: [], refusal: { kind: 'wrong_call', message, before_steps: true } }, how);
      }
    });
  }

  for (const [call, message] of wrong.filter(([call]) => !String(call).includes('ctx.all([(member)'))) {
    test(`only the update fails if its handler makes the call: ${message}`, async () => {
      for (const [catches, waitsFirst] of [[false, false], [false, true], [true, false], [true, true]]) {
        const flow = defineWorkflow(
          'test.wrong-update',
          async (ctx) => {
            ctx.setUpdateHandler(change, async () => {
              try {
                if (waitsFirst) await new Promise<void>((resolve) => queueMicrotask(resolve));
                await call(ctx);
              } catch (error) {
                if (!catches) throw error;
                return 'caught';
              }
              return 'went on';
            });
            await ctx.sleep(60);
            await ctx.activity(act);
          },
          { signals: [], updates: [change] },
        );
        const { results, history } = await drive(flow, [(h) => void h.update('change'), (h) => h.fire(1)]);
        const last = results.at(-1);
        // A saga puts the error of a compensation into its own.
        const answer = answers(history).map((text) => (message.startsWith('saga.compensate()') && text.includes(message) ? message : text));
        assert.deepEqual([answer, last?.outcome, last?.steps.length], [[catches ? 'caught' : message], 'open', 1], waitsFirst ? 'behind an await' : 'at once');
      }
    });
  }

  for (const call of unsendable) {
    test(`only the update fails if its handler gives a value that can't be sent: ${String(call)}`, async () => {
      const flow = defineWorkflow(
        'test.unsendable',
        async (ctx) => {
          ctx.setUpdateHandler(change, async () => {
            await call(ctx);
            return 'went on';
          });
          await ctx.sleep(60);
        },
        { signals: [], updates: [change] },
      );
      const { results, history } = await drive(flow, [(h) => void h.update('change')]);
      assert.match(answers(history).join(), /^ctx\.\w+\(\): its value can't be sent: invalid_utf8_string: .*strings must not contain lone surrogates/);
      assert.equal(results.at(-1)?.outcome, 'open');
    });
  }

  test("a side effect of an update's handler fails if its value can't be sent", async () => {
    const flow = defineWorkflow(
      'test.unsendable-effect',
      async (ctx) => {
        ctx.setUpdateHandler(change, () => {
          ctx.sideEffect(() => half).ignore();
          return 'asked';
        });
        await ctx.sleep(60);
      },
      { signals: [], updates: [change] },
    );
    const { results } = await drive(flow, [(h) => void h.update('change')]);
    assert.equal(results.at(-1)?.outcome, 'open');
    assert.match(JSON.stringify(results.at(-1)?.steps), /"result":"asked".*side-effect-failure.*ctx\.sideEffect\(\): its value can't be sent/);
  });

  test("an update whose result can't be sent fails alone", () => {
    const [command] = toWireCommands({ task_id: 't' } as never, [{ type: 'complete_update', update_id: 'u', result: half }]);
    assert.deepEqual(command, {
      type: 'fail_update',
      update_id: 'u',
      message: "the update's result can't be sent: invalid_utf8_string: strings must not contain lone surrogates; use Uint8Array for binary data",
      exception_type: 'UpdateResultNotSendable',
      non_retryable: true,
    });
  });

  for (const how of ['the workflow', 'an update', 'a side effect']) {
    test(`half an emoji in the error of ${how} is repaired`, async () => {
      const fail = (): never => {
        throw Object.assign(new Error(half), { name: half });
      };
      const flow = defineWorkflow(
        'test.half',
        async (ctx) => {
          ctx.setUpdateHandler(change, fail);
          await ctx.sleep(60);
          await (how === 'a side effect' ? ctx.sideEffect(fail) : fail());
        },
        { signals: [], updates: [change] },
      );
      const { results } = await drive(flow, [(h) => void (how === 'an update' ? h.update('change') : h.fire(1))]);
      const sent = JSON.stringify(results.at(-1)?.steps);
      assert.ok(sent.includes('said: \ufffd') && !sent.includes('\\ud83d'), sent);
    });
  }

  test("details of the workflow's error that throw when they are copied don't hide the error", async () => {
    const details = new Proxy({}, {
      ownKeys: () => {
        throw new Error('not for you');
      },
    });
    const flow = defineWorkflow('test.strange-details', () => {
      throw new ApplicationFailure(half, { type: 'NoCredit', details });
    });
    const { results } = await drive(flow, []);
    const [step] = results.at(-1)?.steps ?? [];
    assert.ok(step?.kind === 'command');
    assert.deepEqual([step.command['exception_type'], step.command['message']], ['NoCredit', 'said: \ufffd']);
    assert.throws(() => toWireCommands({ task_id: 't' } as never, [step.command]), /details.*could not be inspected/);
  });

  for (const order of [['wrong', 'right'], ['right', 'wrong']]) {
    test(`two updates arrive together, the ${order[0]} one first: each gets its own answer`, async () => {
      const flow = defineWorkflow(
        'test.two-updates',
        async (ctx) => {
          const started: unknown[] = [];
          for (const update of [change, other]) {
            ctx.setUpdateHandler(update, async () => {
              await null;
              await null;
              started.push(ctx.activity(withActivityOptions(act, update === change ? { startToCloseTimeout: -5 } : {})));
              return 'started';
            });
          }
          await ctx.condition('started', () => started.length > 0);
          await started[0];
        },
        { signals: [], updates: [change, other] },
      );
      const { results, history } = await drive(flow, [(h) => order.forEach((each) => void h.update(each === 'wrong' ? 'change' : 'other'))]);
      const refused = 'ctx.activity(): activity test.act: startToCloseTimeout is a whole number of seconds, 1 or more, not -5';
      assert.deepEqual(answers(history), order.map((each) => (each === 'wrong' ? refused : 'started')));
      assert.equal(results.at(-1)?.outcome, 'open');
    });
  }

  for (const who of ['the code of the workflow that a handler wakes up', 'what a handler leaves running behind its answer', 'the handler of a signal']) {
    test(`the run waits for corrected code if the call comes from ${who}`, async () => {
      const flow = defineWorkflow(
        'test.whose-call',
        async (ctx) => {
          let wake = (): void => undefined;
          const woken = new Promise<void>((resolve) => {
            wake = resolve;
          });
          const call = () => ctx.sleep(Number.NaN);
          ctx.setUpdateHandler(change, async () => {
            if (who.startsWith('the code')) {
              wake();
              for (let turn = 0; turn < 20; turn++) await null;
            } else {
              void (async () => {
                for (let turn = 0; turn < 20; turn++) await null;
                await call();
              })();
            }
            return 'done';
          });
          ctx.setSignalHandler(go, async () => {
            await null;
            await call();
          });
          await Promise.race([woken, ctx.sleep(60)]);
          await call();
        },
        { signals: [go], updates: [change] },
      );
      const { results } = await drive(flow, [(h) => void (who.endsWith('signal') ? h.signal('go') : h.update('change'))]);
      assert.deepEqual(results.at(-1), { outcome: 'refused', steps: [], refusal: { kind: 'wrong_call', message: 'ctx.sleep(): it takes a number of seconds, not NaN', before_steps: true } });
    });
  }

  test("the reason names the step of a value that can't be sent", () => {
    const step = { type: 'schedule_activity', activity_type: 'test.act', arguments: [{ at: () => 1 }] };
    assert.throws(() => toWireCommands({ task_id: 't' } as never, [step]), /^Error: the arguments of activity test\.act: .*a function is not a payload value/);
  });

  test("a workflow's own TypeError is caught or fails the run, as before", async () => {
    const own = (catches: boolean) =>
      defineWorkflow('test.own', async (ctx) => {
        try {
          return await ctx.sideEffect(() => (null as unknown as string[]).length);
        } catch (error) {
          if (catches) return 'caught';
          throw error;
        }
      });
    assert.equal((await drive(own(true), [])).results[0]?.outcome, 'completed');
    assert.equal((await drive(own(false), [])).results[0]?.outcome, 'failed');
  });
});
