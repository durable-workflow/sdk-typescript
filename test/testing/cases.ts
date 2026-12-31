// The workflows both the test environment and a real Server run, so that the
// two can be compared: each case has its workflows, its activities and what a
// client does with the run.

import {
  type ActivityImplementation,
  ApplicationFailure,
  defineActivity,
  defineQuery,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  implementActivity,
  type WorkflowContext,
  type WorkflowDefinition,
  type ScopeContext,
} from '../../src/index.ts';
import { WorkflowTestEnvironment } from '../../src/testing/index.ts';

/** What the test environment's handle and the client's handle have in common. */
export interface CaseHandle {
  result(): Promise<unknown>;
  signal(name: string, ...args: unknown[]): Promise<unknown>;
  query(name: string, ...args: unknown[]): Promise<unknown>;
  update(name: string, args: unknown[]): Promise<unknown>;
  cancel(reason?: string): Promise<unknown>;
  terminate(reason?: string): Promise<unknown>;
}

export interface Case {
  name: string;
  workflow: WorkflowDefinition<readonly never[], unknown>;
  args?: unknown[];
  children?: WorkflowDefinition<readonly never[], unknown>[];
  /** Whether the first child's end and history are compared too. */
  watch?: 'child';
  /** Acts on the run after it has started, once `reached(event)` holds. */
  act?: (handle: CaseHandle, reached: (eventType: string, count?: number) => Promise<void>) => Promise<unknown>;
}

const greet = defineActivity<[string], string>('env.greet');
const flaky = defineActivity<[number], string>('env.flaky');
const reject = defineActivity<[string], string>('env.reject');
const local = defineActivity<[number], number>('env.local');
const slow = defineActivity<[], string>('env.slow', { heartbeatTimeout: 30 });
/** Runs on when the workflow is cancelled, and ends while the cleanup waits. */
const outlasting = defineActivity<[], string>('env.outlasting', { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 });
const flakyWith = (maxAttempts: number, backoff: number) => defineActivity<[number], string>('env.flaky', { retryPolicy: { maxAttempts, backoffSeconds: [backoff] } });

export const activities: ActivityImplementation<readonly never[], unknown>[] = [
  implementActivity(greet, (_ctx, name) => `hello ${name}`),
  implementActivity(flaky, (ctx, good) => {
    if (ctx.info.attemptNumber < good) {
      throw new ApplicationFailure(`attempt ${ctx.info.attemptNumber}`, { type: 'Flaky' });
    }
    return `attempt ${ctx.info.attemptNumber}`;
  }),
  implementActivity(reject, (_ctx, why) => {
    throw ApplicationFailure.nonRetryable(why, 'Rejected', { why });
  }),
  implementActivity(local, (_ctx, value) => value * 2),
  implementActivity(outlasting, () => new Promise<string>((resolve) => { setTimeout(() => resolve('done'), 1_000); })),
  implementActivity(slow, (ctx) => new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => resolve('slow'), 20_000);
    ctx.signal.addEventListener('abort', () => {
      clearTimeout(timer);
      reject(ctx.signal.reason as Error);
    });
    const beat = setInterval(() => void ctx.heartbeat().catch(() => undefined), 200);
    ctx.signal.addEventListener('abort', () => clearInterval(beat));
  })),
] as unknown as ActivityImplementation<readonly never[], unknown>[];

const describe = (error: unknown): unknown => {
  const { name, message } = error as Error;
  const rest = error as { failureType?: unknown; nonRetryable?: unknown; closedReason?: unknown; details?: unknown; timeoutKind?: unknown; scopeId?: unknown; reason?: unknown };
  return {
    name,
    message,
    ...Object.fromEntries((['failureType', 'nonRetryable', 'closedReason', 'details', 'timeoutKind', 'reason'] as const).filter((key) => rest[key] !== undefined).map((key) => [key, rest[key]])),
    ...(rest.scopeId === undefined ? {} : { scope: rest.scopeId === 'root' ? 'root' : 'scope' }),
  };
};

const attempt = async (call: () => PromiseLike<unknown>): Promise<unknown> => {
  try {
    return { value: (await call()) ?? null };
  } catch (error) {
    return { error: describe(error) };
  }
};

const add = defineSignal<[number]>('add');
const go = defineSignal<[]>('go');
const total = defineQuery<[], number>('total');
const raise = defineUpdate<[number], number>('raise');
const strict = defineUpdate<[number], number>('strict');

const child = defineWorkflow<[string], string>('env.child', async (ctx, name) => {
  await ctx.sleep(1);
  if (name === 'bad') {
    throw new ApplicationFailure('the child is bad', { type: 'BadChild' });
  }
  return `child ${name}`;
});

const waitingChild = defineWorkflow('env.waiting-child', async (ctx) => {
  await ctx.waitForSignal(add);
  return 'signalled';
}, { signals: [add] });

export const cases: Case[] = [
  {
    name: 'an activity, a side effect, a version and a timer',
    workflow: defineWorkflow('env.steps', async (ctx) => {
      const greeting = await ctx.activity(greet, 'ada');
      const drawn = await ctx.sideEffect(() => 7);
      const version = await ctx.getVersion('change', 1, 3);
      await ctx.sleep(1);
      return [greeting, drawn, version];
    }),
  },
  {
    name: 'an activity is retried by its policy',
    workflow: defineWorkflow('env.retried', async (ctx) => ctx.activity(flakyWith(3, 1), 3)),
  },
  {
    name: 'an activity fails after its last attempt',
    workflow: defineWorkflow('env.exhausted', async (ctx) => attempt(() => ctx.activity(flakyWith(2, 0), 5))),
  },
  {
    name: 'an activity without a policy is tried until it succeeds',
    workflow: defineWorkflow('env.unlimited', async (ctx) => ctx.activity(defineActivity<[number], string>('env.flaky', { retryPolicy: {} }), 3)),
  },
  {
    name: 'history takes the first ten attempts of an activity and the last',
    workflow: defineWorkflow('env.many', async (ctx) => ctx.activity(defineActivity<[number], string>('env.flaky', { retryPolicy: { backoffSeconds: [] } }), 14)),
  },
  {
    name: 'an activity with one attempt fails, and its failure ends the run',
    workflow: defineWorkflow('env.fails', async (ctx) => ctx.activity(flakyWith(1, 0), 2)),
  },
  {
    name: 'a failure that must not be retried keeps its details',
    workflow: defineWorkflow('env.rejected', async (ctx) => attempt(() => ctx.activity(defineActivity<[string], string>('env.reject', { retryPolicy: { maxAttempts: 5 } }), 'no stock'))),
  },
  {
    name: 'an activity passes its start-to-close timeout',
    workflow: defineWorkflow('env.timed-out', async (ctx) => attempt(() => ctx.activity(defineActivity<[], string>('env.slow', { startToCloseTimeout: 1, retryPolicy: { maxAttempts: 1 } })))),
  },
  {
    name: 'local activities',
    workflow: defineWorkflow('env.local-steps', async (ctx) => {
      const first = await ctx.localActivity(local, 21);
      const second = await attempt(() => ctx.localActivity(reject, 'locally'));
      const third = await ctx.localActivity(flakyWith(2, 0), 2);
      return [first, second, third];
    }),
  },
  {
    name: 'a group of three',
    workflow: defineWorkflow('env.group', async (ctx) => {
      const [a, b] = await ctx.all([ctx.activity(greet, 'a'), ctx.activity(greet, 'b'), ctx.sleep(1)]);
      return [a, b];
    }),
  },
  {
    name: 'a group fails with its first failure',
    workflow: defineWorkflow('env.group-fails', async (ctx) => attempt(() => ctx.all([ctx.activity(reject, 'first'), ctx.sleep(2)]))),
  },
  {
    name: 'a failing group cancels the rest',
    workflow: defineWorkflow('env.group-cancels', async (ctx) => attempt(() => ctx.all([ctx.activity(reject, 'first'), ctx.sleep(600)], { onFailure: 'cancel_remaining' }))),
  },
  {
    name: 'every member of a group settles',
    workflow: defineWorkflow('env.group-settles', async (ctx) => {
      const settled = await ctx.allSettled([ctx.activity(greet, 'a'), ctx.activity(reject, 'b')]);
      return settled.map((entry) => (entry.status === 'fulfilled' ? entry.value : describe(entry.reason)));
    }),
  },
  {
    name: 'a race of an activity and a timer',
    workflow: defineWorkflow('env.race', async (ctx) => {
      const race = ctx.race({ work: ctx.activity(greet, 'fast'), limit: ctx.sleep(600) });
      const winner = await race;
      await race.cancelLosers();
      return { key: winner.key, value: winner.value ?? null };
    }),
  },
  {
    name: 'a timer wins against an activity',
    workflow: defineWorkflow('env.race-lost', async (ctx) => {
      const race = ctx.race({ work: ctx.activity(slow), limit: ctx.sleep(1) });
      const winner = await race;
      await race.cancelLosers();
      return { key: winner.key, value: winner.value ?? null };
    }),
  },
  {
    name: 'signals, a query and a condition',
    workflow: defineWorkflow('env.messages', async (ctx) => {
      let sum = 0;
      ctx.setSignalHandler(add, (value) => { sum += value; });
      ctx.setQueryHandler(total, () => sum);
      await ctx.condition('enough', () => sum >= 5);
      return sum;
    }, { signals: [add], queries: [total] }),
    act: async (handle, reached) => {
      await reached('ConditionWaitOpened');
      await handle.signal('add', 2);
      await reached('SignalApplied');
      const between = await handle.query('total');
      await handle.signal('add', 3);
      return between;
    },
  },
  {
    name: 'a signal wait takes a signal, and another times out',
    workflow: defineWorkflow('env.signal-wait', async (ctx) => {
      const [value] = await ctx.waitForSignal(add);
      const second = await ctx.waitForSignal(add, { timeout: 1 });
      return [value, second];
    }, { signals: [add] }),
    act: async (handle, reached) => {
      await reached('SignalWaitOpened');
      await handle.signal('add', 9);
    },
  },
  {
    name: 'a condition times out',
    workflow: defineWorkflow('env.condition-timeout', async (ctx) => ctx.condition('never', () => false, { timeout: 1 })),
  },
  {
    name: 'updates change the state, and a validator rejects one',
    workflow: defineWorkflow('env.updates', async (ctx) => {
      let sum = 0;
      ctx.setUpdateHandler(raise, (by) => {
        if (by > 100) {
          throw new ApplicationFailure('too much', { type: 'TooMuch' });
        }
        sum += by;
        return sum;
      });
      ctx.setUpdateHandler(strict, (by) => { sum += by; return sum; }, { validator: (by) => { if (by < 0) { throw new Error('not negative'); } } });
      await ctx.condition('enough', () => sum >= 10);
      return sum;
    }, { updates: [raise, strict], updateValidators: [strict] }),
    act: async (handle, reached) => {
      await reached('ConditionWaitOpened');
      return [
        await attempt(() => handle.update('raise', [4])),
        await attempt(() => handle.update('raise', [101])),
        await attempt(() => handle.update('strict', [-1])),
        await attempt(() => handle.update('strict', [6])),
      ].map((entry) => (entry as { error?: { name: string } }).error?.name ?? entry);
    },
  },
  {
    name: 'child workflows: a result and a failure',
    children: [child],
    workflow: defineWorkflow('env.parent', async (ctx) => [await ctx.child(child, { args: ['good'] }), await attempt(() => ctx.child(child, { args: ['bad'] }))]),
  },
  {
    name: 'the workflow continues as new',
    workflow: defineWorkflow('env.continues', async (ctx, left: number): Promise<string> => {
      await ctx.activity(greet, String(left));
      return left === 0 ? 'done' : ctx.continueAsNew([left - 1]);
    }),
    args: [2],
  },
  {
    name: 'the run is cancelled at a timer',
    workflow: defineWorkflow('env.cancelled', async (ctx) => {
      await ctx.sleep(600);
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('changed my mind');
    },
  },
  {
    name: 'a cancelled run ends when its cleanup continues as new',
    workflow: defineWorkflow('env.cancelled-again', async (ctx) => {
      try {
        await ctx.sleep(600);
      } catch {
        await ctx.activity(greet, 'undone');
        return ctx.continueAsNew([]);
      }
      return 'finished';
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('changed my mind');
    },
  },
  {
    name: 'a saga undoes its steps when the run is cancelled',
    workflow: defineWorkflow('env.saga', async (ctx) => {
      const saga = ctx.saga();
      try {
        await ctx.activity(greet, 'booked');
        saga.addCompensation(greet, 'undone');
        await ctx.sleep(600);
      } catch (error) {
        await saga.compensate(error);
        throw error;
      }
      return 'finished';
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('changed my mind');
    },
  },
  {
    name: 'the run is cancelled while an activity runs, and goes on',
    workflow: defineWorkflow('env.cancelled-activity', async (ctx) => [await attempt(() => ctx.activity(slow)), await ctx.activity(greet, 'after')]),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'a scope is cancelled by its own code',
    workflow: defineWorkflow('env.scope', async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => {
        await scope.activity(greet, 'inside');
        scope.cancel('enough');
        await scope.sleep(600);
      }));
      return [inScope, await ctx.activity(greet, 'after')];
    }),
  },
  ...(['returns', 'fails', 'returns behind a timer'] as const).map((how): Case => ({
    name: `a scope with a child is cancelled, and the workflow ${how}`,
    children: [waitingChild],
    watch: 'child',
    workflow: defineWorkflow(`env.scope-and-${how.replaceAll(' ', '-')}`, async (ctx) => {
      const { scope } = await ctx.cancellationScope(async (scope) => {
        scope.child(waitingChild).ignore();
        return { scope };
      });
      await ctx.sleep(1);
      scope.cancel('enough');
      if (how === 'returns behind a timer') {
        await ctx.sleep(1);
      }
      if (how === 'fails') {
        throw new ApplicationFailure('no more', { type: 'Over' });
      }
      return how;
    }),
  })),
  {
    name: 'the run is cancelled while it waits in a scope',
    workflow: defineWorkflow('env.run-in-scope', async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => { await scope.sleep(600); }));
      const outside = await attempt(() => ctx.sleep(1));
      return [inScope, outside, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while a child runs that has to be cancelled too',
    children: [waitingChild],
    workflow: defineWorkflow('env.cancelled-child', async (ctx) => attempt(() => ctx.child(waitingChild, { cancellationPolicy: 'wait_cancellation_completed' }))),
    act: async (handle, reached) => {
      await reached('ChildRunStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while a child runs that is abandoned',
    children: [waitingChild],
    workflow: defineWorkflow('env.abandoned-child', async (ctx) => attempt(() => ctx.child(waitingChild, { cancellationPolicy: 'abandon' }))),
    act: async (handle, reached) => {
      await reached('ChildRunStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is terminated',
    workflow: defineWorkflow('env.terminated', async (ctx) => ctx.sleep(600)),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.terminate('enough');
    },
  },
  {
    name: 'a signal to a workflow that does not exist',
    workflow: defineWorkflow('env.external', async (ctx) => {
      const { delivered, outcome, reason } = await ctx.signalExternalWorkflow('env-nobody', add, 1);
      return { delivered, outcome, reason };
    }),
  },
];

const addTwice = defineWorkflow('env.child-continues', async (ctx, left: number): Promise<string> => (left === 0 ? 'the last run' : ctx.continueAsNew([left - 1])));

const failingChild = defineWorkflow('env.child-fails', async (): Promise<string> => {
  throw new ApplicationFailure('not today', { type: 'NotToday' });
});

cases.push(
  {
    name: 'a child continues as new',
    children: [addTwice as unknown as Case['workflow']],
    workflow: defineWorkflow('env.parent-of-continuing', async (ctx) => ctx.child(addTwice, { args: [1] })),
  },
  {
    name: 'a child is retried by its policy',
    children: [failingChild],
    workflow: defineWorkflow('env.parent-of-retried', async (ctx) => attempt(() => ctx.child(failingChild, { retryPolicy: { maxAttempts: 2, backoffSeconds: [1] } }))),
  },
  {
    name: 'a compensation fails after the run was cancelled',
    workflow: defineWorkflow('env.saga-fails', async (ctx) => {
      const saga = ctx.saga();
      try {
        saga.addCompensation(greet, 'undone');
        saga.addCompensation(reject, 'cannot undo');
        await ctx.sleep(600);
      } catch (error) {
        await saga.compensate(error);
        throw error;
      }
      return 'finished';
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('changed my mind');
    },
  },
  {
    name: 'the run is cancelled while it waits in a scope inside a scope',
    workflow: defineWorkflow('env.run-in-nested-scope', async (ctx) => {
      const inScopes = await attempt(() => ctx.cancellationScope((outer) => outer.cancellationScope(async (inner) => { await inner.sleep(600); })));
      return [inScopes, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('stop');
    },
  },
  ...(['request_cancellation', 'terminate'] as const).map((parentClosePolicy): Case => ({
    name: `a parent closes with the policy ${parentClosePolicy}`,
    children: [waitingChild],
    watch: 'child',
    workflow: defineWorkflow(`env.parent-closes-${parentClosePolicy}`, async (ctx) => {
      const race = ctx.race({ child: ctx.child(waitingChild, { parentClosePolicy }), limit: ctx.sleep(2) });
      return (await race).key;
    }),
  })),
);

cases.push(
  {
    name: 'the run is cancelled while a scope waits for a signal',
    workflow: defineWorkflow('env.signal-in-scope', async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => { await scope.waitForSignal(add, { timeout: 600 }); }));
      return [inScope, await ctx.activity(greet, 'after')];
    }, { signals: [add] }),
    act: async (handle, reached) => {
      await reached('SignalWaitOpened');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while a scope waits for a condition',
    workflow: defineWorkflow('env.condition-in-scope', async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => { await scope.condition('never', () => false, { timeout: 600 }); }));
      return [inScope, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ConditionWaitOpened');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while an activity and a child run in a scope',
    children: [waitingChild],
    workflow: defineWorkflow('env.activity-in-scope', async (ctx) => {
      return await attempt(() => ctx.cancellationScope(async (scope) => {
        scope.child(waitingChild, { cancellationPolicy: 'wait_cancellation_completed' }).ignore();
        await scope.activity(slow);
      }));
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while an activity runs that has to stop first',
    workflow: defineWorkflow('env.waits-for-activity', async (ctx) => {
      const waiting = defineActivity<[], string>('env.slow', { heartbeatTimeout: 30, cancellationPolicy: 'wait_cancellation_completed' });
      return [await attempt(() => ctx.activity(waiting)), await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'a scope with an abandoned child and a step nobody waits for is cancelled',
    children: [waitingChild],
    workflow: defineWorkflow('env.scope-with-rest', async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => {
        void scope.activity(slow).ignore();
        void scope.child(waitingChild, { cancellationPolicy: 'abandon' }).ignore();
        await scope.sleep(1);
        scope.cancel('enough');
        await scope.sleep(600);
      }));
      return [inScope, await ctx.activity(greet, 'after')];
    }),
  },
  ...(['the workflow', 'a signal']).map((by): Case => ({
    name: `a scope is cancelled by ${by} while its steps run and the workflow waits outside of it`,
    children: [waitingChild],
    workflow: defineWorkflow('env.steps-left', async (ctx) => {
      let scope: ScopeContext | undefined;
      ctx.setSignalHandler(go, () => scope?.cancel('enough'));
      await ctx.cancellationScope(async (inner) => {
        scope = inner;
        void inner.activity(slow).ignore();
        void inner.child(waitingChild).ignore();
        await ctx.sleep(3);
        if (by === 'the workflow') {
          inner.cancel('enough');
        }
      });
      await ctx.sleep(3);
      return await ctx.activity(greet, 'after');
    }, { signals: [go] }),
    ...(by === 'a signal' ? { act: async (handle, reached) => {
      await reached('ChildRunStarted');
      await reached('ActivityStarted');
      await handle.signal('go');
    } } : {}),
  })),
  ...(['run', 'scope']).map((whom): Case => ({
    name: `the ${whom} is cancelled at an allSettled in which an activity has failed`,
    workflow: defineWorkflow('env.after-failure', async (ctx) => {
      let scope: ScopeContext | undefined;
      ctx.setSignalHandler(go, () => scope?.cancel('enough'));
      const work = (inner: WorkflowContext | ScopeContext) => inner.allSettled([inner.activity(reject, 'no'), inner.activity(slow), inner.sleep(600)]);
      return [await attempt(async () => (whom === 'run' ? work(ctx) : ctx.cancellationScope((inner) => work((scope = inner))))), await ctx.activity(greet, 'after')];
    }, { signals: [go] }),
    act: async (handle, reached) => {
      await reached('ActivityFailed');
      await reached('ActivityStarted', 2);
      await (whom === 'run' ? handle.cancel('stop') : handle.signal('go'));
    },
  })),
  ...(['signal', 'condition', 'condition with a time limit']).map((open): Case => ({
    name: `any goes on with its ${open} after a child workflow has failed`,
    children: [failingChild],
    workflow: defineWorkflow('env.any-after-failure', async (ctx) => {
      let arrived = false;
      if (open !== 'signal') {
        ctx.setSignalHandler(go, () => {
          arrived = true;
        });
      }
      const failed = ctx.child(failingChild);
      const won = await (open === 'signal' ? ctx.any({ failed, open: ctx.waitForSignal(go) }) : ctx.any({ failed, open: ctx.condition('arrived', () => arrived, open === 'condition' ? {} : { timeout: 600 }) }));
      return [won.key, won.value];
    }, { signals: [go] }),
    act: async (handle, reached) => {
      // The workflow opens its condition again after the failure. A signal before that comes first in history.
      await (open === 'signal' ? reached('SelectionResolved') : reached('ConditionWaitOpened', 2));
      await handle.signal('go');
    },
  })),
  ...([false, true]).map((shield): Case => ({
    name: `a cleanup ${shield ? 'in a shield ' : ''}cancels a scope of its own and gives up`,
    workflow: defineWorkflow(`env.gives-up-${shield}`, async (ctx) => {
      const giveUp = async (): Promise<void> => ctx.cancellationScope(async (scope) => {
        scope.cancel('too much');
        await scope.sleep(600);
      });
      await ctx.cancellationScope(async (scope) => {
        try {
          await scope.sleep(600);
        } catch {
          await (shield ? ctx.cancellationShield(giveUp) : giveUp());
        }
      });
    }),
    act: async (handle, reached) => {
      await reached('TimerScheduled');
      await handle.cancel('stop');
    },
  })),
  {
    name: 'the run is cancelled at a race in a scope',
    workflow: defineWorkflow('env.race-in-scope', async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => { await scope.race({ work: scope.activity(slow), limit: scope.sleep(600) }); }));
      return [inScope, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
  ...(['the scope', 'the run'] as const).flatMap((what) => (['group', 'race'] as const).map((shape): Case => ({
    name: `${what} is cancelled at a ${shape} with children in a scope`,
    children: [waitingChild],
    workflow: defineWorkflow(`env.${what === 'the run' ? 'run' : 'scope'}-cancelled-at-child-${shape}`, async (ctx) => {
      const inScope = await attempt(() => ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(add, () => scope.cancel('enough'));
        const child = scope.child(waitingChild, { cancellationPolicy: 'try_cancel' });
        await (shape === 'group' ? scope.all([child, scope.child(waitingChild, { cancellationPolicy: 'abandon' }), scope.activity(slow)]) : scope.race({ child, limit: scope.sleep(600) }));
      }));
      await ctx.sleep(1); // the child closes first
      return [inScope, await ctx.activity(greet, 'after')];
    }, { signals: [add] }),
    act: async (handle, reached) => {
      await reached('ChildRunStarted', shape === 'group' ? 2 : 1);
      if (shape === 'group') {
        await reached('ActivityStarted');
      }
      await (what === 'the run' ? handle.cancel('stop') : handle.signal(add.name, 1));
    },
  }))),
  {
    name: 'the run is cancelled at a race of its own steps',
    workflow: defineWorkflow('env.race-cancelled', async (ctx) => {
      const race = await attempt(() => ctx.race({ work: ctx.activity(slow), limit: ctx.sleep(600) }));
      return [race, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while an activity and a child run in a group',
    children: [waitingChild],
    workflow: defineWorkflow('env.group-with-child', async (ctx) => {
      const group = await attempt(() => ctx.all([ctx.activity(slow), ctx.child(waitingChild, { cancellationPolicy: 'try_cancel' })]));
      // Without it, the child's end and the activity's would come in either order.
      await ctx.sleep(1);
      return [group, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await reached('ChildRunStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while an activity runs that its policy abandons',
    workflow: defineWorkflow('env.abandons-activity', async (ctx) => {
      const first = await attempt(() => ctx.activity(outlasting));
      await ctx.sleep(3);
      return [first, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
  {
    name: 'the run is cancelled while an activity runs in a scope that its policy abandons',
    workflow: defineWorkflow('env.abandons-activity-in-scope', async (ctx) => {
      const first = await attempt(() => ctx.cancellationScope(async (scope) => { await scope.activity(outlasting); }));
      await ctx.sleep(3);
      return [first, await ctx.activity(greet, 'after')];
    }),
    act: async (handle, reached) => {
      await reached('ActivityStarted');
      await handle.cancel('stop');
    },
  },
);

/** What a case comes to: the run's end, what its client saw, and the types of the recorded events. */
export interface CaseResult {
  end: Record<string, unknown>;
  seen: unknown;
  events: string[];
  child?: { end: Record<string, unknown>; events: string[] };
}

type EventList = ReadonlyArray<{ readonly event_type: string; readonly payload: Readonly<Record<string, unknown>> }>;

/** Takes the whole history of a case's run, and of its child if that is watched. */
export type Keep = (whose: 'run' | 'child', events: EventList) => void;

/** Events that only one of the two records: the Server's bookkeeping. */
const BOOKKEEPING: ReadonlySet<string> = new Set(['ActivityCancellationAcknowledged', 'ActivityHeartbeatRecorded', 'MessageCursorAdvanced', 'StartAccepted', 'WorkflowTaskStarted']);

const typesOf = (events: EventList): string[] => events.map((event) => event.event_type).filter((type) => !BOOKKEEPING.has(type));

/** The run's end, without the ids and times that differ from run to run. */
async function endOf(handle: Pick<CaseHandle, 'result'>): Promise<Record<string, unknown>> {
  let end: Record<string, unknown>;
  try {
    end = { result: (await handle.result()) ?? null };
  } catch (error) {
    const { name, message, failureType, status, closedReason, cleanupFailure } = error as Error & { failureType?: unknown; status?: unknown; closedReason?: unknown; cleanupFailure?: unknown };
    end = { error: { name, message, failureType, status, closedReason, cleanupFailure: cleanupFailure ?? undefined } };
  }
  const text = JSON.stringify(end)
    .replaceAll(/workflow [\w-]*\d[\w-]*/g, 'workflow ID')
    .replaceAll(/cancellation scope [\w-]+ /g, 'cancellation scope ID ')
    .replaceAll(/expired at [^"]+\./g, 'expired at TIME.');
  return JSON.parse(text) as Record<string, unknown>;
}

/** Runs a case's client side. `events` reads the history of the workflow with this id. */
export async function play(entry: Case, handle: CaseHandle, childOf: (id: string) => Pick<CaseHandle, 'result'>, reached: (type: string, count?: number) => Promise<void>, events: (id: string | null) => Promise<EventList>, keep?: Keep): Promise<CaseResult> {
  const seen = (await entry.act?.(handle, reached)) ?? null;
  const end = await endOf(handle);
  const history = await events(null);
  keep?.('run', history);
  const result: CaseResult = { end, seen, events: typesOf(history) };
  if (entry.watch === 'child') {
    const started = history.find((event) => event.event_type === 'ChildRunStarted') as unknown as { payload: { child_workflow_instance_id: string } };
    const id = started.payload.child_workflow_instance_id;
    const end = await endOf(childOf(id));
    const childHistory = await events(id);
    keep?.('child', childHistory);
    result.child = { end, events: typesOf(childHistory) };
  }
  return JSON.parse(JSON.stringify(result)) as CaseResult;
}

/** Runs a case in the test environment. */
export async function playHere(entry: Case, keep?: Keep): Promise<CaseResult> {
  const env = new WorkflowTestEnvironment({ workflows: [entry.workflow, ...(entry.children ?? [])] as never, activities: activities as never });
  env.mockActivity(slow, () => 'slow', { takesSeconds: 20 });
  const handle = await env.start(entry.workflow as never, { workflowId: 'env-1', args: (entry.args ?? []) as never });
  const events = async (id: string | null): Promise<EventList> => Promise.resolve((id === null ? handle : env.handle(id)).history());
  // start() and every message return once the run waits, so what a client would wait for has happened.
  const reached = async (type: string, count = 1): Promise<void> => {
    const types = typesOf(await events(null));
    if (types.filter((each) => each === type).length < count) {
      throw new Error(`no ${type} in ${types.join(', ')}`);
    }
  };
  return await play(entry, handle as unknown as CaseHandle, (id) => env.handle(id), reached, events, keep);
}

/** Events that a Server records when a worker or a child gets to it, so their place differs from run to run. */
const UNPLACED = ['ActivityStarted', 'ChildRunCancelled'];

/** The same result, wherever the events in `UNPLACED` stand: they are counted. */
export function comparable(result: CaseResult): unknown {
  // The Server records the race that a child's end decides right behind that end.
  const placed = (type: string, before: string | undefined): boolean => !UNPLACED.includes(type) && !(type === 'SelectionResolved' && before === 'ChildRunCancelled');
  const list = (events: string[]): unknown => ({
    order: events.filter((type, index) => placed(type, events[index - 1])),
    counts: [...UNPLACED, 'SelectionResolved'].map((type) => events.filter((each) => each === type).length),
  });
  return { ...result, events: list(result.events), ...(result.child === undefined ? {} : { child: { ...result.child, events: list(result.child.events) } }) };
}
