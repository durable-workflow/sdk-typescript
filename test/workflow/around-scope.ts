// Workflows with a cancellation scope and a plain cleanup outside of it, for a
// run that is cancelled while they wait. The unit test runs them in the test
// environment, and the live test on a Server.

import { defineActivity, defineSignal, defineWorkflow, CancelledError, type WorkflowContext } from '../../src/index.ts';

export const slow = defineActivity<[string], string>('around.slow', { heartbeatTimeout: 30 });
/** Gets what the workflow knew when it called it. */
export const clean = defineActivity<[string], string>('around.clean');
export const never = defineSignal<[]>('around.never');
export const child = defineWorkflow('around.child', async (ctx) => ctx.sleep(600));

export interface Form {
  readonly run: (ctx: WorkflowContext) => Promise<unknown>;
  /** Where the run's cancellation is delivered. */
  readonly delivered: string;
  /** The cleanup steps that ran. */
  readonly cleaned: readonly string[];
  /** An event after which the run is cancelled. */
  readonly after: string;
  /** The run's end, if it isn't `cancelled`. */
  readonly closed?: 'cleanup_failed';
}

/** What `error` and the context say about the cancellation. */
const about = (ctx: WorkflowContext, error: unknown): string =>
  `${error instanceof CancelledError ? `${error.scopeId === 'root' ? 'run' : 'scope'} ${String(error.cancellationCause)}` : (error as Error).message}, ${ctx.signal.aborted ? 'the run is cancelled' : 'the run goes on'}`;

/** Runs `body` with two plain cleanup steps, and throws on. */
const cleaningUp = async (ctx: WorkflowContext, body: () => PromiseLike<unknown>): Promise<void> => {
  try {
    await body();
  } catch (error) {
    await ctx.activity(clean, about(ctx, error));
    await ctx.activity(clean, 'more');
    throw error;
  }
};

const atExit = { delivered: 'cancellation_scope', cleaned: ['scope cancellation, the run is cancelled', 'more'] } as const;
const inScope = (body: (scope: Parameters<Parameters<WorkflowContext['cancellationScope']>[0]>[0], ctx: WorkflowContext) => PromiseLike<unknown>) => (ctx: WorkflowContext) =>
  cleaningUp(ctx, () => ctx.cancellationScope(async (scope) => body(scope, ctx)));

export const forms: Record<string, Form> = {
  activity: { run: inScope((scope) => scope.activity(slow, 'a')), after: 'ActivityStarted', ...atExit },
  timer: { run: inScope((scope) => scope.sleep(600)), after: 'TimerScheduled', ...atExit },
  child: { run: inScope((scope) => scope.child(child)), after: 'ChildRunStarted', ...atExit },
  condition: { run: inScope((scope) => scope.condition('never', () => false)), after: 'ConditionWaitOpened', ...atExit },
  signal: { run: inScope((scope) => scope.waitForSignal(never)), after: 'SignalWaitOpened', ...atExit },
  group: { run: inScope((scope) => scope.all([scope.sleep(600), scope.sleep(601)])), after: 'TimerScheduled', ...atExit },
  race: { run: inScope((scope) => scope.race({ work: scope.activity(slow, 'a'), limit: scope.sleep(600) })), after: 'TimerScheduled', ...atExit },
  nested: { run: inScope((scope) => scope.cancellationScope((inner) => inner.sleep(600))), after: 'TimerScheduled', ...atExit },
  'a cleanup in both scopes': {
    run: inScope((outer, ctx) =>
      outer
        .cancellationScope((inner) => inner.sleep(600))
        .catch(async (error: unknown) => {
          await ctx.cancellationShield(() => ctx.activity(clean, `inside: ${about(ctx, error)}`));
          throw error;
        }),
    ),
    after: 'TimerScheduled',
    delivered: 'cancellation_scope',
    cleaned: ['inside: scope cancellation, the run goes on', ...atExit.cleaned],
  },
  wrapped: {
    run: inScope((scope) => scope.sleep(600).catch((error: unknown) => Promise.reject(new Error('wrapped', { cause: new Error('twice', { cause: error }) })))),
    after: 'TimerScheduled',
    delivered: 'cancellation_scope',
    cleaned: ['wrapped, the run is cancelled', 'more'],
    closed: 'cleanup_failed',
  },
  'handled inside': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        await ctx.cancellationScope((scope) => scope.sleep(600).catch(() => undefined));
        await ctx.activity(clean, 'interrupted');
      }),
    after: 'TimerScheduled',
    delivered: 'activity',
    cleaned: ['run cancellation, the run is cancelled', 'more'],
  },
  'replaced inside': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        await ctx.cancellationScope((scope) => scope.sleep(600).catch(() => Promise.reject(new Error('replaced')))).catch(() => undefined);
        await ctx.sleep(600);
      }),
    after: 'TimerScheduled',
    delivered: 'timer',
    cleaned: ['run cancellation, the run is cancelled', 'more'],
  },
  'cancelled by the workflow first': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const error: unknown = await ctx
          .cancellationScope(async (scope) => {
            scope.cancel('enough');
            await ctx.cancellationShield(() => ctx.sleep(3));
            await scope.sleep(600);
          })
          .catch((caught: unknown) => caught);
        await ctx.activity(clean, about(ctx, error));
      }),
    after: 'TimerScheduled',
    delivered: 'activity',
    cleaned: ['run cancellation, the run is cancelled', 'more'],
  },
  'a shield in the scope': {
    run: inScope(async (scope, ctx) => {
      await ctx.cancellationShield(() => ctx.sleep(3));
      await scope.sleep(600);
    }),
    after: 'TimerScheduled',
    ...atExit,
  },
  'a shield around the scope': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        await ctx.cancellationShield(() => ctx.cancellationScope((scope) => scope.sleep(3)));
        await ctx.sleep(600);
      }),
    after: 'TimerScheduled',
    delivered: 'timer',
    cleaned: ['run cancellation, the run is cancelled', 'more'],
  },
  'a step of an ended scope': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { step } = await ctx.cancellationScope(async (scope) => ({ step: scope.activity(slow, 'a') }));
        await step;
      }),
    after: 'ActivityStarted',
    ...atExit,
  },
  'a child of an ended scope': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { step } = await ctx.cancellationScope((outer) => outer.cancellationScope(async (scope) => ({ step: scope.child(child) })));
        await step;
      }),
    after: 'ChildRunStarted',
    ...atExit,
  },
  'a race of an ended scope': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { race } = await ctx.cancellationScope(async (scope) => ({ race: scope.race({ work: scope.activity(slow, 'a'), limit: scope.sleep(600) }) }));
        await race;
      }),
    after: 'TimerScheduled',
    ...atExit,
  },
  'a loser of a race in an ended scope': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { loser } = await ctx.cancellationScope(async (scope) => {
          const loser = scope.activity(slow, 'a');
          await scope.race({ won: scope.sleep(1), loser });
          return { loser };
        });
        await loser;
      }),
    after: 'TimerFired',
    ...atExit,
  },
  // Code in the scope goes on after the cancellation, and the workflow then reads one of its steps outside.
  'a step of a scope that went on': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { step } = await ctx.cancellationScope(async (scope) => {
          const step = scope.activity(slow, 'a');
          await scope.sleep(600).catch(() => undefined);
          return { step };
        });
        await step;
      }),
    after: 'ActivityStarted',
    ...atExit,
  },
  'a step that a cancelled scope did not start': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { step } = await ctx.cancellationScope((outer) =>
          outer.cancellationScope(async (scope) => {
            await scope.all([scope.sleep(600), scope.activity(slow, 'a')]).catch(() => undefined);
            return { step: scope.child(child) };
          }),
        );
        await step;
      }),
    after: 'ActivityStarted',
    ...atExit,
  },
  'a race that a cancelled scope did not start': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { race } = await ctx.cancellationScope((outer) =>
          outer.cancellationScope(async (scope) => {
            await scope.waitForSignal(never).catch(() => undefined);
            return { race: scope.race({ child: scope.child(child), limit: scope.sleep(4) }) };
          }),
        );
        await race;
      }),
    after: 'SignalWaitOpened',
    ...atExit,
  },
  'a scope inside one that went on': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { inner } = await ctx.cancellationScope(async (scope) => {
          const inner = scope.cancellationScope((deep) => deep.sleep(600));
          await inner.catch(() => undefined);
          return { inner };
        });
        await inner;
      }),
    after: 'TimerScheduled',
    ...atExit,
  },
  'read again in another scope': {
    run: (ctx) =>
      cleaningUp(ctx, async () => {
        const { step } = await ctx.cancellationScope(async (scope) => {
          const step = scope.activity(slow, 'a');
          await scope.sleep(600).catch(() => undefined);
          return { step };
        });
        await ctx.cancellationScope(async () => step);
      }),
    after: 'ActivityStarted',
    ...atExit,
  },
  'steps before the exit': {
    run: inScope((scope, ctx) =>
      scope.sleep(600).catch((error: unknown) => {
        ctx.sideEffect(() => 'noted');
        throw error;
      }),
    ),
    after: 'TimerScheduled',
    ...atExit,
  },
  'a scope and a race in the cleanup': {
    run: async (ctx) => {
      try {
        await ctx.cancellationScope((scope) => scope.sleep(600));
      } catch (error) {
        await ctx.cancellationScope((scope) => scope.activity(clean, 'in a scope'));
        await ctx.race({ step: ctx.activity(clean, 'in a race'), limit: ctx.sleep(600) });
        throw error;
      }
    },
    after: 'TimerScheduled',
    delivered: 'cancellation_scope',
    cleaned: ['in a scope', 'in a race'],
  },
  'caught, and the work goes on': {
    run: async (ctx) => {
      await ctx.cancellationScope((scope) => scope.sleep(600)).catch(() => undefined);
      for (const step of ['one', 'two', 'three']) {
        await ctx.activity(clean, step);
      }
      await ctx.cancellationScope((scope) => scope.sleep(1));
    },
    after: 'TimerScheduled',
    delivered: 'cancellation_scope',
    cleaned: ['one', 'two', 'three'],
  },
  'a saga': {
    run: (ctx) =>
      ctx.saga().run(async (saga) => {
        saga.addCompensation(clean, 'compensated');
        await ctx.cancellationScope((scope) => scope.sleep(600));
      }),
    after: 'TimerScheduled',
    delivered: 'cancellation_scope',
    cleaned: ['compensated'],
  },
};

export const flow = defineWorkflow('around.flow', async (ctx, form: string) => void (await (forms[form] as Form).run(ctx)), { signals: [never] });
