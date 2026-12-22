// The workflows of the recorded histories in this folder. In `ov.flow`, the
// worker held its delivery request back until the wait had settled. In
// `ov.member`, the cancellation came after one member of a group finished.

import { defineActivity, defineSignal, defineWorkflow, type WorkflowContext, type WorkflowDefinition } from '../../../../src/index.ts';

const brief = defineActivity<[], string>('ov.brief');
const echo = defineActivity<[string], string>('ov.echo');
const poke = defineSignal<[]>('ov.poke');
const child = defineWorkflow('ov.child', async (ctx) => {
  await ctx.sleep(1);
  return 'child';
});

type Wait = (ctx: Pick<WorkflowContext, 'activity' | 'sleep' | 'child' | 'all' | 'race'>) => PromiseLike<unknown>;

const waits: Record<string, Wait> = {
  activity: (ctx) => ctx.activity(brief),
  timer: (ctx) => ctx.sleep(1),
  child: (ctx) => ctx.child(child),
  group: (ctx) => ctx.all([ctx.activity(brief)]),
  race: (ctx) => ctx.race({ work: ctx.activity(brief), timeout: ctx.sleep(600) }),
};

async function interruptible(ctx: WorkflowContext, scoped: boolean, wait: Wait): Promise<string> {
  try {
    if (scoped) {
      await ctx.cancellationScope(async (scope) => {
        ctx.setSignalHandler(poke, () => scope.cancel('stop'));
        await wait(scope);
      });
    } else {
      await wait(ctx);
    }
  } catch (error) {
    return (error as Error).name;
  }
  return 'settled';
}

const flow = defineWorkflow(
  'ov.flow',
  async (ctx, kind: string, scoped: boolean) => {
    const seen = await interruptible(ctx, scoped, waits[kind] as Wait);
    await ctx.activity(echo, 'cleanup 1');
    await ctx.activity(echo, 'cleanup 2');
    return seen;
  },
  { signals: [poke] },
);

/** Undoes a group member only if it saw that member finish. */
const member = defineWorkflow(
  'ov.member',
  async (ctx, scoped: boolean) => {
    let finished = false;
    await interruptible(ctx, scoped, (scope) => {
      const work = scope.activity(brief);
      work.then(
        () => {
          finished = true;
        },
        () => undefined,
      );
      return scope.all([work, scope.sleep(600)]);
    });
    if (finished) {
      await ctx.activity(echo, 'undo the finished member');
    }
    await ctx.activity(echo, 'cleanup');
    return finished;
  },
  { signals: [poke] },
);

export const overtaken: ReadonlyMap<string, WorkflowDefinition<readonly unknown[], unknown>> = new Map([flow, member].map((definition) => [definition.name, definition as never]));
