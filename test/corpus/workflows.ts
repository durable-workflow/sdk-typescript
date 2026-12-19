// The async-ordering corpus scenarios written as TypeScript workflows, the
// way an author would write them with this SDK. Each scenario's `shape` in
// scenarios-v1.json is translated statement by statement.
//
// `j` injects non-durable awaits. `j.helper()` is the corpus's
// `{"call": "helper", "await": true}`. `j.point()` marks a place where a
// randomized replay may add microtask hops; with no random source it does
// nothing. Neither may change a step.

import {
  defineActivity,
  defineWorkflow,
  type DurablePromise,
  type MemberContext,
  type WorkflowContext,
  type WorkflowDefinition,
} from '../../src/index.ts';

export interface Jitter {
  /** A non-durable await that resolves after some microtask hops. */
  helper(): Promise<void>;
  /** A point where a randomized replay may add microtask hops. */
  point(): Promise<void> | undefined;
}

export function jitter(random?: () => number): Jitter {
  const hops = async (count: number): Promise<void> => {
    for (let hop = 0; hop < count; hop++) {
      await Promise.resolve();
    }
  };
  if (random === undefined) {
    return { helper: () => hops(1), point: () => undefined };
  }
  return {
    helper: () => hops(1 + Math.floor(random() * 8)),
    point: () => (random() < 0.5 ? undefined : hops(Math.floor(random() * 6))),
  };
}

const a = defineActivity<[number] | [], string>('corpus.a');
const b = defineActivity<[string] | [], string>('corpus.b');
const afterGroup = defineActivity<[], string>('corpus.after-group');
const leading = defineActivity<[], string>('corpus.leading');
const failing = defineActivity<[], string>('corpus.failing');
const work = defineActivity<[], string>('corpus.work');
const next = defineActivity<[], string>('corpus.next');
const cleanupActivity = defineActivity<[], string>('corpus.cleanup');

type Body = (ctx: WorkflowContext, j: Jitter) => Promise<unknown>;

const message = (error: unknown): string => (error as Error).message;

const sequentialAwait: Body = async (ctx, j) => {
  await j.point();
  const first = await ctx.activity(a, 1);
  await j.point();
  const second = await ctx.activity(b, first);
  await j.point();
  return [first, second];
};

const allMemberOrder: Body = async (ctx, j) => {
  const first = ctx.activity(a);
  await j.point();
  const second = ctx.activity(b);
  await j.point();
  const result = await ctx.all([first, second]);
  await j.point();
  return result;
};

const allFailureCaught: Body = async (ctx, j) => {
  try {
    await j.point();
    await ctx.all([ctx.activity(a), ctx.activity(b)]);
  } catch (error) {
    await j.point();
    const after = await ctx.activity(afterGroup);
    return { failed: message(error), after };
  }
  return null;
};

const allSettledMemberOrder: Body = async (ctx, j) => {
  await j.point();
  const outcomes = await ctx.allSettled([ctx.activity(a), ctx.activity(b)]);
  await j.point();
  return outcomes.map((outcome) =>
    outcome.status === 'fulfilled'
      ? { status: 'fulfilled', value: outcome.value }
      : { status: 'rejected', reason: message(outcome.reason) },
  );
};

const allCancelRemaining: Body = async (ctx, j) => {
  try {
    await j.point();
    await ctx.all([ctx.activity(leading), ctx.activity(failing), ctx.sleep(5)], { onFailure: 'cancel_remaining' });
  } catch (error) {
    await j.point();
    return { failed: message(error) };
  }
  return null;
};

const raceWinnerCancelsLoser: Body = async (ctx, j) => {
  await j.point();
  const s = await ctx.race({ work: ctx.activity(work), timeout: ctx.sleep(60) });
  await j.point();
  await s.cancelLosers();
  return { winner: s.key, value: s.value };
};

const raceFailureWinsFinally: Body = async (ctx, j) => {
  const s = ctx.race({ work: ctx.activity(work), timeout: ctx.sleep(60) });
  let caught: string | undefined;
  await j.point();
  try {
    await s;
  } catch (error) {
    caught = message(error);
  } finally {
    await j.point();
    await s.cancelLosers();
  }
  return { caught };
};

const anyFailedWinner: Body = async (ctx, j) => {
  await j.point();
  const winner = await ctx.any({ work: ctx.activity(work), fallback: ctx.sleep(5) });
  await j.point();
  return { winner: winner.key };
};

const raceLoserFailsLate: Body = async (ctx, j) => {
  await j.point();
  const s = await ctx.race({ work: ctx.activity(work), tick: ctx.sleep(1) });
  await j.point();
  const n = await ctx.activity(next);
  return { winner: s.key, next: n };
};

const raceTwoActivities: Body = async (ctx, j) => {
  await j.point();
  await ctx.race({ a: ctx.activity(a), b: ctx.activity(b) });
  return null;
};

const scopeCancelFinallyCleanup: Body = async (ctx, j) => {
  let winner: string | undefined;
  let caught: string | undefined;
  let cleanup: string | undefined;
  try {
    await ctx.cancellationScope(async (scope) => {
      await j.point();
      const s = await scope.race({ work: scope.activity(work), stop: scope.sleep(2) });
      winner = s.key;
      await j.point();
      scope.cancel('the stop timer fired');
      await scope.sleep(3600);
    });
  } catch {
    caught = 'cancelled';
  } finally {
    await j.point();
    cleanup = await ctx.activity(cleanupActivity);
  }
  return { winner, caught, cleanup };
};

// ------------------------------------------------------------------ upgrades

/** sequential-await v2: a dependency helper becomes async and is awaited before each activity. */
const sequentialAwaitUpgrade: Body = async (ctx, j) => {
  await j.helper();
  const first = await ctx.activity(a, 1);
  await j.helper();
  const second = await ctx.activity(b, first);
  return [first, second];
};

/**
 * all-member-order v2, written with a member branch: the first member awaits
 * a non-durable helper before its activity. Its sequence still follows its
 * position. With a random source the second member becomes a branch too.
 */
function allMemberOrderBranchUpgrade(random?: () => number): Body {
  return async (ctx, j) => {
    const second =
      random !== undefined && random() < 0.5
        ? async (m: MemberContext) => {
            await j.helper();
            return m.activity(b);
          }
        : ctx.activity(b);
    const result = await ctx.all([
      async (m) => {
        await j.helper();
        const x = await m.activity(a);
        return x;
      },
      second,
    ]);
    return result;
  };
}

/**
 * all-member-order v2, written as a native async IIFE that calls the outer
 * context. The SDK cannot place that call in the group, so replay is refused
 * rather than reordered.
 */
const allMemberOrderNativeUpgrade: Body = async (ctx, j) => {
  const result = await ctx.all([
    (async () => {
      await j.helper();
      return ctx.activity(a);
    })() as unknown as DurablePromise<string>,
    ctx.activity(b),
  ]);
  return result;
};

/** upgrade-durable-await-detected v2: a dependency now awaits a durable one-second timer first. */
const durableAwaitUpgrade: Body = async (ctx, j) => {
  await ctx.sleep(1);
  await j.point();
  const result = await ctx.all([ctx.activity(a), ctx.activity(b)]);
  return result;
};

const bodies: Record<string, Body> = {
  'sequential-await': sequentialAwait,
  'all-member-order': allMemberOrder,
  'all-failure-caught': allFailureCaught,
  'all-settled-member-order': allSettledMemberOrder,
  'all-cancel-remaining': allCancelRemaining,
  'race-winner-cancels-loser': raceWinnerCancelsLoser,
  'race-failure-wins-finally': raceFailureWinsFinally,
  'any-failed-winner-awaits-remaining': anyFailedWinner,
  'race-loser-fails-late': raceLoserFailsLate,
  'race-two-activities-refused': raceTwoActivities,
  'scope-cancel-finally-cleanup': scopeCancelFinallyCleanup,
  'upgrade-durable-await-detected': allMemberOrder,
};

export interface UpgradeVariant {
  name: string;
  body: Body;
  /** The outcome this translation must produce; it is always one of the corpus's `acceptable`. */
  expect: 'same_steps' | 'replay_refused';
}

export function upgradeVariants(id: string, random?: () => number): UpgradeVariant[] {
  switch (id) {
    case 'sequential-await':
      return [{ name: 'async helper before each activity', body: sequentialAwaitUpgrade, expect: 'same_steps' }];
    case 'all-member-order':
      return [
        { name: 'member branch awaits a helper', body: allMemberOrderBranchUpgrade(random), expect: 'same_steps' },
        { name: 'native async IIFE member', body: allMemberOrderNativeUpgrade, expect: 'replay_refused' },
      ];
    case 'upgrade-durable-await-detected':
      return [{ name: 'durable timer before the group', body: durableAwaitUpgrade, expect: 'replay_refused' }];
    default:
      return [];
  }
}

export const scenarioIds = Object.keys(bodies);

export function workflowFor(type: string, body: Body, j: Jitter): WorkflowDefinition<readonly unknown[], unknown> {
  return defineWorkflow(type, (ctx) => body(ctx, j)) as WorkflowDefinition<readonly unknown[], unknown>;
}

export function scenarioBody(id: string): Body {
  const body = bodies[id];
  if (body === undefined) {
    throw new Error(`no TypeScript workflow for corpus scenario ${id}`);
  }
  return body;
}
