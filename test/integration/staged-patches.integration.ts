// Staged workflow patches against a real Native Server that enrolls runs in
// logical workflow turns (DW_WORKFLOW_TURN_ENROLLMENT=true). A patch rolls
// out across two workers that declare different patch ids.
//
// With DW_REPLAY_FIXTURE_DIR set, the rollout's histories are written there
// as the replay fixture test/workflow/fixtures/replay/staged-patch.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { before, describe, type TestContext, test } from 'node:test';

import {
  ApplicationFailure,
  defineActivity,
  defineQuery,
  defineServiceOperation,
  defineSignal,
  defineUpdate,
  defineWorkflow,
  fromEnvelope,
  type HistoryEvent,
  implementActivity,
  replay,
  segment,
  UnsupportedWorkflowPatchError,
  type WorkflowContext,
  Worker,
  type WorkerOptions,
  type WorkflowDefinition,
  type WorkflowHandle,
} from '../../src/index.ts';
import { CHECKOUT_PATCH, checkoutStep, confirmCheckout, stagedCheckout } from '../workflow/fixtures/replay/workflows.ts';
import { client, control, enrollsTurns, eventually, serverToken, serverUrl, skip, unique, withWorker } from './support.ts';

type AnyDefinition = WorkflowDefinition<readonly unknown[], unknown>;

let served = false;
let version = '';

before(async () => {
  if (skip !== false) {
    return;
  }
  const info = await control().request<Record<string, unknown>>('cluster info', '/cluster/info', { plane: 'control' });
  served = await enrollsTurns();
  version = String(info['version']);
});

function unserved(t: TestContext): boolean {
  if (!served) {
    t.skip('the Server does not enroll runs in workflow turns; start it with DW_WORKFLOW_TURN_ENROLLMENT=true');
  }
  return !served;
}

const patches = (taskQueue: string): string => `/task-queues/${segment(taskQueue)}/staged-workflow-patches`;

async function change(taskQueue: string, changeId: string, operation: 'stage' | 'activate'): Promise<void> {
  await control().request(`${operation} patch`, `${patches(taskQueue)}${operation === 'activate' ? '/activate' : ''}`, { plane: 'control', body: { change_id: changeId } });
}

/** Waits until Native reports `state` for the patch on the queue. */
async function patchState(taskQueue: string, changeId: string, state: string): Promise<void> {
  await eventually(async () => {
    const answer = await control().request<Record<string, unknown>>('list patches', patches(taskQueue), { plane: 'control' });
    return JSON.stringify(answer).includes(`"change_id":"${changeId}","state":"${state}"`) ? true : undefined;
  });
}

async function events(handle: Pick<WorkflowHandle<unknown>, 'history'>): Promise<HistoryEvent[]> {
  return (await handle.history()) as unknown as HistoryEvent[];
}

function markers(history: readonly HistoryEvent[]): unknown[] {
  return history
    .filter((event) => event.event_type === 'VersionMarkerRecorded')
    .map(({ payload }) => [payload['change_id'], payload['version'], payload['min_supported'], payload['max_supported'], payload['staged_workflow_patch']]);
}

/** {@link stagedCheckout} before its patch: the code an old worker runs during the rollout. */
const oldCheckout = defineWorkflow(
  stagedCheckout.name,
  async (ctx) => {
    const step = await ctx.activity(checkoutStep, 'old');
    const [by] = await ctx.waitForSignal(confirmCheckout);
    return { step, by, patched: false, again: false };
  },
  { signals: [confirmCheckout] },
);

const step = implementActivity(checkoutStep, async (_ctx, branch: string) => `${branch} checkout`);

describe('staged patches against a real Native Server', { skip }, () => {
  for (const stickyCacheSize of [0, 100]) {
    test(`a patch rolls out across two workers with different patch ids (${stickyCacheSize === 0 ? 'every task cold' : 'warm'})`, async (t) => {
      if (unserved(t)) {
        return;
      }
      const taskQueue = unique('ts-it-staged');
      const old: Omit<WorkerOptions, 'endpoint' | 'token'> = { taskQueue, workflows: [oldCheckout], activities: [step], stickyCacheSize, supportedPatchIds: [] };
      const current = { ...old, workflows: [stagedCheckout], supportedPatchIds: [CHECKOUT_PATCH] };
      const start = async (): Promise<WorkflowHandle<unknown>> => {
        const handle = await client().start(stagedCheckout, { workflowId: unique('staged'), taskQueue, args: [] });
        await eventually(async () => ((await events(handle)).some((event) => event.event_type === 'SignalWaitOpened') ? true : undefined));
        return handle as WorkflowHandle<unknown>;
      };

      let unready!: WorkflowHandle<unknown>;
      let inactive!: WorkflowHandle<unknown>;
      let active!: WorkflowHandle<unknown>;
      await withWorker(current, async () => {
        // An old worker is live, so new runs keep the old branch and record nothing.
        await withWorker(old, async () => {
          await eventually(async () => {
            const answer = await control().request<Record<string, unknown>>('describe task queue', `/task-queues/${segment(taskQueue)}`, { plane: 'control' });
            return Array.isArray(answer['pollers']) && answer['pollers'].length === 2 ? true : undefined;
          });
          await change(taskQueue, CHECKOUT_PATCH, 'stage');
          await patchState(taskQueue, CHECKOUT_PATCH, 'unready');
        });
        // Its shutdown makes the patch ready: runs record the old branch.
        await patchState(taskQueue, CHECKOUT_PATCH, 'inactive');
        inactive = await start();
        await change(taskQueue, CHECKOUT_PATCH, 'activate');
        await patchState(taskQueue, CHECKOUT_PATCH, 'active');
        active = await start();
      });

      await withWorker(old, async () => {
        await patchState(taskQueue, CHECKOUT_PATCH, 'unready');
        // The old worker cannot tell the branches apart, so Native keeps the run from it.
        await active.signal(confirmCheckout, 'ana');
        await new Promise((resolve) => setTimeout(resolve, 1_500));
        assert.equal((await active.describe()).isTerminal, false);
        await withWorker(current, async () => {
          unready = await start();
          for (const handle of [unready, inactive]) {
            await handle.signal(confirmCheckout, 'ana');
          }
          const result = (branch: string, patched: boolean) => ({ step: `${branch} checkout`, by: 'ana', patched, again: patched });
          assert.deepEqual(await active.result({ signal: AbortSignal.timeout(60_000) }), result('new', true));
          assert.deepEqual(await inactive.result({ signal: AbortSignal.timeout(60_000) }), result('old', false));
          assert.deepEqual(await unready.result({ signal: AbortSignal.timeout(60_000) }), result('old', false));
        });
      });

      const runs = [];
      for (const [handle, expected] of [
        [unready, []],
        [inactive, [[CHECKOUT_PATCH, -1, -1, 1, true]]],
        [active, [[CHECKOUT_PATCH, 1, -1, 1, true]]],
      ] as const) {
        const history = await events(handle);
        assert.deepEqual(markers(history), expected);
        const replayed = await replay(stagedCheckout as unknown as AnyDefinition, history, { decodePayload: (payload) => fromEnvelope(payload), stagedPatchIds: [CHECKOUT_PATCH] });
        assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
        assert.deepEqual(replayed.steps, []);
        const undeclared = replay(stagedCheckout as unknown as AnyDefinition, history, { decodePayload: (payload) => fromEnvelope(payload), stagedPatchIds: [] });
        if (expected.length === 0) {
          await undeclared;
        } else {
          await assert.rejects(undeclared, UnsupportedWorkflowPatchError);
        }
        runs.push({ run_id: handle.runId, input: [], outcome: 'completed', history });
      }

      const directory = process.env['DW_REPLAY_FIXTURE_DIR'];
      if (directory !== undefined && directory !== '' && stickyCacheSize === 0) {
        const fixture = {
          description: `${stagedCheckout.name} recorded on Native ${version}: a run decided while an old worker was live, one decided before activation and one decided after it.`,
          workflow_type: stagedCheckout.name,
          workflow_id: active.workflowId,
          staged_patch_ids: [CHECKOUT_PATCH],
          runs,
          result: await active.result(),
        };
        writeFileSync(join(directory, 'staged-patch.json'), `${JSON.stringify(fixture, null, 2)}\n`);
      }
    });
  }

  const poke = defineSignal<[]>('it.staged.poke');
  const finish = defineSignal<[]>('it.staged.finish');
  const state = defineQuery<[], string>('it.staged.state');
  const note = defineUpdate<[string], string>('it.staged.note');
  /** Decides the patch while the main path still waits on a condition opened before. */
  const sideBranch = defineWorkflow(
    'it.staged.side-branch',
    async (ctx) => {
      let decided = 'undecided';
      let done = false;
      let release!: () => void;
      const poked = new Promise<void>((resolve) => {
        release = resolve;
      });
      ctx.setQueryHandler(state, () => decided);
      ctx.setUpdateHandler(note, (text) => `${decided}:${text}`, {
        validator: (text) => {
          if (text === '') {
            throw new ApplicationFailure('a note is required');
          }
        },
      });
      ctx.setSignalHandler(poke, () => release());
      ctx.setSignalHandler(finish, () => {
        done = true;
      });
      const side = poked.then(async () => {
        decided = (await ctx.patched('side')) ? 'new' : 'old';
      });
      await ctx.condition('finished', () => done, { timeout: 300 });
      await side;
      return decided;
    },
    { signals: [poke, finish], queries: [state], updates: [note], updateValidators: [note] },
  );

  test('a worker that receives a run with a patch it lacks gives its tasks back', async (t) => {
    if (unserved(t)) {
      return;
    }
    const taskQueue = unique('ts-it-staged-release');
    const current = { taskQueue, workflows: [sideBranch], supportedPatchIds: ['side'], stickyCacheSize: 0 };
    let handle!: WorkflowHandle<unknown>;
    await withWorker(current, async () => {
      await change(taskQueue, 'side', 'stage');
      await patchState(taskQueue, 'side', 'inactive');
      await change(taskQueue, 'side', 'activate');
      handle = (await client().start(sideBranch, { workflowId: unique('staged-release'), taskQueue, args: [] })) as WorkflowHandle<unknown>;
      await eventually(async () => ((await handle.query(state).catch(() => undefined)) === 'undecided' ? true : undefined));
      await handle.signal(poke);
      await eventually(async () => ((await handle.query(state)) === 'new' ? true : undefined));
    });
    // Native only offers the run to workers that declare the patch. This one's
    // registration claims it on the wire, while the worker does not have it.
    const reports: unknown[] = [];
    const overdeclared: WorkerOptions['fetch'] = async (input, init) => {
      const path = new URL(String(input)).pathname;
      const body = typeof init?.body === 'string' && path.endsWith('/worker/register') ? JSON.stringify({ ...JSON.parse(init.body), supported_patch_ids: ['side'] }) : init?.body;
      const answer = await fetch(input, body === undefined ? init : { ...init, body });
      if (/\/(fail|reject)$/.test(path)) {
        reports.push([path.split('/')[3], answer.status, ((await answer.clone().json()) as Record<string, unknown>)['outcome'], ((await answer.clone().json()) as Record<string, unknown>)['reason']]);
      }
      return answer;
    };
    const released = async (kind: string): Promise<void> => {
      await eventually(async () => (reports.some((report) => (report as unknown[])[0] === kind) ? true : undefined));
    };
    await withWorker({ ...current, supportedPatchIds: [], fetch: overdeclared }, async () => {
      const query = handle.query(state);
      await released('query-tasks');
      const update = handle.update(note, ['hi']);
      await released('update-validation-tasks');
      await handle.signal(poke);
      await released('workflow-tasks');
      assert.deepEqual(reports.slice(0, 3), ['query-tasks', 'update-validation-tasks', 'workflow-tasks'].map((kind) => [kind, 200, 'released', 'unsupported_workflow_patch']));
      await withWorker(current, async () => {
        assert.equal(await query, 'new');
        assert.equal(await update, 'new:hi');
        await handle.signal(finish);
        assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), 'new');
      });
    });
    assert.ok(!(await events(handle)).some((event) => event.event_type === 'WorkflowFailed'));
  });

  for (const [name, declares] of [
    ['with an empty supportedPatchIds', { supportedPatchIds: [] }],
    ['without supportedPatchIds', {}],
  ] as const) {
    test(`a run waits at a patch that a worker ${name} doesn't declare, and goes on with one that does`, async (t) => {
      if (unserved(t)) {
        return;
      }
      const taskQueue = unique('ts-it-undeclared');
      const failures: Record<string, unknown>[] = [];
      const seeing: typeof fetch = async (input, init) => {
        if (/\/workflow-tasks\/[^/]+\/fail$/.test(String(input))) {
          failures.push((JSON.parse(String(init?.body)) as Record<string, Record<string, unknown>>)['failure'] ?? {});
        }
        return fetch(input, init);
      };
      const undeclared: Omit<WorkerOptions, 'endpoint' | 'token'> = { taskQueue, workflows: [stagedCheckout], activities: [step] };
      await change(taskQueue, CHECKOUT_PATCH, 'stage');
      const handle = await client().start(stagedCheckout, { workflowId: unique('undeclared'), taskQueue });
      // `withWorker` gives an empty list when the Server enrolls runs, so the option is taken out here.
      const worker = new Worker({ endpoint: serverUrl as string, token: serverToken, ...undeclared, ...declares, fetch: seeing });
      const controller = new AbortController();
      const done = worker.run({ signal: controller.signal });
      await eventually(async () => (failures.length > 1 ? true : undefined));
      controller.abort();
      await done;
      for (const { type, message } of failures) {
        assert.equal(type, 'WorkflowRefusal:staged_patch_undeclared');
        assert.ok(String(message).includes(`patch ${JSON.stringify(CHECKOUT_PATCH)} is staged`) && String(message).includes('supportedPatchIds'), String(message));
      }
      assert.ok(!(await events(handle)).some(({ event_type }) => event_type === 'WorkflowFailed' || event_type === 'VersionMarkerRecorded'));
      await withWorker({ ...undeclared, supportedPatchIds: [CHECKOUT_PATCH] }, async () => {
        await handle.signal(confirmCheckout, 'ann');
        assert.equal(((await handle.result({ signal: AbortSignal.timeout(40_000) })) as { patched: boolean }).patched, false);
      });
    });
  }

  test('an undeclared patch with "determinism" in its ID does not mark the run as impossible to replay', async (t) => {
    if (unserved(t)) {
      return;
    }
    const patch = 'determinism-of-rates';
    const rates = defineWorkflow('it.staged.rates', async (ctx) => ctx.patched(patch));
    const taskQueue = unique('ts-it-rates');
    await change(taskQueue, patch, 'stage');
    const handle = await client().start(rates, { workflowId: unique('rates'), taskQueue });
    await withWorker({ taskQueue, workflows: [rates], supportedPatchIds: [] }, async () => {
      const { execution } = await eventually(async () => {
        const seen = await control().request<{ execution: Record<string, unknown> }>('debug workflow', `/workflows/${segment(handle.workflowId)}/debug`, { plane: 'control' });
        return JSON.stringify(seen).includes(patch) ? seen : undefined;
      });
      assert.notEqual(execution['liveness_state'], 'workflow_replay_blocked');
    });
    await withWorker({ taskQueue, workflows: [rates], supportedPatchIds: [patch] }, async () => {
      assert.equal(await handle.result({ signal: AbortSignal.timeout(40_000) }), false);
    });
  });

  for (const stickyCacheSize of [0, 100]) {
    test(`a decision beside an open wait is recorded by its own turn (${stickyCacheSize === 0 ? 'every task cold' : 'warm'})`, async (t) => {
      if (unserved(t)) {
        return;
      }
      const taskQueue = unique('ts-it-staged-side');
      const options = { taskQueue, workflows: [sideBranch], stickyCacheSize };
      const run = async (activate: boolean): Promise<WorkflowHandle<unknown>> => {
        const handle = await client().start(sideBranch, { workflowId: unique('staged-side'), taskQueue, args: [] });
        await eventually(async () => ((await handle.query(state).catch(() => undefined)) === 'undecided' ? true : undefined));
        await handle.signal(poke);
        await eventually(async () => ((await handle.query(state)) === (activate ? 'new' : 'old') ? true : undefined));
        return handle as WorkflowHandle<unknown>;
      };
      await withWorker({ ...options, supportedPatchIds: ['side'] }, async () => {
        await eventually(async () => {
          const answer = await control().request<Record<string, unknown>>('describe task queue', `/task-queues/${segment(taskQueue)}`, { plane: 'control' });
          return Array.isArray(answer['pollers']) && answer['pollers'].length === 1 ? true : undefined;
        });
        // Decided while the patch is not staged: the old branch, with no record.
        const before = await run(false);
        await change(taskQueue, 'side', 'stage');
        await patchState(taskQueue, 'side', 'inactive');
        const inactive = await run(false);
        assert.deepEqual(markers(await events(inactive)), [['side', -1, -1, 1, true]]);
        await change(taskQueue, 'side', 'activate');
        await patchState(taskQueue, 'side', 'active');
        const active = await run(true);
        assert.deepEqual(markers(await events(active)), [['side', 1, -1, 1, true]]);
        // Activation does not move the runs that decided before it.
        for (const [handle, expected] of [[before, 'old'], [inactive, 'old'], [active, 'new']] as const) {
          await handle.signal(finish);
          assert.equal(await handle.result({ signal: AbortSignal.timeout(30_000) }), expected);
        }
        assert.deepEqual(markers(await events(before)), []);
      });
    });
  }

  // A run whose patch is active takes the new branch, whatever its last step was.
  const CHANGE = 'orders.fraud-check';
  const work = defineActivity<[seconds: number], string>('it.staged.work');
  const kid = defineWorkflow('it.staged.kid', async () => 'x');
  const total = defineServiceOperation<[number], string>('staged', 'orders', 'total');
  const group = (ctx: WorkflowContext, ...seconds: number[]) => ctx.all(seconds.map((each) => ctx.activity(work, each)));
  const shapes: Record<string, (ctx: WorkflowContext) => Promise<unknown>> = {
    'an activity': async (ctx) => await ctx.activity(work, 0),
    'a group': async (ctx) => await group(ctx, 0, 2),
    'two groups, one after the other': async (ctx) => [await group(ctx, 0, 1), await group(ctx, 1, 0)],
    'two groups at once': async (ctx) => {
      const [first, second] = [group(ctx, 0, 1), group(ctx, 3, 4)];
      return [await first, await second];
    },
    'a child': async (ctx) => await ctx.child(kid),
    'a group of children': async (ctx) => await ctx.all([ctx.child(kid), ctx.child(kid)]),
    'a group of an activity and a timer': async (ctx) => (await ctx.all([ctx.activity(work, 0), ctx.sleep(1)]))[0],
    'a group of an activity and a child': async (ctx) => await ctx.all([ctx.activity(work, 0), ctx.child(kid)]),
    'a signal to another workflow': async (ctx) => (await ctx.signalExternalWorkflow('it-staged-nobody', poke)).delivered,
    'a service operation': async (ctx) => await ctx.serviceOperation(total, { namespace: 'default', args: [0] }),
    'a race that an activity won': async (ctx) => (await ctx.race({ work: ctx.activity(work, 0), late: ctx.sleep(600) })).key,
    'a race that a child won': async (ctx) => (await ctx.race({ kid: ctx.child(kid), late: ctx.sleep(600) })).key,
  };
  const gives: Record<string, unknown> = {
    'a group': ['x', 'x'],
    'two groups, one after the other': [['x', 'x'], ['x', 'x']],
    'two groups at once': [['x', 'x'], ['x', 'x']],
    'a group of children': ['x', 'x'],
    'a group of an activity and a child': ['x', 'x'],
    'a signal to another workflow': false,
    'a race that an activity won': 'work',
    'a race that a child won': 'kid',
  };

  for (const stickyCacheSize of [0, 100]) {
    test(`an active patch after every kind of step (${stickyCacheSize === 0 ? 'every task cold' : 'warm'})`, { timeout: 90_000 }, async (t) => {
      if (unserved(t)) {
        return;
      }
      const taskQueue = unique('ts-it-staged-steps');
      const flows = Object.entries(shapes).map(([name, run], index) => ({
        name,
        flow: defineWorkflow(`it.staged.step-${index}`, async (ctx) => {
          const before = await run(ctx);
          return (await ctx.patched(CHANGE)) ? [before, await ctx.activity(work, 0)] : 'the old branch';
        }),
      }));
      const post = (path: string, body: Record<string, unknown>) => control().request('register a service', `/service-endpoints${path}`, { plane: 'control', body }).catch(() => undefined);
      await post('', { endpoint_name: 'staged' });
      await post('/staged/services', { service_name: 'orders' });
      const operations = `ts-it-staged-operations-${process.pid}`;
      await post('/staged/services/orders/operations', { operation_name: 'total', operation_mode: 'sync', handler_binding_kind: 'activity_execution', handler_target_reference: work.name, handler_binding: { activity_type: work.name, queue: operations } });
      const works = implementActivity(work, async (_ctx, seconds) => {
        await new Promise((resolve) => setTimeout(resolve, seconds * 1_000));
        return 'x';
      });
      const decodePayload = (payload: unknown): unknown => fromEnvelope(payload);
      await withWorker({ taskQueue: operations, activities: [works] }, async () => {
        await withWorker({ taskQueue, workflows: [kid, ...flows.map(({ flow }) => flow)], activities: [works], stickyCacheSize, supportedPatchIds: [CHANGE] }, async () => {
          await change(taskQueue, CHANGE, 'stage');
          await patchState(taskQueue, CHANGE, 'inactive');
          await change(taskQueue, CHANGE, 'activate');
          await patchState(taskQueue, CHANGE, 'active');
          const problems = await Promise.all(
            flows.map(async ({ name, flow }) => {
              const handle = await client().start(flow, { workflowId: unique('staged-step'), taskQueue, args: [] });
              const result = await handle.result({ signal: AbortSignal.timeout(45_000) }).catch((error: unknown) => String(error));
              const history = await events(handle as unknown as WorkflowHandle<unknown>);
              const replayed = await replay(flow as unknown as AnyDefinition, history, { decodePayload, stagedPatchIds: [CHANGE] });
              const seen = JSON.stringify([result, markers(history), replayed.outcome === 'completed' ? replayed.result : replayed]);
              const expected = [gives[name] ?? 'x', 'x'];
              const wanted = JSON.stringify([expected, [[CHANGE, 1, -1, 1, true]], expected]);
              return seen === wanted ? [] : [`${name}: ${seen} ${history.map((event) => event.event_type).join(' ')}`];
            }),
          );
          assert.deepEqual(problems.flat(), []);
        });
      });
    });
  }
});
