// Staged patches in the engine: decisions follow the logical turn that runs
// the patched() call, through the scripted Server, warm and cold.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  type CommandStep,
  defineActivity,
  defineSignal,
  defineWorkflow,
  type HistoryEvent,
  replay,
  type StagedPatchState,
  UnsupportedWorkflowPatchError,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
  type WorkflowRunOptions,
  type WorkflowTaskTurn,
} from '../../src/index.ts';
import { OutdatedRunError } from '../../src/workflow/engine.ts';
import { prng } from '../corpus/harness.ts';
import { History, options } from './support.ts';

type Definition = WorkflowDefinition<readonly unknown[], unknown>;
type States = Readonly<Record<string, StagedPatchState>>;

const work = defineActivity<[string], string>('test.work');
const poke = defineSignal<[]>('test.poke');

const staged = (ids: string[] = ['change']): WorkflowRunOptions => options({ stagedPatchIds: ids });

function commands(result: ActivationResult | undefined): CommandStep['command'][] {
  return (result?.steps ?? []).filter((step): step is CommandStep => step.kind === 'command').map((step) => step.command);
}

function marker(result: ActivationResult | undefined): number | undefined {
  const found = commands(result).filter((command) => command.type === 'record_version_marker');
  assert.ok(found.length <= 1);
  const command = found[0];
  if (command?.type !== 'record_version_marker') {
    return undefined;
  }
  assert.deepEqual([command.min_supported, command.max_supported], [-1, 1]);
  return command.version as number;
}

/** A run whose tasks each hold one logical turn, as Native numbers them. */
class Turns {
  readonly history = new History();
  readonly turns: WorkflowTaskTurn[] = [];
  #run: WorkflowRun;
  readonly #definition: Definition;
  readonly #options: WorkflowRunOptions;

  constructor(definition: unknown, runOptions: WorkflowRunOptions = staged()) {
    this.#definition = definition as Definition;
    this.#options = runOptions;
    this.#run = new WorkflowRun(this.#definition, runOptions);
  }

  /** Runs one task. `during` adds events that arrive while the task is leased. */
  async task(states: States, { cold = false, during }: { cold?: boolean; during?: () => void } = {}): Promise<ActivationResult> {
    if (cold) {
      this.#run.dispose();
      this.#run = new WorkflowRun(this.#definition, this.#options);
    }
    const start = this.history.handOut();
    const open: WorkflowTaskTurn = { turn_sequence: this.turns.length + 1, history_start_sequence: this.history.events.length, history_end_sequence: null };
    const turns = { turns: [...this.turns, open], patchStates: states };
    const result = await this.#run.activate(this.history.events, start, undefined, turns).catch(async (error: unknown) => {
      if (!(error instanceof OutdatedRunError)) {
        throw error;
      }
      this.#run.dispose();
      this.#run = new WorkflowRun(this.#definition, this.#options);
      return await this.#run.activate(this.history.events, start, undefined, turns);
    });
    during?.();
    if (result.outcome !== 'refused' && result.outcome !== 'nondeterminism' && result.outcome !== 'released') {
      this.history.record(result.steps);
    }
    this.turns.push({ ...open, history_end_sequence: this.history.events.length });
    return result;
  }

  /** Replays the whole run from history, as a query does. */
  async read(): Promise<ActivationResult> {
    const run = new WorkflowRun(this.#definition, this.#options);
    try {
      return await run.activate(this.history.events, { readOnly: true }, undefined, { turns: this.turns });
    } finally {
      run.dispose();
    }
  }

  dispose(): void {
    this.#run.dispose();
  }
}

const decide = defineWorkflow('test.staged', async (ctx) => {
  const patched = await ctx.patched('change');
  const done = await ctx.activity(work, patched ? 'new' : 'old');
  return { patched, done, again: await ctx.patched('change') };
});

describe('a declared staged patch', () => {
  for (const [state, version] of [['active', 1], ['inactive', -1], ['unready', undefined], [undefined, undefined]] as const) {
    test(`decides ${String(version)} on the open turn when Native froze it as ${String(state)}, and keeps it`, async () => {
      for (const cold of [false, true]) {
        const run = new Turns(decide);
        const first = await run.task(state === undefined ? {} : { change: state });
        assert.equal(marker(first), version);
        const scheduled = commands(first).find((command) => command.type === 'schedule_activity');
        assert.deepEqual(scheduled?.arguments, [version === 1 ? 'new' : 'old']);
        run.history.complete(version === undefined ? 1 : 2, 'done');
        // The state of a later turn does not change the decision.
        const last = await run.task({ change: state === 'active' ? 'inactive' : 'active' }, { cold });
        assert.deepEqual((last as { result?: unknown }).result, { patched: version === 1, done: 'done', again: version === 1 }, `cold: ${cold}`);
        assert.equal(marker(last), undefined);
        const replayed = await replay(decide as unknown as Definition, run.history.events, staged());
        assert.equal(replayed.outcome, 'completed');
        assert.deepEqual(replayed.steps, []);
        run.dispose();
      }
    });
  }

  test('stays off without turns: a Server that does not serve staged patches records nothing', async () => {
    const run = new WorkflowRun(decide as unknown as Definition, staged());
    const result = await run.activate(new History().events);
    assert.equal(marker(result), undefined);
    assert.deepEqual(commands(result).map((command) => command.type), ['schedule_activity']);
    run.dispose();
  });

  test('deprecatePatch() records the same decision', async () => {
    const deprecated = defineWorkflow('test.staged-deprecated', async (ctx) => {
      await ctx.deprecatePatch('change');
      return ctx.activity(work, 'new');
    });
    const run = new Turns(deprecated);
    assert.equal(marker(await run.task({ change: 'active' })), 1);
    run.dispose();
  });

  test('an undeclared id keeps the ordinary behavior', async () => {
    const run = new Turns(decide, staged([]));
    assert.equal(marker(await run.task({})), 1);
    run.dispose();
  });

  test('a committed turn that decided nothing decides nothing on replay either', async () => {
    // The call runs after the turn's last command, so no later record in
    // that turn shows it ran.
    const tail = defineWorkflow('test.staged-tail', async (ctx) => {
      const decisions: boolean[] = [];
      let release!: () => void;
      const poked = new Promise<void>((resolve) => {
        release = resolve;
      });
      ctx.setSignalHandler(poke, () => release());
      const side = poked.then(async () => {
        decisions.push(await ctx.patched('change'));
      });
      await ctx.activity(work, 'slow');
      await side;
      return { decisions, last: await ctx.patched('change') };
    }, { signals: [poke] });
    for (const cold of [false, true]) {
      const run = new Turns(tail);
      await run.task({ change: 'unready' });
      run.history.signal('test.poke');
      assert.equal(marker(await run.task({ change: 'unready' })), undefined);
      run.history.complete(1, 'done');
      const last = await run.task({ change: 'active' }, { cold });
      assert.deepEqual((last as { result?: unknown }).result, { decisions: [false], last: false }, `cold: ${cold}`);
      assert.equal(marker(last), undefined);
      run.dispose();
    }
  });

  test('a decision beside an open wait is sent by the turn that made it', async () => {
    const side = defineWorkflow('test.staged-side', async (ctx) => {
      let release!: () => void;
      const poked = new Promise<void>((resolve) => {
        release = resolve;
      });
      ctx.setSignalHandler(poke, () => release());
      const decision = poked.then(() => ctx.patched('change'));
      await ctx.activity(work, 'slow');
      return decision;
    }, { signals: [poke] });
    const run = new Turns(side);
    await run.task({ change: 'active' });
    run.history.signal('test.poke');
    assert.equal(marker(await run.task({ change: 'active' })), 1);
    run.history.complete(1, 'done');
    const last = await run.task({ change: 'inactive' }, { cold: true });
    assert.equal((last as { result?: unknown }).result, true);
    run.dispose();
  });

  test('a marker a later turn recorded is not taken by an earlier one', async () => {
    const events: HistoryEvent[] = [
      { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
      { sequence: 2, event_type: 'VersionMarkerRecorded', payload: { sequence: 1, change_id: 'change', version: 1, min_supported: -1, max_supported: 1, staged_workflow_patch: true } },
    ];
    const run = new WorkflowRun(decide as unknown as Definition, staged());
    const result = await run.activate(events, undefined, undefined, {
      turns: [
        { turn_sequence: 1, history_start_sequence: 1, history_end_sequence: 1 },
        { turn_sequence: 2, history_start_sequence: 1, history_end_sequence: null },
      ],
    });
    assert.equal(result.outcome, 'nondeterminism');
    run.dispose();
  });

  test('a recorded version outside -1 and 1, or another range, is nondeterministic', async () => {
    for (const payload of [{ version: 2, min_supported: -1, max_supported: 2 }, { version: 1, min_supported: 1, max_supported: 1 }]) {
      const events: HistoryEvent[] = [
        { sequence: 1, event_type: 'WorkflowStarted', payload: {} },
        { sequence: 2, event_type: 'VersionMarkerRecorded', payload: { sequence: 1, change_id: 'change', ...payload } },
      ];
      const result = await replay(decide as unknown as Definition, events, staged());
      assert.equal(result.outcome, 'nondeterminism');
    }
  });

  test("an outcome recorded while a signal's task ran comes after what that task decided", async () => {
    const both = defineWorkflow('test.staged-lease', async (ctx) => {
      const order: string[] = [];
      let release!: () => void;
      const poked = new Promise<void>((resolve) => {
        release = resolve;
      });
      ctx.setSignalHandler(poke, () => release());
      const side = poked.then(async () => {
        order.push(`patched:${await ctx.patched('change')}`);
      });
      await ctx.activity(work, 'slow');
      order.push('activity');
      await ctx.activity(work, 'last');
      await side;
      return order;
    }, { signals: [poke] });
    for (const cold of [false, true]) {
      const run = new Turns(both);
      await run.task({});
      run.history.signal('test.poke');
      // The activity completes while the signal's task is leased.
      assert.equal(marker(await run.task({ change: 'active' }, { during: () => run.history.complete(1, 'done') })), 1);
      const types = run.history.events.map((event) => event.event_type);
      assert.ok(types.indexOf('SignalApplied') < types.indexOf('ActivityCompleted'));
      await run.task({ change: 'inactive' }, { cold });
      run.history.complete(3, 'done');
      const last = await run.task({}, { cold });
      assert.deepEqual((last as { result?: unknown }).result, ['patched:true', 'activity'], `cold: ${cold}`);
      // An exported history replays with the turns of its export.
      const replayed = await replay(both as unknown as Definition, run.history.events, { ...staged(), turns: run.turns });
      assert.deepEqual((replayed as { result?: unknown }).result, ['patched:true', 'activity']);
      assert.deepEqual(replayed.steps, []);
      run.dispose();
    }
  });

  test('getVersion() on the id is refused, before or after patched()', async () => {
    const orders = [
      defineWorkflow('test.staged-mixed', async (ctx) => [await ctx.patched('change'), await ctx.getVersion('change', -1, 1)]),
      defineWorkflow('test.staged-mixed', async (ctx) => [await ctx.getVersion('change', -1, 1), await ctx.patched('change')]),
      defineWorkflow('test.staged-mixed', async (ctx) => {
        await ctx.patched('change');
        await ctx.getVersion('change', -1, 1).catch(() => undefined);
        return 'swallowed';
      }),
    ];
    for (const mixed of orders) {
      const run = new Turns(mixed);
      const result = await run.task({ change: 'active' });
      assert.equal(result.outcome, 'refused');
      assert.equal(result.outcome === 'refused' && result.refusal.kind, 'staged_patch_version_conflict');
      run.dispose();
    }
  });
});

describe('a patch that is staged on the task queue and not declared', () => {
  const undeclared = (): WorkflowRunOptions => staged(['other']);

  for (const [name, call, says] of [
    ['patched()', (ctx: WorkflowContext) => ctx.patched('change'), /^patch "change" is staged on the task queue, .* Add "change" to supportedPatchIds and deploy the worker again/],
    ['deprecatePatch()', (ctx: WorkflowContext) => ctx.deprecatePatch('change'), /Add "change" to supportedPatchIds/],
    ['getVersion()', (ctx: WorkflowContext) => ctx.getVersion('change', 1, 3), /Use ctx\.patched\(\) instead of ctx\.getVersion\(\) for it\. Add "change" to supportedPatchIds/],
  ] as const) {
    test(`${name} stops the task before a step is sent, and the run goes on where the id is declared`, async () => {
      const definition = defineWorkflow('test.staged-undeclared', async (ctx) => {
        const decided = await call(ctx).then(String, () => 'caught');
        return [decided, await ctx.activity(work, 'a')];
      });
      const run = new Turns(definition, undeclared());
      const result = await run.task({ change: 'unready', other: 'unready' });
      assert.equal(result.outcome, 'refused');
      assert.deepEqual(result.steps, []);
      assert.equal(result.outcome === 'refused' && result.refusal.kind, 'staged_patch_undeclared');
      assert.match(result.outcome === 'refused' ? result.refusal.message : '', says);
      run.dispose();

      // The next attempt of the same turn, on a worker that declares it.
      if (name !== 'getVersion()') {
        const declaring = new Turns(definition);
        const [step] = commands(await declaring.task({ change: 'unready' }));
        assert.equal(step?.type, 'schedule_activity');
        declaring.dispose();
      }
    });
  }

  test('an id that is not staged keeps the ordinary marker', async () => {
    const definition = defineWorkflow('test.staged-ordinary', async (ctx) => [await ctx.patched('constructor'), await ctx.patched('change'), await ctx.activity(work, 'a')]);
    const run = new Turns(definition, undeclared());
    const sent = commands(await run.task({ other: 'unready' }));
    assert.deepEqual(
      sent.map((command) => [command.type, command['version']]),
      [['record_version_marker', 1], ['record_version_marker', 1], ['schedule_activity', undefined]],
    );
    run.dispose();
  });
});

describe('a recorded staged patch that is not declared', () => {
  async function recorded(): Promise<Turns> {
    const run = new Turns(decide);
    await run.task({ change: 'active' });
    run.dispose();
    return run;
  }

  test('rejects before any workflow code runs, on a task and on offline replay', async () => {
    const { history, turns } = await recorded();
    // Native marks the event; the scripted history adds the field here.
    const events = history.events.map((event) => (event.event_type === 'VersionMarkerRecorded' ? { ...event, payload: { ...event.payload, staged_workflow_patch: true } } : event));
    let ran = false;
    const spy = defineWorkflow('test.staged-spy', async () => {
      ran = true;
    });
    const unsupported = (error: unknown): boolean => {
      assert.ok(error instanceof UnsupportedWorkflowPatchError);
      assert.deepEqual([error.name, error.changeId, error.recordedVersion], ['UnsupportedWorkflowPatchError', 'change', 1]);
      return true;
    };
    const run = new WorkflowRun(spy as unknown as Definition, staged(['other']));
    await assert.rejects(run.activate(events, { readOnly: true }, undefined, { turns }), unsupported);
    run.dispose();
    await assert.rejects(replay(spy as unknown as Definition, events, staged(['other'])), unsupported);
    assert.equal(ran, false);
    // Without the option, replay() follows the recorded version as for any patch.
    assert.equal((await replay(decide as unknown as Definition, events, options())).outcome, 'open');
  });
});

describe('the options', () => {
  test('stagedPatchIds must be distinct change ids', async () => {
    const started = new History().events;
    for (const ids of [['a', 'a'], [''], [' a'], ['a\0'], 'a' as unknown as string[]]) {
      await assert.rejects(replay(decide as unknown as Definition, started, options({ stagedPatchIds: ids })), TypeError);
    }
  });

  test('turns with a gap, a wrong order or an early open turn are refused', async () => {
    const turn = (turn_sequence: number, history_start_sequence: number, history_end_sequence: number | null): WorkflowTaskTurn => ({ turn_sequence, history_start_sequence, history_end_sequence });
    for (const turns of [
      [turn(2, 1, null)],
      [turn(1, 1, 1), turn(3, 1, null)],
      [turn(1, 1, null), turn(2, 1, null)],
      [turn(1, 5, null)],
      [turn(1, 1, 9)],
      [turn(1, 1, 1), turn(2, 0, null)],
      [null as unknown as WorkflowTaskTurn],
    ]) {
      const run = new WorkflowRun(decide as unknown as Definition, staged());
      await assert.rejects(run.activate(new History().events, undefined, undefined, { turns }), /workflow turn/);
      run.dispose();
    }
  });
});

test('randomized rollouts: warm runs, cold replays and reads agree on every decision', async (t) => {
  const ids = ['a', 'b', 'c', 'd', 'e'];
  const busy = defineWorkflow('test.staged-busy', async (ctx) => {
    const decisions: Record<string, boolean> = {};
    const choose = async (id: string): Promise<boolean> => (decisions[id] = await ctx.patched(id));
    let release!: () => void;
    const poked = new Promise<void>((resolve) => {
      release = resolve;
    });
    let seen = false;
    ctx.setSignalHandler(poke, () => {
      seen = true;
      release();
    });
    const side = poked.then(() => choose('a'));
    if (await choose('b')) {
      await ctx.sideEffect(() => 'token');
    }
    await ctx.all([(m) => m.activity(work, '1'), (m) => m.activity(work, '2')]);
    if (await choose('c')) {
      await ctx.sleep(5);
    }
    await ctx.activity(work, '3');
    await choose('d');
    await ctx.condition('poked', () => seen);
    await side;
    await ctx.activity(work, (await choose('e')) ? '4' : '5');
    return decisions;
  }, { signals: [poke] });
  const states: StagedPatchState[] = ['unready', 'inactive', 'active'];
  let decided = 0;
  let tasks = 0;
  for (let seed = 1; seed <= 400; seed++) {
    const random = prng(seed * 7919);
    const pick = <T>(values: readonly T[]): T => values[Math.floor(random() * values.length)] as T;
    const run = new Turns(busy, staged(ids));
    let signalled = false;
    // Outcomes the script still owes: activities and timers in history without one.
    const pending = (): Array<() => void> => {
      const settled = new Set(run.history.events.filter((event) => /^(ActivityCompleted|TimerFired)$/.test(event.event_type)).map((event) => event.payload['sequence']));
      return run.history.events
        .filter((event) => (event.event_type === 'ActivityScheduled' || event.event_type === 'TimerScheduled') && !settled.has(event.payload['sequence']))
        .map((event) => () => {
          const sequence = event.payload['sequence'] as number;
          if (event.event_type === 'TimerScheduled') {
            run.history.fire(sequence);
          } else {
            run.history.complete(sequence, 'done');
          }
        });
    };
    let last: ActivationResult | undefined;
    for (let guard = 0; guard < 40 && last?.outcome !== 'completed'; guard++) {
      if (last !== undefined) {
        const next = pending();
        if (!signalled && (next.length === 0 || random() < 0.3)) {
          signalled = true;
          run.history.signal('test.poke');
        } else if (next.length > 0) {
          pick(next)();
        }
      }
      last = await run.task(Object.fromEntries(ids.map((id) => [id, pick(states)])), {
        cold: random() < 0.5,
        // An outcome recorded while this task is leased belongs to a later turn.
        during: () => {
          const next = pending();
          if (next.length > 0 && random() < 0.3) {
            pick(next)();
          }
        },
      });
      tasks++;
      const read = await run.read();
      for (const result of [last, read]) {
        assert.ok(result.outcome === 'open' || result.outcome === 'completed', `seed ${seed}: ${JSON.stringify(result)}`);
      }
      // A read can run ahead into an outcome no turn has handled, but it decides no patch.
      assert.equal(marker(read), undefined, `seed ${seed}`);
    }
    assert.equal(last?.outcome, 'completed', `seed ${seed}`);
    const decisions = (last as { result: Record<string, boolean> }).result;
    assert.deepEqual(((await run.read()) as { result?: unknown }).result, decisions, `seed ${seed}`);
    for (const event of run.history.events) {
      if (event.event_type === 'VersionMarkerRecorded') {
        assert.equal(decisions[event.payload['change_id'] as string], event.payload['version'] === 1, `seed ${seed}`);
        decided++;
      }
    }
    run.dispose();
  }
  assert.ok(decided > 400);
  t.diagnostic(`runs=400 tasks=${tasks} recorded_decisions=${decided}`);
});
