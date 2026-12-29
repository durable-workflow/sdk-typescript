// Random programs with local activities beside conditions, side effects,
// started steps, scopes and shields. Signals arrive, steps end and the run is
// cancelled at random moments, also while a local activity runs and while a
// cancellation is delivered. After every task, a replay of the history has to
// do what the workflow did. DW_PROGRAMS and DW_PROGRAMS_FROM say which seeds run.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import {
  type ActivationResult,
  CancelledError,
  defineActivity,
  defineSignal,
  defineWorkflow,
  type DurablePromise,
  replay,
  type ScopeContext,
  type Step,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
  type WorkflowTaskRoutes,
} from '../../src/index.ts';
import { OutdatedRunError } from '../../src/workflow/engine.ts';
import { prng, stubRoutes } from '../corpus/harness.ts';
import { History, options } from './support.ts';

const PROGRAMS = Number(process.env['DW_PROGRAMS'] ?? 1500);
const FROM = Number(process.env['DW_PROGRAMS_FROM'] ?? 1);

const work = defineActivity<[string], string>('work');
const near = defineActivity<[number], number>('near');
const kid = defineWorkflow('kid', async () => 'kid');
const go = defineSignal<[number]>('go');
const note = defineSignal<[number]>('note');

const PLAIN = ['local', 'local', 'start local', 'start local', 'await started', 'await started', 'start step', 'activity', 'timer', 'child', 'signal', 'race', 'true condition', 'true race', 'counted', 'side effect', 'patched', 'beside', 'beside'] as const;
const KINDS = [...PLAIN, 'scope', 'scope', 'shield', 'shield'] as const;

interface Part {
  readonly kind: (typeof KINDS)[number];
  readonly id: number;
  /** What the part's choices are made of, from 0 to 1. */
  readonly choice: number;
  /** What a scope or a shield runs, before and after the place where a scope may cancel itself. */
  readonly inside: readonly [Part[], Part[]];
}

/** Writes a program: up to `most` parts, with scopes and shields up to `depth` deep. */
function write(random: () => number, depth: number, most: number, next = { id: 0 }): Part[] {
  return Array.from({ length: 1 + Math.floor(random() * most) }, (): Part => {
    const kinds = depth === 0 ? PLAIN : KINDS;
    const kind = kinds[Math.floor(random() * kinds.length)] as Part['kind'];
    const block = kind === 'scope' || kind === 'shield';
    return { kind, id: ++next.id, choice: random(), inside: block ? [write(random, depth - 1, 3, next), write(random, depth - 1, 2, next)] : [[], []] };
  });
}

/** What one run of the workflow's code did, and what it has at hand. */
class Trace {
  readonly seen: unknown[] = [];
  readonly started: Array<DurablePromise<unknown>> = [];
  notes = 0;
}

/** A step that ends in the task that makes it. */
async function instant(root: WorkflowContext, at: WorkflowContext | ScopeContext, which: number, name: string): Promise<unknown> {
  switch (which % 5) {
    case 0:
      return await root.sideEffect(() => 1);
    case 1:
      return await root.patched(name);
    case 2:
      return await at.condition(name, () => true);
    case 3:
      return (await at.race({ ready: at.condition(name, () => true), timer: at.sleep(5) })).key;
    default:
      return await root.getVersion(name, 1, 1);
  }
}

/** A local activity and steps that end at once, side by side. */
async function beside(root: WorkflowContext, at: WorkflowContext | ScopeContext, { id, choice }: Part, trace: Trace): Promise<void> {
  const bits = Math.floor(choice * 100_000);
  const local = async (): Promise<void> => {
    trace.seen.push(['local', await root.localActivity(near, id)]);
    if (bits % 3 === 0) {
      trace.seen.push(['behind it', await instant(root, at, bits % 7, `behind ${id}`)]);
    }
    if (bits % 11 === 0) {
      trace.seen.push(['another', await root.localActivity(near, id)]);
    }
  };
  const other = async (): Promise<void> => {
    trace.seen.push(['instant', await instant(root, at, bits % 8, `beside ${id}`)]);
    if (bits % 4 === 0) {
      trace.seen.push(['one more', await instant(root, at, bits % 9, `more ${id}`)]);
    }
  };
  if (bits % 5 === 0) {
    const started = root.localActivity(near, id).then((value) => trace.seen.push(['local', value]));
    started.catch(() => undefined); // awaited below
    await other();
    await started;
  } else {
    await Promise.all(bits % 2 === 0 ? [local(), other()] : [other(), local()]);
  }
}

async function run(root: WorkflowContext, at: WorkflowContext | ScopeContext, parts: readonly Part[], trace: Trace): Promise<void> {
  const { seen, started } = trace;
  for (const part of parts) {
    const { kind, id, choice } = part;
    seen.push(`${kind} ${id}`);
    switch (kind) {
      case 'local':
        seen.push(await root.localActivity(near, id));
        break;
      case 'start local':
      case 'start step': {
        const step: DurablePromise<unknown> = kind === 'start local' ? root.localActivity(near, id) : choice < 0.5 ? at.activity(work, 'started') : at.sleep(3);
        step.ignore();
        started.push(step);
        break;
      }
      case 'await started':
        seen.push(await (choice < 0.5 ? started.shift() : started.pop()));
        break;
      case 'activity':
        seen.push(await at.activity(work, 'awaited'));
        break;
      case 'timer':
        await at.sleep(1);
        break;
      case 'child':
        seen.push(await at.child(kid));
        break;
      case 'signal':
        seen.push(await at.waitForSignal(go));
        break;
      case 'race':
        seen.push((await at.race({ work: at.activity(work, 'raced'), timer: at.sleep(2) })).key);
        break;
      case 'counted':
        seen.push((await at.race({ ready: at.condition(`counted ${id}`, () => trace.notes >= (choice < 0.5 ? 1 : 2)), timer: at.sleep(4) })).key);
        break;
      case 'true condition':
      case 'true race':
      case 'side effect':
      case 'patched':
        seen.push(await instant(root, at, { 'side effect': 0, patched: 1, 'true condition': 2, 'true race': 3 }[kind], `${kind} ${id}`));
        break;
      case 'beside':
        await beside(root, at, part, trace);
        break;
      case 'shield':
        await root.cancellationShield(async () => {
          await run(root, at, part.inside[0], trace);
          await run(root, at, part.inside[1], trace);
        });
        break;
      case 'scope':
        await cancelledScope(root, part, trace);
        break;
    }
  }
}

/** A scope that may cancel itself, with a cleanup that runs a local activity. */
async function cancelledScope(root: WorkflowContext, { id, choice, inside: [before, after] }: Part, trace: Trace): Promise<void> {
  try {
    await root.cancellationScope(async (scope) => {
      if (choice < 0.3) {
        scope.cancel('enough');
      }
      await run(root, scope, before, trace);
      if (choice >= 0.3 && choice < 0.6) {
        scope.cancel('enough');
      }
      await run(root, scope, after, trace);
    });
  } catch (error) {
    if (!(error instanceof CancelledError) || error.cancellationCause !== null) {
      throw error;
    }
    trace.seen.push('scope cancelled');
    if (choice < 0.45) {
      await root.cancellationShield(async () => {
        trace.seen.push(['cleanup', await root.localActivity(near, id)]);
      });
    }
  }
}

/** The Server's side of one program: what happens beside the workflow, and what its tasks record at once. */
class Outside {
  readonly history = new History({ whole: true });
  readonly #random: () => number;
  #signals = 0;
  #notes = 0;
  #scopes = 0;
  #cancelled = false;
  /** A race is decided only between two tasks. */
  taskRuns = false;

  constructor(random: () => number) {
    this.#random = random;
  }

  cancel(): void {
    if (!this.#cancelled) {
      this.#cancelled = true;
      this.history.requestRunCancellation('stop');
    }
  }

  #running(): Array<{ type: string; sequence: number; group: string | null }> {
    const { events } = this.history;
    const ended = new Set(events.filter(({ event_type }) => /^(Activity|Timer|ChildRun)(Completed|Fired|Cancelled)$/.test(event_type)).map(({ payload }) => payload['sequence']));
    return events
      .filter(({ event_type, payload }) => /^(Activity|Timer|ChildWorkflow)Scheduled$/.test(event_type) && payload['execution_mode'] !== 'local' && payload['timer_kind'] === undefined && !ended.has(payload['sequence']))
      .map(({ event_type, payload }) => ({ type: event_type, sequence: payload['sequence'] as number, group: payload['parallel_group_mode'] === 'select' ? String(payload['parallel_group_id']) : null }))
      .filter(({ group }) => !this.taskRuns || group === null);
  }

  #finish({ type, sequence, group }: { type: string; sequence: number; group: string | null }): void {
    if (type === 'ActivityScheduled') {
      this.history.complete(sequence, 'done');
    } else if (type === 'TimerScheduled') {
      this.history.fire(sequence);
    } else {
      this.history.childCompleted(sequence, 'kid');
    }
    if (group !== null && !this.history.resolved(group)) {
      this.history.resolve(sequence);
    }
  }

  /** Steps end and signals arrive, each with this `chance` of another one behind it. */
  happen(chance: number): void {
    while (this.#random() < chance) {
      const running = this.#running();
      const what = this.#random();
      if (running.length > 0 && what < 0.6) {
        this.#finish(running[Math.floor(this.#random() * running.length)] as (typeof running)[number]);
      } else if (what < 0.8 && this.#signals < 6) {
        this.history.signal('go', [++this.#signals]);
      } else if (this.#notes < 5) {
        this.history.signal('note', [++this.#notes]);
      }
    }
  }

  /** Something that brings the next task. */
  goOn(): void {
    const { length } = this.history.events;
    this.happen(0.5);
    if (this.history.events.length === length) {
      const [next] = this.#running();
      if (next === undefined) {
        this.history.signal('go', [++this.#signals]);
      } else {
        this.#finish(next);
      }
    }
  }

  /** Routes that record what the task sends through them, as the Server does. */
  routes(cancelsMidway: boolean): WorkflowTaskRoutes {
    const { history } = this;
    const deliver = (step: object): { delivered: boolean } => {
      this.happen(0.3);
      history.record([step as Step]);
      return { delivered: true };
    };
    return {
      ...stubRoutes(),
      openScope: (request) => {
        const scope_id = `scope-${++this.#scopes}`;
        history.record([{ kind: 'route', route: 'cancellation-scopes/open', scope_id, ...request } as Step]);
        return { scope_id };
      },
      checkpoint: (request) => {
        let next = request.start_sequence;
        const commands = request.commands.map((command) => ({ sequence: command.type === 'resolve_condition_wait' ? null : next++, command }));
        for (const { command } of commands) {
          assert.ok(command.type !== 'record_local_activity' || command['outcome'] !== undefined, 'a local activity is sent without its outcome');
        }
        history.record([{ kind: 'route', route: 'cancellation-scopes/checkpoint', ...request, commands } as Step]);
      },
      deliverScope: (request) => deliver({ kind: 'route', route: 'cancellation-scopes/deliver', ...request }),
      deliverRunCancellation: (request) => deliver({ kind: 'route', route: 'deliver-cancellation', ...request }),
      recordedSince: (known) => history.events.slice(known),
      runLocalActivity: async (request) => {
        await new Promise((resolve) => setImmediate(resolve));
        this.happen(0.35);
        const before = this.#cancelled;
        if (cancelsMidway && this.#random() < 0.1) {
          this.cancel();
          if (request.shielded !== true && this.#random() < 0.3) {
            return null; // the activity stopped for it
          }
        }
        return {
          outcome: 'completed',
          result: request.arguments[0],
          attempts: [{ attempt_id: 'a1', attempt_number: 1, outcome: 'completed', duration_ms: 1, heartbeats: [] }],
          ...(this.#cancelled && !before && request.shielded !== true ? { cancelled: true } : {}),
        };
      },
    };
  }
}

/** Refused shapes that a program can have by chance. */
const REFUSED = /request_scope_cancellation was called after scope\.cancel\(\)|a durable call was made after the workflow returned|is waiting on .* at once/;

/** Runs one program to its end. Returns how it ended. */
async function check(seed: number): Promise<string> {
  const random = prng(seed);
  const program = write(random, 2, 6);
  const cleanup = write(random, 1, 3);
  let trace = new Trace();
  const definition = defineWorkflow(
    'random',
    async (ctx) => {
      const mine = new Trace();
      trace = mine;
      ctx.setSignalHandler(note, (value) => {
        mine.notes++;
        mine.seen.push(['note', value]);
      });
      try {
        await run(ctx, ctx, program, mine);
      } catch (error) {
        mine.seen.push(['caught', (error as Error).name]);
        await run(ctx, ctx, cleanup, mine);
        throw error;
      }
    },
    { signals: [go, note] },
  ) as WorkflowDefinition<readonly unknown[], unknown>;
  const outside = new Outside(random);
  const { history } = outside;
  const cancelAfter = random() < 0.6 ? Math.floor(random() * 6) : null;
  const routes = outside.routes(cancelAfter !== null);
  let kept: WorkflowRun | null = null;
  const activate = async (start: ReturnType<History['handOut']>): Promise<ActivationResult> => {
    kept ??= new WorkflowRun(definition, options());
    return await kept.activate(history.events.slice(), start, routes);
  };
  const drop = (): void => {
    kept?.dispose();
    kept = null;
  };
  try {
    for (let task = 0; task < 80; task++) {
      const start = history.handOut();
      outside.taskRuns = true;
      let result: ActivationResult;
      try {
        result = await activate(start);
      } catch (error) {
        if (!(error instanceof OutdatedRunError)) {
          throw error;
        }
        drop();
        result = await activate(start);
      }
      if (result.outcome === 'refused' && REFUSED.test(result.refusal.message)) {
        return 'refused';
      }
      assert.ok(result.outcome === 'open' || result.outcome === 'completed' || result.outcome === 'failed', JSON.stringify(result));
      const mine = trace;
      const live = JSON.stringify(mine.seen).slice(0, -1);
      if (random() < 0.4) {
        outside.happen(0.5);
      }
      // The Server refuses the end of a workflow that has an unread signal, and hands out another task.
      const goesOn = result.outcome !== 'open' && history.signalWaits;
      const steps = result.steps.filter((step): step is Extract<Step, { kind: 'command' }> => step.kind === 'command' && !(goesOn && /^(complete|fail)_workflow$/.test(step.command.type)));
      assert.ok(!steps.some(({ command }) => command.type === 'record_local_activity' && command['outcome'] === undefined), 'a local activity is sent without its outcome');
      history.record(steps);
      const again = await replay(definition, history.events);
      const replayed = JSON.stringify(trace.seen).slice(0, -1);
      trace = mine;
      assert.ok(['open', 'completed', 'failed'].includes(again.outcome), JSON.stringify(again));
      // A replay without a worker's routes can stop a little earlier, where a scope opens.
      assert.ok(replayed.startsWith(live) || (result.outcome === 'open' && live.startsWith(replayed)), `task ${task} did ${live}\nand its replay ${replayed}`);
      if (result.outcome !== 'open' && !goesOn) {
        assert.equal(again.outcome, result.outcome);
        return result.outcome;
      }
      if (goesOn || (kept as WorkflowRun | null)?.closed === true || random() < 0.4) {
        drop();
      }
      if (task === cancelAfter) {
        outside.cancel();
      }
      outside.taskRuns = false;
      if (!goesOn) {
        outside.goOn();
      }
    }
  } finally {
    drop();
  }
  return 'endless';
}

test(`${PROGRAMS} random programs with local activities do the same when they are replayed`, async (t) => {
  const ends: Record<string, number> = {};
  for (let seed = FROM; seed < FROM + PROGRAMS; seed++) {
    const end = await check(seed).catch((error: unknown) => {
      throw new Error(`the program of seed ${seed} (DW_PROGRAMS=1 DW_PROGRAMS_FROM=${seed}): ${(error as Error).message}`, { cause: error });
    });
    ends[end] = (ends[end] ?? 0) + 1;
  }
  t.diagnostic(JSON.stringify(ends));
  assert.equal(ends['endless'], undefined);
  assert.ok((ends['completed'] ?? 0) > PROGRAMS / 2 && (ends['failed'] ?? 0) > PROGRAMS / 20 && (ends['refused'] ?? 0) < PROGRAMS / 50, JSON.stringify(ends));
});
