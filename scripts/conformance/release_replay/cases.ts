// The workflows behind the shared cross-release replay families and the
// reorder-after-restart control. Names, inputs and results follow the Go
// fixture (sdk-go scripts/conformance/release_replay/main.go) case for case,
// so the retained TypeScript set records the same shapes. Each case runs on
// its own task queue.

import { ApplicationFailure } from '@durable-workflow/sdk';
import { implementActivity } from '@durable-workflow/sdk/worker';
import {
  ChildWorkflowFailure,
  DEFAULT_VERSION,
  defineActivity,
  defineSignal,
  defineUpdate,
  defineWorkflow,
} from '@durable-workflow/sdk/workflow';

export interface Input {
  Value: string;
}

export const answer = defineSignal<[Input]>('qualification.release-replay.answer');
export const decide = defineUpdate<[Input], string>('qualification.release-replay.decide');
export const UPDATE_REQUEST_ID = 'recorded-replay-update';
export const PATCH_ID = 'qualification.replay.version-marker';
export const SAGA_FAILURE_TYPE = 'ReleaseReplayChildFailure';

const greet = defineActivity<[Input], string>('qualification.release-replay.greet');
const compensate = defineActivity<[Input], string>('qualification.release-replay.compensate');
const first = defineActivity<[Input], boolean>('fixture.first');
const second = defineActivity<[Input], boolean>('fixture.second');

const singleActivity = defineWorkflow('qualification.release-replay.single-activity', async (ctx, input: Input) => ctx.activity(greet, input));

const signalWait = defineWorkflow(
  'qualification.release-replay.signal-wait',
  async (ctx, _input: Input) => {
    const [value] = await ctx.waitForSignal(answer);
    return value.Value;
  },
  { signals: [answer] },
);

const conditionTimeout = defineWorkflow('qualification.release-replay.condition-timeout', async (ctx, _input: Input) => {
  const ready = await ctx.condition('fixture.ready', () => false, { timeout: 1, revision: 'v1' });
  if (ready) {
    throw new Error('the fixture condition unexpectedly became true');
  }
  return 'timed out';
});

const updateWait = defineWorkflow(
  'qualification.release-replay.update-wait',
  async (ctx, _input: Input) => {
    const state: Input = { Value: '' };
    ctx.setUpdateHandler(decide, (argument) => {
      state.Value += argument.Value;
      return state.Value;
    });
    await ctx.waitForSignal(answer);
    return state.Value;
  },
  { signals: [answer], updates: [decide] },
);

const versionMarker = defineWorkflow(
  'qualification.release-replay.version-marker',
  async (ctx, _input: Input) => {
    const version = await ctx.getVersion(PATCH_ID, DEFAULT_VERSION, 1);
    await ctx.waitForSignal(answer);
    return version === 1 ? 'patched' : 'legacy';
  },
  { signals: [answer] },
);

export const sagaChild = defineWorkflow('qualification.release-replay.saga-child', async (_ctx, _input: Input): Promise<string> => {
  throw new ApplicationFailure('fixture child failed', { type: SAGA_FAILURE_TYPE, nonRetryable: true });
});

/** Each case runs on `qualification-typescript-replay-<case>`; the saga's child on its own queue. */
export function caseQueue(name: string): string {
  return `qualification-typescript-replay-${name}`;
}
export const SAGA_CHILD_QUEUE = `${caseQueue('saga-compensation')}-child`;

const sagaCompensation = defineWorkflow('qualification.release-replay.saga-compensation', async (ctx, input: Input) => {
  try {
    await ctx.child(sagaChild, { args: [input], taskQueue: SAGA_CHILD_QUEUE });
  } catch (error) {
    if (error instanceof ChildWorkflowFailure && error.failureType === SAGA_FAILURE_TYPE) {
      return ctx.activity(compensate, input);
    }
    throw new Error(`expected the recorded child application failure, got ${String(error)}`);
  }
  throw new Error('the fixture child unexpectedly completed');
});

const ordered = defineWorkflow('fixture.ordered', async (ctx, input: Input) => {
  if (!(await ctx.activity(first, input))) {
    await ctx.sleep(1);
    return 'reordered results';
  }
  if (await ctx.activity(second, input)) {
    throw new Error('unexpected second activity result');
  }
  await ctx.sleep(1);
  return 'recorded result order';
});

export const STAGED_PATCH = 'qualification.replay.staged-patch';

/** Reads a staged patch before and after a wait, so a reader decides its branch from history. */
export const stagedPatch = defineWorkflow(
  'qualification.release-replay.staged-patch',
  async (ctx, _input: Input) => {
    const branch = async (): Promise<string> => ctx.activity(greet, { Value: (await ctx.patched(STAGED_PATCH)) ? 'new' : 'old' });
    const before = await branch();
    await ctx.waitForSignal(answer);
    return `${before} ${await branch()}`;
  },
  { signals: [answer] },
);

export interface ReplayCase {
  name: string;
  workflow: typeof singleActivity;
  input: Input;
  result: string;
  /** The writer stops its workflow worker once history holds this event. */
  writerUntil: string;
  /** The event whose sequence is the checkpoint, recorded with no workflow worker running. */
  checkpoint: string;
  /** Recorded after the writer stops: an activity or child completion, an admitted update, or nothing. */
  between: 'activity' | 'child' | 'update' | 'none';
  /** Sent by the reader before it resumes the run. */
  signal?: Input;
  /** Applied by the reader with UPDATE_REQUEST_ID before the signal. */
  update?: Input;
  events: readonly string[];
}

const input: Input = { Value: 'replay' };

export const CASES: Record<string, ReplayCase> = {
  'single-activity': {
    name: 'single-activity', workflow: singleActivity, input, result: 'Hello, replay!',
    writerUntil: 'ActivityScheduled', checkpoint: 'ActivityCompleted', between: 'activity', events: ['ActivityScheduled'],
  },
  'signal-wait': {
    name: 'signal-wait', workflow: signalWait as never, input, result: 'replay signal',
    writerUntil: 'SignalWaitOpened', checkpoint: 'SignalWaitOpened', between: 'none', signal: { Value: 'replay signal' },
    events: ['SignalReceived', 'SignalApplied'],
  },
  'condition-timeout': {
    name: 'condition-timeout', workflow: conditionTimeout as never, input, result: 'timed out',
    writerUntil: 'ConditionWaitOpened', checkpoint: 'ConditionWaitOpened', between: 'none', events: ['TimerScheduled', 'TimerFired'],
  },
  'update-wait': {
    name: 'update-wait', workflow: updateWait as never, input, result: 'replay update',
    writerUntil: 'SignalWaitOpened', checkpoint: 'UpdateAccepted', between: 'update', update: { Value: 'replay update' }, signal: { Value: 'done' },
    events: ['SignalWaitOpened', 'SignalApplied', 'UpdateApplied', 'UpdateCompleted'],
  },
  'version-marker': {
    name: 'version-marker', workflow: versionMarker as never, input, result: 'patched',
    writerUntil: 'SignalWaitOpened', checkpoint: 'VersionMarkerRecorded', between: 'none', signal: { Value: 'replay signal' },
    events: ['SignalWaitOpened', 'SignalApplied'],
  },
  'saga-compensation': {
    name: 'saga-compensation', workflow: sagaCompensation as never, input, result: 'compensated: replay',
    writerUntil: 'ChildWorkflowScheduled', checkpoint: 'ChildRunFailed', between: 'child',
    events: ['ChildWorkflowScheduled', 'ChildRunStarted', 'ActivityScheduled', 'ActivityCompleted'],
  },
  'reordered-activity-results': {
    name: 'reordered-activity-results', workflow: ordered as never, input, result: 'recorded result order',
    writerUntil: 'ActivityScheduled:fixture.second', checkpoint: 'ActivityCompleted:fixture.second', between: 'activity',
    events: ['TimerScheduled', 'TimerFired'],
  },
};

export const FAMILIES = ['single-activity', 'signal-wait', 'condition-timeout', 'update-wait', 'version-marker', 'saga-compensation'] as const;
export const REORDER = 'reordered-activity-results';

/** Every activity the cases call, for the worker that runs them. */
export const activities = [
  implementActivity(greet, async (_ctx, value) => `Hello, ${value.Value}!`),
  implementActivity(compensate, async (_ctx, value) => `compensated: ${value.Value}`),
  implementActivity(first, async (_ctx, _value) => true),
  implementActivity(second, async (_ctx, _value) => false),
];

/** The activities the reorder writer runs before it stops its workflow worker. */
export const firstOnly = [implementActivity(first, async (_ctx, _value) => true)];
