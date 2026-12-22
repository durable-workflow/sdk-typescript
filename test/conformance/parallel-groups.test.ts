// The shared parallel-group failure policy fixtures
// (durable-workflow/.github conformance/parallel-groups/fixtures-v1.json).
// Each case's history is replayed through a TypeScript workflow of the same
// shape: ctx.all() for propagate, ctx.all(..., { onFailure: 'cancel_remaining' })
// for cancel_remaining and ctx.allSettled() for settle. Member branches log
// when each member settles, so the test sees which members are still open
// when the group's outcome reaches workflow code.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import {
  type ActivationResult,
  CancelledError,
  ChildWorkflowFailure,
  CodecError,
  decodePayload,
  defineActivity,
  defineWorkflow,
  type DurablePromise,
  fromEnvelope,
  type HistoryEvent,
  type MemberContext,
  type Step,
  toEnvelope,
  type WorkflowContext,
  type WorkflowDefinition,
  WorkflowRun,
  Worker,
} from '../../src/index.ts';
import { FakeServer } from '../worker/fake-server.ts';
import { options } from '../workflow/support.ts';
import { conformanceFixture } from './support.ts';

type Policy = 'propagate' | 'cancel_remaining' | 'settle';

interface FixtureEvent {
  sequence: number;
  event_type: string;
  recorded_at: string;
  payload: Record<string, unknown>;
}

interface Expected {
  continuation: 'pending' | 'failed' | 'completed';
  failure?: null;
  failure_member_index?: number;
  failure_event_sequence?: number;
  clock_event_sequence?: number;
  cancellation_requests?: Array<{ member_index: number; sequence: number }>;
  producer_cancellations?: Array<{ member_index: number; event_type: string; event_sequence: number; request_outcome?: string }>;
  transaction_event_sequences?: number[];
  parent_wakes?: number;
  consumer_cancellation_commands?: unknown[];
  uncancelled_member_indexes?: number[];
  late_sibling_event_sequences?: number[];
  open_member_indexes?: number[];
  outcomes?: Array<{ member_index: number; status: 'completed' | 'failed' }>;
  successor_result?: string;
  successor_clock_event_sequence?: number;
}

interface Case {
  id: string;
  history: FixtureEvent[];
  expected: Expected;
  legacy_binding?: string;
  successor?: { sequence: number; activity_type: string };
}

interface Fixture {
  schema: string;
  capability: {
    descriptor: Record<string, unknown>;
    registration_path: string;
    registration_flag: string;
  };
  cases: Case[];
  refusal_vectors: Array<Record<string, unknown> & { id: string }>;
  registration_claim_vectors: Array<{
    id: string;
    registration?: Record<string, unknown>;
    held_poll_registration?: Record<string, unknown>;
    replacement_registration?: Record<string, unknown>;
    expected: Record<string, unknown>;
  }>;
}

const fixture = conformanceFixture<Fixture>('parallel-groups/fixtures-v1.json');

interface Member {
  index: number;
  kind: 'activity' | 'timer' | 'condition' | 'child';
  payload: Record<string, unknown>;
}

const SCHEDULED: Record<string, Member['kind']> = {
  ActivityScheduled: 'activity',
  TimerScheduled: 'timer',
  ConditionWaitOpened: 'condition',
  ChildWorkflowScheduled: 'child',
};

/** The group's members, in member order, from the events that scheduled them. */
function membersOf(history: readonly FixtureEvent[]): Member[] {
  const members: Member[] = [];
  for (const event of history) {
    const kind = SCHEDULED[event.event_type];
    const index = event.payload['parallel_group_index'];
    if (kind !== undefined && typeof index === 'number' && event.payload['timer_kind'] === undefined) {
      members[index] = { index, kind, payload: event.payload };
    }
  }
  return members;
}

function policyOf(history: readonly FixtureEvent[]): Policy | undefined {
  return history.find((event) => event.payload['parallel_group_index'] !== undefined)?.payload['parallel_group_policy'] as Policy | undefined;
}

/**
 * The late child result `late-child` in two cases. Its string length prefix
 * says 8 bytes where 10 follow, so the codec refuses the frame
 * (`invalid_payload_framing`, 2 trailing bytes); see the test below.
 */
const MALFORMED_LATE_CHILD = 'wwHioz3/VYAiNwoQbGF0ZS1jaGlsZA==';

/**
 * The fixture's history as this binding replays it. The synthetic prefix
 * leaves out a condition wait's definition fingerprint and occurrence id,
 * which a TypeScript condition records (`revision:v1:1` and
 * `ts:condition:v1:<ordinal>`); they are added to ConditionWaitOpened. A
 * malformed late child result is replaced by the well-formed frame of the
 * same string, so the late-sibling checks can run.
 */
function replayable(history: readonly FixtureEvent[], through = Number.POSITIVE_INFINITY): HistoryEvent[] {
  let conditions = 0;
  return history
    .filter((event) => event.sequence <= through)
    .map((event) => {
      const payload = { ...event.payload };
      if (event.event_type === 'ConditionWaitOpened') {
        conditions++;
        payload['condition_definition_fingerprint'] ??= 'revision:v1:1';
        payload['condition_wait_occurrence_id'] ??= `ts:condition:v1:${conditions}`;
      }
      const result = payload['result'] as { blob?: unknown } | undefined;
      if (result?.blob === MALFORMED_LATE_CHILD) {
        payload['result'] = toEnvelope('late-child');
      }
      return { sequence: event.sequence, id: `event-${event.sequence}`, event_type: event.event_type, recorded_at: event.recorded_at, payload };
    });
}

type Status = 'completed' | 'failed' | 'cancelled';

interface Observed {
  continuation: 'not started' | 'pending' | 'failed' | 'completed';
  error?: unknown;
  value?: unknown;
  /** Each member's settlement, in the order workflow code saw them. */
  log: Array<{ index: number; status: Status; value: unknown }>;
  successor?: unknown;
  /** What `ctx.now()` read after the group, and after the successor call. */
  times: string[];
}

function statusOf(error: unknown): Status {
  if (error instanceof CancelledError || (error instanceof ChildWorkflowFailure && error.closedReason === 'cancelled')) {
    return 'cancelled';
  }
  return 'failed';
}

/** A workflow of the case's shape. It records the group's outcome and each member's settlement in `observed`. */
function groupWorkflow(testCase: Case, policy: Policy, observed: Observed): WorkflowDefinition<readonly unknown[], unknown> {
  const members = membersOf(testCase.history);
  return defineWorkflow('conformance.parallel-group', async (ctx: WorkflowContext) => {
    const settled = (index: number) => [
      (value: unknown) => {
        observed.log.push({ index, status: 'completed', value });
        return value;
      },
      (error: unknown) => {
        observed.log.push({ index, status: statusOf(error), value: error });
        throw error;
      },
    ] as const;
    const conditions: Array<[number, DurablePromise<boolean>]> = [];
    const branches = members.map((member) => {
      const payload = member.payload;
      switch (member.kind) {
        case 'activity': {
          const cancellation = (payload['activity'] as Record<string, unknown> | undefined)?.['cancellation_policy'];
          const reference =
            cancellation === 'abandon'
              ? defineActivity(String(payload['activity_type']), { cancellationPolicy: 'abandon', scheduleToCloseTimeout: 60 })
              : defineActivity(String(payload['activity_type']));
          return (m: MemberContext) => m.activity(reference).then(...settled(member.index));
        }
        case 'timer':
          return (m: MemberContext) => m.sleep(payload['delay_seconds'] as number).then(...settled(member.index));
        case 'child': {
          const cancellationPolicy = payload['cancellation_policy'] as 'try_cancel' | 'abandon' | undefined;
          return (m: MemberContext) =>
            m.child(String(payload['child_workflow_type']), cancellationPolicy === undefined ? {} : { cancellationPolicy }).then(...settled(member.index));
        }
        case 'condition': {
          const wait = ctx.condition(String(payload['condition_key']), () => false, { timeout: payload['timeout_seconds'] as number });
          conditions.push([member.index, wait]);
          return wait;
        }
      }
    });
    const group: DurablePromise<unknown> =
      policy === 'settle' ? ctx.allSettled(branches) : ctx.all(branches, policy === 'cancel_remaining' ? { onFailure: 'cancel_remaining' } : {});
    for (const [index, wait] of conditions) {
      const [onFulfilled, onRejected] = settled(index);
      wait.then(onFulfilled, (error: unknown) => {
        try {
          onRejected(error);
        } catch {
          // Logged; the group observes the rejection itself.
        }
      });
    }
    observed.continuation = 'pending';
    try {
      observed.value = await group;
      observed.continuation = 'completed';
    } catch (error) {
      observed.error = error;
      observed.continuation = 'failed';
    }
    observed.times.push(ctx.now().toISOString());
    if (testCase.successor !== undefined) {
      observed.successor = await ctx.activity(defineActivity<[], string>(testCase.successor.activity_type));
      observed.times.push(ctx.now().toISOString());
    }
    return null;
  }) as WorkflowDefinition<readonly unknown[], unknown>;
}

async function activate(testCase: Case, policy: Policy, history: HistoryEvent[]): Promise<{ result: ActivationResult; observed: Observed }> {
  const observed: Observed = { continuation: 'not started', log: [], times: [] };
  // As the worker does, recorded payload envelopes are decoded for the engine.
  const run = new WorkflowRun(groupWorkflow(testCase, policy, observed), options({ decodePayload: (payload) => fromEnvelope(payload) }));
  try {
    return { result: await run.activate(history), observed };
  } finally {
    run.dispose();
  }
}

function commands(steps: readonly Step[]): Array<Record<string, unknown>> {
  return steps.map((step) => {
    assert.equal(step.kind, 'command', `only commands are sent, got ${JSON.stringify(step)}`);
    return step.kind === 'command' ? { type: step.command.type, ...(step.command.type === 'schedule_activity' ? { sequence: step.sequence, activity_type: step.command['activity_type'] } : {}) } : {};
  });
}

/** The commands the consumer may send after the group's outcome: the successor's schedule, then the workflow's completion. None cancels a member. */
function assertNoCancellationCommands(testCase: Case, steps: readonly Step[], atBoundary: boolean): void {
  const sent = commands(steps);
  const expected: Array<Record<string, unknown>> = [];
  if (testCase.successor !== undefined && atBoundary) {
    expected.push({ type: 'schedule_activity', sequence: testCase.successor.sequence, activity_type: testCase.successor.activity_type });
  } else {
    expected.push({ type: 'complete_workflow' });
  }
  assert.deepEqual(sent, expected);
}

function failedMember(observed: Observed): number | undefined {
  return observed.log.find((entry) => entry.status !== 'completed' && entry.value === observed.error)?.index;
}

function openMembers(testCase: Case, observed: Observed): number[] {
  return membersOf(testCase.history)
    .map((member) => member.index)
    .filter((index) => !observed.log.some((entry) => entry.index === index));
}

test('a late child result the fixture encodes with a short length prefix is refused by the codec', () => {
  const blobs = fixture.cases.flatMap((testCase) =>
    testCase.history.map((event) => (event.payload['result'] as { blob?: unknown } | undefined)?.blob).filter((blob) => blob === MALFORMED_LATE_CHILD),
  );
  // Until the fixture is corrected upstream, both copies are refused rather than read as a shorter string.
  for (const blob of blobs) {
    assert.throws(() => decodePayload(blob as string), (error: unknown) => error instanceof CodecError && error.code === 'invalid_payload_framing');
  }
});

test('the vendored fixture is version 1 with the registration descriptor this worker sends', () => {
  assert.equal(fixture.schema, 'durable-workflow.parallel-group-policy-fixtures/v1');
  assert.equal(fixture.capability.registration_path, 'capability_manifest.parallel_group_policies');
  assert.equal(fixture.capability.registration_flag, 'parallel_group_policies');
  assert.equal(fixture.cases.length, 16);
});

describe('parallel-group cases', () => {
  for (const testCase of fixture.cases) {
    const recorded = policyOf(testCase.history);
    if (testCase.legacy_binding !== undefined) {
      // Absence of a policy is the recording binding's legacy behaviour (here
      // Python's list groups). TypeScript has no legacy group: every group it
      // sends records its policy. The case is not applicable, and a replay of
      // that history must not be reinterpreted as explicit propagate.
      test(`${testCase.id}: ${testCase.legacy_binding} legacy history (not applicable) is not reinterpreted as explicit propagate`, async () => {
        assert.equal(recorded, undefined);
        const { result } = await activate(testCase, 'propagate', replayable(testCase.history));
        assert.equal(result.outcome, 'nondeterminism', JSON.stringify(result));
        if (result.outcome === 'nondeterminism') {
          assert.match(result.nondeterminism.message, /parallel_group_policy/);
        }
      });
      continue;
    }
    const policy = recorded as Policy;
    const expected = testCase.expected;
    const last = testCase.history.at(-1)?.sequence ?? 0;
    const times = [expected.clock_event_sequence, expected.successor_clock_event_sequence]
      .filter((sequence) => sequence !== undefined)
      .map((sequence) => new Date(String(testCase.history.find((event) => event.sequence === sequence)?.recorded_at)).toISOString());
    const boundary = expected.transaction_event_sequences?.at(-1) ?? expected.failure_event_sequence ?? last;

    test(`${testCase.id}: at the group's outcome (history through ${boundary}) workflow code sees ${expected.continuation}`, async () => {
      const { result, observed } = await activate(testCase, policy, replayable(testCase.history, boundary));
      assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
      assert.notEqual(result.outcome, 'refused', JSON.stringify(result));
      assert.equal(observed.continuation, expected.continuation);
      if (expected.continuation === 'pending') {
        assert.equal(result.outcome, 'open');
        assert.deepEqual(result.steps, []);
      } else {
        assertNoCancellationCommands(testCase, result.steps, true);
        if (expected.clock_event_sequence !== undefined) {
          assert.deepEqual(observed.times, times.slice(0, 1), 'ctx.now() reads the time of the event that settled the group');
        }
      }
      if (expected.failure_member_index !== undefined) {
        assert.equal(failedMember(observed), expected.failure_member_index, 'the first recorded failure is the group failure');
      }
      if (expected.open_member_indexes !== undefined) {
        assert.deepEqual(openMembers(testCase, observed), expected.open_member_indexes);
      }
      for (const cancellation of expected.producer_cancellations ?? []) {
        const entry = observed.log.find((candidate) => candidate.index === cancellation.member_index);
        if (cancellation.event_type === 'ChildCancellationRequested') {
          // A request asks the child to cancel; it does not close it.
          assert.equal(entry, undefined, `member ${cancellation.member_index} stays open after ${cancellation.event_type}`);
        } else {
          assert.equal(entry?.status, 'cancelled', `member ${cancellation.member_index} is closed by ${cancellation.event_type}`);
        }
      }
      for (const index of expected.uncancelled_member_indexes ?? []) {
        assert.notEqual(observed.log.find((entry) => entry.index === index)?.status, 'cancelled', `member ${index} is not cancelled`);
      }
      if (expected.outcomes !== undefined) {
        const settled = observed.value as Array<PromiseSettledResult<unknown>>;
        assert.deepEqual(
          settled.map((outcome, index) => ({ member_index: index, status: outcome.status === 'fulfilled' ? 'completed' : 'failed' })),
          expected.outcomes,
        );
      }
    });

    if (boundary < last) {
      test(`${testCase.id}: later sibling results change nothing and wake no successor`, async () => {
        const atBoundary = await activate(testCase, policy, replayable(testCase.history, boundary));
        const { result, observed } = await activate(testCase, policy, replayable(testCase.history));
        assert.notEqual(result.outcome, 'nondeterminism', JSON.stringify(result));
        assert.equal(observed.continuation, expected.continuation);
        assert.equal(failedMember(observed), failedMember(atBoundary.observed));
        assertNoCancellationCommands(testCase, result.steps, false);
        assert.deepEqual(observed.times, times);
        for (const sequence of expected.late_sibling_event_sequences ?? []) {
          const event = testCase.history.find((candidate) => candidate.sequence === sequence) as FixtureEvent;
          const index = event.payload['parallel_group_index'] as number;
          assert.ok(
            observed.log.some((entry) => entry.index === index),
            `the late result at ${sequence} settles member ${index} without changing the group's outcome`,
          );
        }
        if (expected.successor_result !== undefined) {
          assert.equal(observed.successor, expected.successor_result);
        }
      });
    }
  }
});

describe('parallel-group refusal vectors', () => {
  const vector = (id: string) => fixture.refusal_vectors.find((candidate) => candidate.id === id) as Record<string, unknown>;
  const a = defineActivity<[], string>('conformance.a');
  const b = defineActivity<[], string>('conformance.b');

  async function firstTask(body: (ctx: WorkflowContext) => Promise<unknown>): Promise<ActivationResult> {
    const run = new WorkflowRun(defineWorkflow('conformance.refusal', body) as WorkflowDefinition<readonly unknown[], unknown>, options());
    try {
      return await run.activate([{ sequence: 1, event_type: 'WorkflowStarted', payload: {} }]);
    } finally {
      run.dispose();
    }
  }

  for (const id of ['unknown-policy', 'null-policy']) {
    test(`${id}: an unknown or null policy is refused before anything is sent`, async () => {
      let refused: unknown;
      const result = await firstTask(async (ctx) => {
        try {
          await ctx.all([(m: MemberContext) => m.activity(a), (m: MemberContext) => m.activity(b)], { onFailure: vector(id)['policy'] as 'propagate' });
        } catch (error) {
          refused = error;
        }
        return null;
      });
      assert.ok(refused instanceof TypeError);
      assert.deepEqual(commands(result.steps), [{ type: 'complete_workflow' }]);
    });
  }

  test('inconsistent-member-policy: every member frame of a group carries the same policy, flat and in its path', async () => {
    for (const policy of ['propagate', 'cancel_remaining', 'settle'] as const) {
      const result = await firstTask(async (ctx) => {
        const members = [ctx.activity(a), ctx.sleep(5), ctx.activity(b)];
        await (policy === 'settle' ? ctx.allSettled(members) : ctx.all(members, { onFailure: policy }));
      });
      assert.equal(result.steps.length, 3);
      for (const step of result.steps) {
        assert.equal(step.kind, 'command');
        const command: Record<string, unknown> = step.kind === 'command' ? step.command : {};
        assert.equal(command['parallel_group_policy'], policy);
        assert.deepEqual(
          (command['parallel_group_path'] as Array<Record<string, unknown>>).map((frame) => frame['parallel_group_policy']),
          [policy],
        );
      }
    }
  });

  test('policy-on-select-frame: a selection frame never carries a policy', async () => {
    assert.equal(vector('policy-on-select-frame')['parallel_group_mode'], 'select');
    const result = await firstTask(async (ctx) => ctx.race({ work: ctx.activity(a), timeout: ctx.sleep(30) }));
    assert.equal(result.steps.length, 2);
    for (const step of result.steps) {
      const command: Record<string, unknown> = step.kind === 'command' ? step.command : {};
      assert.equal(command['parallel_group_mode'], 'select');
      assert.ok(!('parallel_group_policy' in command));
      for (const frame of command['parallel_group_path'] as Array<Record<string, unknown>>) {
        assert.ok(!('parallel_group_policy' in frame));
      }
    }
  });

  test('cancel-remaining-wait-cancellation-member: an activity member that waits for its cancellation is refused before send', async () => {
    assert.equal(vector('cancel-remaining-wait-cancellation-member')['member_cancellation_policy'], 'wait_cancellation_completed');
    const waits = defineActivity<[], string>('conformance.waits', { cancellationPolicy: 'wait_cancellation_completed' });
    const result = await firstTask(async (ctx) => ctx.all([ctx.activity(waits), ctx.activity(b)], { onFailure: 'cancel_remaining' }));
    assert.equal(result.outcome, 'refused');
    assert.deepEqual(result.steps, []);
    if (result.outcome === 'refused') {
      assert.equal(result.refusal.kind, 'unsupported_group_member');
      assert.match(result.refusal.message, /wait_cancellation_completed/);
    }
    // The same member is admitted under propagate and settle.
    for (const policy of ['propagate', 'settle'] as const) {
      const admitted = await firstTask(async (ctx) => {
        const members = [ctx.activity(waits), ctx.activity(b)];
        return policy === 'settle' ? ctx.allSettled(members) : ctx.all(members);
      });
      assert.equal(admitted.steps.length, 2, policy);
    }
  });

  test('cancel-remaining-wait-cancellation-child: a child member that waits for its cancellation is refused before send', async () => {
    assert.equal(vector('cancel-remaining-wait-cancellation-child')['member_kind'], 'child');
    const result = await firstTask(async (ctx) =>
      ctx.all(
        [(m: MemberContext) => m.child('conformance.child', { cancellationPolicy: 'wait_cancellation_completed' }), (m: MemberContext) => m.child('conformance.other')],
        { onFailure: 'cancel_remaining' },
      ),
    );
    assert.equal(result.outcome, 'refused');
    if (result.outcome === 'refused') {
      assert.equal(result.refusal.kind, 'unsupported_group_member');
    }
  });

  test('producer admission and claim vectors are the Server\'s (not applicable to the SDK)', () => {
    // Native admits or refuses a policy when it records the completion
    // (`parallel_group_policy_not_supported`, `recorded: false`) and fences
    // claims by the registered descriptor. It publishes no discovery
    // descriptor for a worker to check before sending.
    const serverSide = ['missing-producer-capability', 'unsupported-selected-policy', 'legacy-replacement-worker'];
    const checked = ['unknown-policy', 'null-policy', 'inconsistent-member-policy', 'policy-on-select-frame', 'cancel-remaining-wait-cancellation-member', 'cancel-remaining-wait-cancellation-child'];
    assert.deepEqual(fixture.refusal_vectors.map((candidate) => candidate.id).sort(), [...serverSide, ...checked].sort());
  });
});

describe('parallel-group registration vectors', () => {
  const POLICIES = ['propagate', 'cancel_remaining', 'settle'];

  /** The README's registration rules, as a producer applies them. Returns the stored descriptor, or null when refused. */
  function admit(body: Record<string, unknown>): { verdict: 'accepted'; stored: Record<string, unknown> | null } | { verdict: 'refused' } {
    const refused = { verdict: 'refused' } as const;
    const flat = body['capabilities'];
    if (!Array.isArray(flat) || flat.some((entry) => typeof entry !== 'string') || 'parallel_group_policies' in body) {
      return refused;
    }
    const manifest = (body['capability_manifest'] ?? {}) as Record<string, unknown>;
    const flag = flat.includes('parallel_group_policies');
    const present = Object.hasOwn(manifest, 'parallel_group_policies');
    if (!flag && !present) {
      return { verdict: 'accepted', stored: null };
    }
    if (flag !== present) {
      return refused;
    }
    const descriptor = manifest['parallel_group_policies'];
    if (descriptor === null || typeof descriptor !== 'object' || Array.isArray(descriptor)) {
      return refused;
    }
    const fields = descriptor as Record<string, unknown>;
    const keys = Object.keys(fields).sort();
    if (keys.join(',') !== 'policies,supported,version' || fields['supported'] !== true || fields['version'] !== 1) {
      return refused;
    }
    const policies = fields['policies'];
    if (
      !Array.isArray(policies) ||
      policies.length === 0 ||
      policies.some((policy) => typeof policy !== 'string' || !POLICIES.includes(policy)) ||
      new Set(policies).size !== policies.length
    ) {
      return refused;
    }
    return { verdict: 'accepted', stored: { supported: true, version: 1, policies: POLICIES.filter((policy) => policies.includes(policy)) } };
  }

  test('the rules agree with every registration vector a JSON reader can tell apart', () => {
    for (const vector of fixture.registration_claim_vectors) {
      if (vector.id === 'registration-version-fractional-number') {
        // JSON.parse reads 1.0 as the integer 1, so JavaScript cannot tell
        // this vector from a valid one. This worker writes the integer 1.
        continue;
      }
      const bodies = vector.registration !== undefined ? [vector.registration] : [vector.held_poll_registration, vector.replacement_registration];
      for (const body of bodies) {
        const outcome = admit(body as Record<string, unknown>);
        assert.equal(outcome.verdict, vector.expected['registration'], vector.id);
        if (outcome.verdict === 'accepted' && vector.expected['stored_descriptor'] !== undefined) {
          assert.deepEqual(outcome.stored, vector.expected['stored_descriptor'], vector.id);
        }
      }
    }
  });

  test('this worker registers the flag and a closed descriptor at capability_manifest.parallel_group_policies', async () => {
    const server = new FakeServer();
    const controller = new AbortController();
    const worker = new Worker({
      endpoint: 'http://server',
      token: 'secret',
      taskQueue: 'q',
      workerId: 'worker-1',
      fetch: server.fetch,
      workflows: [defineWorkflow('conformance.workflow', async () => null)],
    });
    const done = worker.run({ signal: controller.signal });
    try {
      const [registration] = await server.until('/worker/register');
      const body = registration?.body as Record<string, unknown>;
      const outcome = admit(body);
      assert.equal(outcome.verdict, 'accepted');
      assert.deepEqual(outcome.verdict === 'accepted' ? outcome.stored : null, { supported: true, version: 1, policies: POLICIES });
      // Already canonical: the producer stores what the worker sent.
      assert.deepEqual((body['capability_manifest'] as Record<string, unknown>)['parallel_group_policies'], { supported: true, version: 1, policies: POLICIES });
      assert.ok(!JSON.stringify(body).includes('"version":1.0'));
    } finally {
      controller.abort();
      await done;
    }
  });
});
