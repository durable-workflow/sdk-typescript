// The workflows of the recorded replay fixtures in this directory. The live
// suite (test/integration) runs them against a real Native Server and can
// write the fixtures; test/workflow/replay-fixtures.test.ts replays them.

import { ActivityFailure, ApplicationFailure, CancelledError, ChildWorkflowFailure, defineActivity, defineSignal, defineWorkflow, SagaCompensationFailed, withActivityOptions } from '../../../../src/index.ts';

export const echo = defineActivity<[number], number>('it.identity.echo');

/** Logs, runs an activity and a timer, continues as new once, and returns its identity. */
export const chain = defineWorkflow('it.identity.chain', async (ctx, round: number) => {
  ctx.logger.info('round', { round });
  const echoed = await ctx.activity(echo, round);
  await ctx.sleep(1);
  ctx.logger.info('echoed', { echoed });
  if (round < 2) {
    await ctx.continueAsNew([round + 1]);
  }
  return { workflowId: ctx.workflowId, runId: ctx.runId, round };
});

export const ping = defineSignal<[string]>('it.external.ping');

/** Waits for one `ping` and returns its value. */
export const receiver = defineWorkflow(
  'it.external.receiver',
  async (ctx) => {
    const [value] = await ctx.waitForSignal(ping);
    return value;
  },
  { signals: [ping] },
);

/**
 * Signals `target` (delivered), a workflow id that does not exist
 * (`target_not_found`) and itself (`rejected` / `self_target`), logging
 * each outcome, and returns the three results.
 */
export const sender = defineWorkflow('it.external.sender', async (ctx, target: string) => {
  const delivered = await ctx.signalExternalWorkflow(target, ping, 'from-sender');
  ctx.logger.info('delivered', { outcome: delivered.outcome });
  const missing = await ctx.signalExternalWorkflow(`${target}-missing`, ping, 'nobody');
  ctx.logger.info('missing', { outcome: missing.outcome });
  const self = await ctx.signalExternalWorkflow(ctx.workflowId, ping, 'me');
  ctx.logger.info('self', { outcome: self.outcome });
  return { delivered, missing, self };
});

/** Counts the calls for a key in the worker's process: the run number of a child that calls it once per run. */
export const childAttempt = defineActivity<[string], number>('it.child-retry.attempt');

/**
 * A child that fails or succeeds by `mode`: `once` fails its first run and
 * succeeds on the retry, `always` always fails, `fatal` fails with type
 * `FatalError` (which the parent's policy lists as non-retryable), and
 * `flagged` fails with a non-retryable `ApplicationFailure`.
 */
export const flakyChild = defineWorkflow('it.child-retry.flaky', async (ctx, mode: string) => {
  const attempt = await ctx.activity(childAttempt, ctx.workflowId);
  if (mode === 'once' && attempt > 1) {
    return { attempt, runId: ctx.runId };
  }
  if (mode === 'fatal') {
    throw new ApplicationFailure(`fatal on run ${attempt}`, { type: 'FatalError' });
  }
  if (mode === 'flagged') {
    throw ApplicationFailure.nonRetryable(`stopped on run ${attempt}`, 'Stopped');
  }
  throw new ApplicationFailure(`run ${attempt} failed`, { type: 'Flaky' });
});

function childOutcome(error: unknown): Record<string, unknown> {
  if (!(error instanceof ChildWorkflowFailure)) {
    throw error;
  }
  return { message: error.message, failureType: error.failureType, nonRetryable: error.nonRetryable, childWorkflowId: error.childWorkflowId, childRunId: error.childRunId };
}

/**
 * Starts four children under retry policies: one that succeeds on its
 * retry, one that exhausts its two attempts, and one each that fails with a
 * listed non-retryable type and a non-retryable flag. Returns each outcome.
 */
export const retryingParent = defineWorkflow('it.child-retry.parent', async (ctx) => {
  const policy = { maxAttempts: 3, backoffSeconds: [1], nonRetryableErrorTypes: ['FatalError'] };
  const recovered = await ctx.child(flakyChild, { args: ['once'], workflowId: `${ctx.workflowId}-once`, retryPolicy: policy });
  const exhausted = await ctx.child(flakyChild, { args: ['always'], workflowId: `${ctx.workflowId}-always`, retryPolicy: { maxAttempts: 2, backoffSeconds: [1] } }).then(
    () => null,
    childOutcome,
  );
  const fatal = await ctx.child(flakyChild, { args: ['fatal'], workflowId: `${ctx.workflowId}-fatal`, retryPolicy: policy }).then(() => null, childOutcome);
  const flagged = await ctx.child(flakyChild, { args: ['flagged'], workflowId: `${ctx.workflowId}-flagged`, retryPolicy: policy }).then(() => null, childOutcome);
  return { recovered, exhausted, fatal, flagged };
});

/** A forward step of the saga fixture: returns `done:<name>`, or fails non-retryably when `fail` is set. */
export const sagaStep = defineActivity<[string, boolean], string>('it.saga.step');
/** A compensation of the saga fixture: returns `undone:<target>`, or fails non-retryably when `fail` is set. */
export const sagaUndo = defineActivity<[string, boolean], string>('it.saga.undo');

/**
 * Books a flight, a hotel and a car, registering a compensation after each
 * (the car's as a named function), then fails to charge. The saga undoes
 * the car, the hotel and the flight in that order; with
 * `failHotelUndo`, the hotel's compensation fails and the flight's never
 * runs. Returns what the saga reported.
 */
export const sagaTrip = defineWorkflow('it.saga.trip', async (ctx, failHotelUndo: boolean) => {
  const saga = ctx.saga();
  try {
    return await saga.run(async (trip) => {
      const flight = await ctx.activity(sagaStep, 'flight', false);
      trip.addCompensation(sagaUndo, flight, false);
      const hotel = await ctx.activity(sagaStep, 'hotel', false);
      trip.addCompensation(sagaUndo, hotel, failHotelUndo);
      const car = await ctx.activity(sagaStep, 'car', false);
      trip.addCompensation('release-car', (root) => root.activity(sagaUndo, car, false));
      await ctx.activity(sagaStep, 'charge', true);
      return { outcome: 'booked' };
    });
  } catch (error) {
    if (error instanceof SagaCompensationFailed) {
      const initiating = error.initiatingFailure as ActivityFailure;
      const compensation = error.compensationFailure as ActivityFailure;
      return {
        outcome: 'compensation_failed',
        compensationName: error.compensationName,
        compensationActivityType: error.compensationActivityType,
        compensationRegistrationOrder: error.compensationRegistrationOrder,
        initiating: initiating.message,
        compensation: compensation.message,
        message: error.message,
      };
    }
    if (error instanceof ActivityFailure) {
      return { outcome: 'compensated', initiating: error.message, failureType: error.failureType };
    }
    throw error;
  }
});

export const prepareOrder = defineActivity<[string], string>('it.redrive.prepare');
export const chargeOrder = defineActivity<[string], string>('it.redrive.charge', { retryPolicy: { maxAttempts: 1 } });

/**
 * Prepares an order, records a side effect and a version marker, sleeps a
 * second and charges the order. Defined with a revision, so Native records
 * its fingerprint at start and can redrive a run whose charge failed: the
 * redriven run reuses the prepared result, the side effect, the marker and
 * the fired timer, and charges again.
 */
export const redriveOrder = defineWorkflow(
  'it.redrive.order',
  async (ctx, id: string) => {
    ctx.logger.info('preparing', { id });
    const prepared = await ctx.activity(prepareOrder, id);
    const token = await ctx.sideEffect(() => `token-${id}`);
    const pricing = await ctx.getVersion('it.redrive.pricing', 1, 2);
    await ctx.sleep(1);
    ctx.logger.info('charging', { prepared });
    const charged = await ctx.activity(chargeOrder, prepared);
    return { prepared, token, pricing, charged };
  },
  { revision: 'r1' },
);

/**
 * Keeps a deprecated patch's change point, reads the Server's history
 * budget twice around an activity, and returns the budgets with the schedule
 * fire that started the run.
 */
export const scheduledBudget = defineWorkflow('it.versioning.scheduled', async (ctx) => {
  await ctx.deprecatePatch('it-versioning-deprecated');
  const before = await ctx.historyBudget();
  await ctx.activity(echo, 1);
  const after = await ctx.historyBudget();
  return { origin: ctx.scheduleOrigin(), before, after };
});

export const cleanupStep = defineActivity<[string], string>('it.timeout.cleanup-step');

/**
 * Waits past its work deadline. The timeout cleanup interrupts the timer;
 * the workflow runs a cleanup activity and lets the interruption escape, so
 * the Server records the cleanup as completed.
 */
export const timeoutCleanup = defineWorkflow('it.timeout.cleanup', async (ctx) => {
  try {
    await ctx.sleep(3600);
    return 'not interrupted';
  } catch (error) {
    if (!(error instanceof CancelledError) || error.cancellationCause !== 'timeout') {
      throw error;
    }
    ctx.logger.info('cleaning up', { cause: error.cancellationCause });
    await ctx.activity(cleanupStep, 'released');
    throw error;
  }
});

/** One received message as the stream fixtures return it. */
type Received = { position: number; messageId: string; args: readonly unknown[] };

/**
 * Receives messages of stream `orders` three at a time until it holds
 * `wanted`. With `continueAt`, the first run continues as new once it holds
 * that many, passing what it received; the next run receives the rest.
 */
export const streamConsumer = defineWorkflow('it.streams.consumer', async (ctx, wanted: number, continueAt: number, seen: Received[]) => {
  const stream = ctx.messageStream('orders');
  const received = [...seen];
  while (received.length < wanted) {
    for (const message of await stream.receive(3)) {
      received.push({ position: message.position, messageId: message.messageId, args: message.args });
    }
    if (continueAt > 0 && seen.length === 0 && received.length >= continueAt && received.length < wanted) {
      return ctx.continueAsNew([wanted, 0, received]);
    }
  }
  return received;
});

/** Activity step run inside a worker session for the worker-sessions replay fixture. */
export const sessionStep = defineActivity<[string], string>('it.session.replay-step');

/**
 * Runs two sequential activities pinned to one worker session derived from the
 * workflow id, with capability requirements, and returns both results.
 */
export const sessionPipeline = defineWorkflow('it.session.pipeline', async (ctx, tag: string) => {
  const pinned = withActivityOptions(sessionStep, {
    scheduleToStartTimeout: 10,
    workerSession: {
      id: `replay-sess-${ctx.workflowId}`,
      requirements: ['gpu:l4'],
      leaseSeconds: 60,
      ttlSeconds: 600,
    },
  });
  ctx.logger.info('session pipeline start', { tag });
  const loaded = await ctx.activity(pinned, `load:${tag}`);
  const inferred = await ctx.activity(pinned, `infer:${loaded}`);
  return { loaded, inferred };
});

export const checkoutStep = defineActivity<[string], string>('it.staged.checkout-step');
export const confirmCheckout = defineSignal<[string]>('it.staged.confirm');

/** The change id of {@link stagedCheckout}'s staged patch. */
export const CHECKOUT_PATCH = 'checkout-v2';

/**
 * Takes the staged patch's branch, runs an activity on it, waits for a
 * signal and asks for the decision again, which must not change.
 */
export const stagedCheckout = defineWorkflow(
  'it.staged.checkout',
  async (ctx) => {
    const patched = await ctx.patched(CHECKOUT_PATCH);
    const step = await ctx.activity(checkoutStep, patched ? 'new' : 'old');
    const [by] = await ctx.waitForSignal(confirmCheckout);
    const again = await ctx.patched(CHECKOUT_PATCH);
    return { step, by, patched, again };
  },
  { signals: [confirmCheckout] },
);
