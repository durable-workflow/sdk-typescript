// The causes of an activity's failure, with the shared vector
// conformance/failures/activity-failure-causes-v1.json: what a worker sends to
// a Server that takes them, and what workflow code in another worker catches.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { type ActivityFailureCause, ActivityFailure, ApplicationFailure, defineActivity, defineWorkflow, encodeArguments, FailureCause, implementActivity, Worker } from '../../src/index.ts';
import { CAUSE_LIMITS, causeLimits, failureCauses } from '../../src/failure.ts';
import { WorkflowTestEnvironment } from '../../src/testing/index.ts';
import { activityTask, FakeServer } from '../worker/fake-server.ts';
import { conformanceFixture } from './support.ts';

const { causes, encoded_causes_bytes: size } = conformanceFixture<{ causes: ActivityFailureCause[]; encoded_causes_bytes: number }>('failures/activity-failure-causes-v1.json');
const DESCRIPTOR = { version: 1, ...CAUSE_LIMITS };
const post = defineActivity<[], string>('ledger.post', { retryPolicy: { maxAttempts: 1 } });

/** A failure over `chain`, the immediate cause first. */
function failure(chain: readonly ActivityFailureCause[], last?: unknown): ApplicationFailure {
  const cause = chain.reduceRight<unknown>((below, { type, message }) => new FailureCause(message, { type, cause: below }), last);
  return new ApplicationFailure('The ledger limit was exceeded', { type: 'ledger.limit_exceeded', cause });
}

/** The failure reports a worker sends for an activity that throws `error`. */
async function reports(error: Error, descriptor: unknown, refusal?: { status: number; reason: string }, warnings: string[] = []): Promise<Record<string, unknown>[]> {
  const server = new FakeServer();
  server.capabilities = descriptor === undefined ? {} : { activity_failure_cause_chain: descriptor };
  server.activityTasks.push(activityTask({ id: 'x', type: 'ledger.post', arguments: encodeArguments([]) }));
  if (refusal !== undefined) {
    server.handlers.set('/fail', (body) => ('causes' in (body['failure'] as object) ? { status: refusal.status, body: { reason: refusal.reason, recorded: false } } : undefined));
  }
  const shutdown = new AbortController();
  const worker = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', fetch: server.fetch, logger: { warn: (message) => warnings.push(message) }, activities: [implementActivity(post, () => Promise.reject(error))] });
  const done = worker.run({ signal: shutdown.signal });
  await server.until('/fail', refusal === undefined ? 1 : 2);
  shutdown.abort();
  await done;
  return server.calls('/fail').map((call) => call.body['failure'] as Record<string, unknown>);
}

describe('the causes of an activity failure', () => {
  test('are sent in order to a Server that takes them, and decide nothing', async () => {
    const [report, ...more] = await reports(new Error('wrapped', { cause: failure(causes) }), DESCRIPTOR);
    assert.deepEqual(report, { type: 'ledger.limit_exceeded', message: 'The ledger limit was exceeded', non_retryable: false, causes });
    assert.equal(new TextEncoder().encode(JSON.stringify(report?.['causes'])).length, size);
    assert.deepEqual(more, []);
  });

  for (const descriptor of [undefined, null, true, { ...DESCRIPTOR, version: 2 }, { ...DESCRIPTOR, max_causes: 0 }, { version: 1 }]) {
    test(`are left out for a Server that says ${JSON.stringify(descriptor)}`, async () => {
      const warnings: string[] = [];
      assert.equal('causes' in ((await reports(failure(causes), descriptor, undefined, warnings))[0] as object), false);
      assert.equal(warnings.filter((message) => message.includes('DW_ACTIVITY_FAILURE_CAUSES_ENABLED')).length, 1);
    });
  }

  for (const [status, reason] of [
    [409, 'activity_failure_causes_reader_unavailable'],
    [422, 'invalid_activity_failure_causes'],
  ] as const) {
    test(`are left out after ${status} ${reason}, and the failure still arrives`, async () => {
      const [first, second, ...more] = await reports(failure(causes), DESCRIPTOR, { status, reason });
      const { causes: sent, ...rest } = first ?? {};
      assert.deepEqual(sent, causes);
      assert.deepEqual(second, rest);
      assert.deepEqual(more, []);
    });
  }

  test('of an ordinary error are no reason to warn', async () => {
    const warnings: string[] = [];
    await reports(new Error('wrapped', { cause: new Error('below') }), undefined, undefined, warnings);
    assert.equal(warnings.some((message) => message.includes('CAUSES')), false);
  });

  test('end at the first that the Server would refuse, and are never cut', () => {
    const [busy, reset] = causes as [ActivityFailureCause, ActivityFailureCause];
    const listed = (chain: readonly ActivityFailureCause[], last?: unknown, limits = CAUSE_LIMITS): number => failureCauses(failure(chain, last), limits).length;
    for (const refused of [{ type: '', message: 'm' }, { type: 't', message: ' \u00a0\n' }, { type: 't', message: 'a\0b' }, { type: 't', message: 'a\ud800b' }, { type: 'ä'.repeat(65), message: 'm' }, { type: 't', message: 'x'.repeat(2049) }]) {
      assert.equal(listed([busy, refused, reset]), 1);
    }
    assert.equal(listed([{ type: 'ä'.repeat(64), message: 'x'.repeat(2048) }]), 1);
    assert.equal(listed(Array.from({ length: 9 }, () => busy)), 8);
    assert.equal(listed(Array.from({ length: 8 }, () => ({ type: 't', message: '"'.repeat(2048) }))), 3);
    assert.equal(listed(causes, undefined, { ...CAUSE_LIMITS, max_encoded_bytes: size - 1 }), 1);
    assert.equal(listed([busy], new Error('a local detail', { cause: new FailureCause('m', { type: 't' }) })), 1);
    assert.deepEqual(failureCauses(new FailureCause('m', { type: 't' }), CAUSE_LIMITS), []);
    const loop = new FailureCause('m', { type: 't' });
    loop.cause = loop;
    assert.equal(listed([], loop), 8);
    assert.equal(causeLimits({ ...DESCRIPTOR, max_causes: 99 })?.max_causes, 8);
  });

  test('reach workflow code, and a failure without any has an empty list', async () => {
    const observe = defineWorkflow('ledger.observe', async (ctx) => {
      const seen: unknown[] = [];
      for (let call = 0; call < 2; call++) {
        await ctx.activity(post).catch((error: unknown) => seen.push((error as ActivityFailure).causes));
      }
      return seen;
    });
    const env = new WorkflowTestEnvironment({ workflows: [observe] });
    let calls = 0;
    env.mockActivity(post, () => {
      throw failure(calls++ === 0 ? causes : []);
    });
    assert.deepEqual(await (await env.start(observe)).result(), [causes, []]);
  });
});
