import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { describe, test } from 'node:test';

import { HttpTransport, ServerError } from '../../src/index.ts';
import { fillUnresolved, restoreCapabilities } from '../../src/transport/capabilities-digest.ts';

const HEADER = 'X-Durable-Workflow-Server-Capabilities-Digest';

function digestOf(capabilities: Record<string, unknown>): string {
  return `sha256:${createHash('sha256').update(JSON.stringify(capabilities)).digest('hex')}`;
}

const first = { supported_workflow_task_commands: ['schedule_activity'], activity_heartbeat_resume: { supported: true } };
const second = { supported_workflow_task_commands: ['schedule_activity', 'signal_external_workflow'], activity_heartbeat_resume: { supported: true } };
const D1 = digestOf(first);
const D2 = digestOf(second);

interface Call {
  path: string;
  digest: string | undefined;
}

/** A fetch that records each request's digest header and answers from `answer`. */
function server(answer: (call: Call, index: number) => Response | Promise<Response>): { fetch: (url: string, init: RequestInit) => Promise<Response>; calls: Call[] } {
  const calls: Call[] = [];
  return {
    calls,
    fetch: async (url, init) => {
      const call = { path: new URL(url).pathname.replace(/^\/api/, ''), digest: (init.headers as Record<string, string>)[HEADER] };
      calls.push(call);
      return answer(call, calls.length - 1);
    },
  };
}

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

/** How a Server that supports the header answers `capabilities` to a request that sent `sent`. */
function elided(capabilities: Record<string, unknown>, sent: string | undefined): unknown {
  const digest = digestOf(capabilities);
  if (sent === undefined) {
    return capabilities;
  }
  return sent === digest ? digest : { ...capabilities, digest };
}

function transport(fetch: (url: string, init: RequestInit) => Promise<Response>): HttpTransport {
  return new HttpTransport({ endpoint: 'http://server', fetch });
}

const poll = { plane: 'worker', body: { worker_id: 'w' } } as const;

describe('Capabilities digest', () => {
  test('worker requests send none, learn the tagged copy, then send its digest and read the full object back', async () => {
    const fake = server((call) => json({ task: null, poll_status: 'empty', server_capabilities: elided(first, call.digest) }));
    const subject = transport(fake.fetch);
    const registered = await subject.request('register worker', '/worker/register', poll);
    const polled = await subject.request('poll workflow tasks', '/worker/workflow-tasks/poll', poll);
    const again = await subject.request('poll workflow tasks', '/worker/workflow-tasks/poll', poll);
    assert.deepEqual(fake.calls.map((call) => call.digest), ['none', D1, D1]);
    assert.deepEqual(registered['server_capabilities'], first, 'the digest member is removed');
    assert.deepEqual(polled['server_capabilities'], first);
    assert.deepEqual(again['server_capabilities'], first);
    assert.notEqual(polled['server_capabilities'], again['server_capabilities'], 'each answer gets its own object');
    assert.deepEqual(Object.keys(polled), ['task', 'poll_status', 'server_capabilities'], 'members keep the order the Server wrote');
  });

  test('only worker-plane JSON requests send the header', async () => {
    const fake = server(() => json({ ok: true }));
    const subject = transport(fake.fetch);
    await subject.request('describe', '/workflows/x', { plane: 'control' });
    await subject.exchange('fetch payload', '/payloads/x', { method: 'GET', plane: 'worker' });
    await subject.request('heartbeat', '/worker/heartbeat', poll);
    assert.deepEqual(fake.calls.map((call) => call.digest), [undefined, undefined, 'none']);
  });

  test('a Server that ignores the header answers in full, and the answer is read unchanged', async () => {
    const fake = server(() => json({ outcome: 'ok', server_capabilities: first }));
    const subject = transport(fake.fetch);
    for (let index = 0; index < 3; index++) {
      const answer = await subject.request('heartbeat', '/worker/heartbeat', poll);
      assert.deepEqual(answer, { outcome: 'ok', server_capabilities: first });
    }
    assert.deepEqual(fake.calls.map((call) => call.digest), ['none', 'none', 'none']);
  });

  test('changed capabilities are learned from a tagged copy and used for later requests', async () => {
    let current: Record<string, unknown> = first;
    const fake = server((call) => json({ outcome: 'ok', server_capabilities: elided(current, call.digest) }));
    const subject = transport(fake.fetch);
    await subject.request('register worker', '/worker/register', poll);
    current = second;
    const changed = await subject.request('poll', '/worker/workflow-tasks/poll', poll);
    const after = await subject.request('poll', '/worker/workflow-tasks/poll', poll);
    assert.deepEqual(fake.calls.map((call) => call.digest), ['none', D1, D2]);
    assert.deepEqual(changed['server_capabilities'], second);
    assert.deepEqual(after['server_capabilities'], second);
  });

  test('each answer resolves against the digest its own request sent, across overlapping requests', async () => {
    let releaseLongPoll: () => void = () => undefined;
    const longPollAnswered = new Promise<void>((resolve) => {
      releaseLongPoll = resolve;
    });
    let current: Record<string, unknown> = first;
    const fake = server(async (call, index) => {
      if (index === 1) {
        // A long poll sent under D1, answered after the worker learned D2.
        await longPollAnswered;
        return json({ task: null, server_capabilities: elided(first, call.digest) });
      }
      return json({ outcome: 'ok', server_capabilities: elided(current, call.digest) });
    });
    const subject = transport(fake.fetch);
    await subject.request('register worker', '/worker/register', poll);
    const longPoll = subject.request('poll', '/worker/workflow-tasks/poll', poll);
    current = second;
    const completion = await subject.request('complete', '/worker/activity-tasks/a/complete', poll);
    releaseLongPoll();
    const late = await longPoll;
    const next = await subject.request('poll', '/worker/workflow-tasks/poll', poll);
    assert.deepEqual(fake.calls.map((call) => call.digest), ['none', D1, D1, D2]);
    assert.deepEqual(completion['server_capabilities'], second);
    assert.deepEqual(late['server_capabilities'], first, 'the late answer names the pair its request was sent with');
    assert.deepEqual(next['server_capabilities'], second);
  });

  test('before Native 3.72.0, a digest it cannot resolve keeps the answer, takes cluster/info server_capabilities, and starts again from none', async () => {
    const fake = server((call) => {
      if (call.path === '/cluster/info') {
        return json({ worker_protocol: { server_capabilities: second } });
      }
      if (call.path.endsWith('/complete')) {
        return json({ outcome: 'completed', next_task: { task_id: 't2' }, server_capabilities: D2 });
      }
      return json({ outcome: 'ok', server_capabilities: elided(first, call.digest) });
    });
    const subject = transport(fake.fetch);
    await subject.request('register worker', '/worker/register', poll);
    const completion = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll);
    await subject.request('heartbeat', '/worker/heartbeat', poll);
    assert.deepEqual(completion, { outcome: 'completed', next_task: { task_id: 't2' }, server_capabilities: second });
    assert.deepEqual(fake.calls.map((call) => `${call.path} ${call.digest}`), [
      `/worker/register none`,
      `/worker/workflow-tasks/t1/complete ${D1}`,
      '/cluster/info undefined',
      '/worker/heartbeat none',
    ]);
  });

  test('against Native 3.72.0 and later, an unresolved digest takes cluster/info answer_capabilities, not the full set', async () => {
    const full = { ...second, workflow_task_turns: { supported: true, minimum_protocol_version: '1.24' } };
    const answerCapabilities = { ...second, avro_json_workflow_task_responses_v2: { version: 2 } };
    const fake = server((call) => {
      if (call.path === '/cluster/info') {
        // A digest other than the one the answer named: substitute, then forget.
        return json({ worker_protocol: { server_capabilities: full, answer_capabilities: answerCapabilities, answer_capabilities_digest: D1 } });
      }
      if (call.path.endsWith('/complete')) {
        return json({ outcome: 'completed', server_capabilities: D2 });
      }
      return json({ outcome: 'ok', server_capabilities: elided(first, call.digest) });
    });
    const subject = transport(fake.fetch);
    await subject.request('register worker', '/worker/register', poll);
    const completion = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll);
    await subject.request('heartbeat', '/worker/heartbeat', poll);
    assert.deepEqual(completion, { outcome: 'completed', server_capabilities: answerCapabilities });
    assert.deepEqual(fake.calls.map((call) => `${call.path} ${call.digest}`), [
      `/worker/register none`,
      `/worker/workflow-tasks/t1/complete ${D1}`,
      '/cluster/info undefined',
      '/worker/heartbeat none',
    ]);
  });

  test('when cluster/info names the unresolved digest for its answer capabilities, that pair is held', async () => {
    const full = { ...second, workflow_task_turns: { supported: true, minimum_protocol_version: '1.24' } };
    const fake = server((call) => {
      if (call.path === '/cluster/info') {
        return json({ worker_protocol: { server_capabilities: full, answer_capabilities: second, answer_capabilities_digest: D2 } });
      }
      if (call.path.endsWith('/complete')) {
        return json({ outcome: 'completed', server_capabilities: D2, workflow_poll: { answer: { task: null, server_capabilities: D2 } } });
      }
      return json({ outcome: 'ok', server_capabilities: elided(call.path === '/worker/register' ? first : second, call.digest) });
    });
    const subject = transport(fake.fetch);
    await subject.request('register worker', '/worker/register', poll);
    const completion = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll);
    const heartbeat = await subject.request('heartbeat', '/worker/heartbeat', poll);
    assert.deepEqual(completion, { outcome: 'completed', server_capabilities: second, workflow_poll: { answer: { task: null, server_capabilities: second } } });
    assert.deepEqual(heartbeat['server_capabilities'], second);
    assert.deepEqual(fake.calls.map((call) => `${call.path} ${call.digest}`), [
      `/worker/register none`,
      `/worker/workflow-tasks/t1/complete ${D1}`,
      '/cluster/info undefined',
      `/worker/heartbeat ${D2}`,
    ]);
  });

  test('a malformed answer_capabilities_digest is not held, and the object still stands in', async () => {
    const fake = server((call) => {
      if (call.path === '/cluster/info') {
        return json({ worker_protocol: { server_capabilities: { full: true }, answer_capabilities: second, answer_capabilities_digest: D2.toUpperCase() } });
      }
      return json({ outcome: 'completed', server_capabilities: call.path.endsWith('/complete') ? D2 : elided(second, call.digest) });
    });
    const subject = transport(fake.fetch);
    const completion = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll);
    await subject.request('heartbeat', '/worker/heartbeat', poll);
    assert.deepEqual(completion, { outcome: 'completed', server_capabilities: second });
    assert.deepEqual(fake.calls.map((call) => call.digest), ['none', undefined, 'none']);
  });

  test('when cluster/info cannot be read either, the answer is kept without the member', async () => {
    const fake = server((call) => {
      if (call.path === '/cluster/info') {
        return json({ reason: 'unavailable' }, 503);
      }
      return json({ outcome: 'completed', server_capabilities: D2 });
    });
    const subject = transport(fake.fetch);
    const completion = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll);
    assert.deepEqual(completion, { outcome: 'completed' });
  });

  test('a refusal body is restored too, and a digest it cannot resolve is dropped without another request', async () => {
    let refusal: unknown = null;
    const fake = server((call) => {
      if (call.path === '/worker/register') {
        return json({ registration_token: 't', server_capabilities: elided(first, call.digest) });
      }
      return json(refusal, 409);
    });
    const subject = transport(fake.fetch);
    await subject.request('register worker', '/worker/register', poll);
    refusal = { reason: 'lease_owner_mismatch', server_capabilities: D1 };
    const known = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll).catch((error: unknown) => error);
    assert.ok(known instanceof ServerError);
    assert.deepEqual(known.body, { reason: 'lease_owner_mismatch', server_capabilities: first });
    refusal = { reason: 'lease_owner_mismatch', server_capabilities: D2 };
    const unknown = await subject.request('complete', '/worker/workflow-tasks/t1/complete', poll).catch((error: unknown) => error);
    assert.ok(unknown instanceof ServerError);
    assert.deepEqual(unknown.body, { reason: 'lease_owner_mismatch' });
    assert.equal(fake.calls.filter((call) => call.path === '/cluster/info').length, 0);
  });

  test('carried poll answers two objects deep are restored and tagged copies there are learned', () => {
    const answer: Record<string, unknown> = {
      outcome: 'completed',
      server_capabilities: { ...second, digest: D2 },
      activity_poll: { answer: { task: { task_id: 'a1' }, server_capabilities: D2 } },
      workflow_poll: { answer: { task: null, server_capabilities: D1 } },
      deeper: { a: { b: { server_capabilities: D1 } } },
      list: [{ server_capabilities: D1 }],
    };
    const restored = restoreCapabilities(answer, { digest: D1, text: JSON.stringify(first) });
    assert.deepEqual(restored.learned, { digest: D2, text: JSON.stringify(second) });
    assert.equal(restored.unknownDigest, null);
    assert.deepEqual(answer, {
      outcome: 'completed',
      server_capabilities: second,
      activity_poll: { answer: { task: { task_id: 'a1' }, server_capabilities: second } },
      workflow_poll: { answer: { task: null, server_capabilities: first } },
      deeper: { a: { b: { server_capabilities: D1 } } },
      list: [{ server_capabilities: D1 }],
    });
  });

  test('the top-level tagged copy is the one learned, and unresolved slots are listed in answer order', () => {
    const answer: Record<string, unknown> = {
      server_capabilities: { ...second, digest: D2 },
      activity_poll: { answer: { server_capabilities: { ...first, digest: D1 } } },
      workflow_poll: { answer: { server_capabilities: 'sha256:0000' } },
      other: { server_capabilities: 'sha256:1111' },
    };
    const restored = restoreCapabilities(answer, null);
    assert.equal(restored.learned?.digest, D2);
    assert.equal(restored.unknownDigest, 'sha256:0000');
    assert.equal(restored.unresolved.length, 2);
    fillUnresolved(restored.unresolved, JSON.stringify({ substitute: true }));
    assert.deepEqual(answer['workflow_poll'], { answer: { server_capabilities: { substitute: true } } });
    assert.deepEqual(answer['other'], { server_capabilities: { substitute: true } });
    assert.deepEqual(answer['activity_poll'], { answer: { server_capabilities: first } });
  });

  test('values that are not digests are left alone', () => {
    const answer: Record<string, unknown> = { server_capabilities: 'full', nested: { server_capabilities: null }, tagged: { server_capabilities: { digest: 'md5:x', a: 1 } } };
    const copy = structuredClone(answer);
    const restored = restoreCapabilities(answer, { digest: D1, text: JSON.stringify(first) });
    assert.deepEqual(answer, copy);
    assert.equal(restored.learned, null);
    assert.equal(restored.unknownDigest, null);
  });
});
