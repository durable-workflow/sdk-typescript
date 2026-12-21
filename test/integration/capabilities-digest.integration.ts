// Bytes per worker answer with and without the capabilities digest, against a
// real Native Server. The same workflow with one activity runs twice: once
// through a fetch that removes X-Durable-Workflow-Server-Capabilities-Digest
// (the answers an SDK without the header receives) and once as the worker
// sends it. A fetch spy measures each worker-plane answer body. The table is
// printed as a diagnostic, like the Server's own measurement (server#2003).

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineWorkflow, implementActivity, Worker } from '../../src/index.ts';
import { closed, eventually, serverToken, serverUrl, skip, start, unique } from './support.ts';

const HEADER = 'X-Durable-Workflow-Server-Capabilities-Digest';
const DIGEST = /^"?sha256:[0-9a-f]{64}"?$/;

const greet = defineActivity<[string], string>('it.digest.greet');
const flow = defineWorkflow('it.digest.flow', async (ctx, name: string) => ({ greeting: await ctx.activity(greet, name) }));
const activities = [implementActivity(greet, async (_ctx, name) => `hello ${name}`)];

interface Answer {
  kind: string;
  sent: string | undefined;
  bytes: number;
  text: string;
}

/** What one worker-plane answer was, for the table. */
function kind(path: string, text: string): string {
  if (path.endsWith('/workflow-tasks/poll') || path.endsWith('/activity-tasks/poll')) {
    const plane = path.includes('workflow') ? 'workflow' : 'activity';
    return /"task"\s*:\s*null/.test(text) || !/"task"\s*:/.test(text) ? `empty ${plane} poll` : `leased ${plane} poll`;
  }
  if (path.endsWith('/complete')) {
    return path.includes('workflow-tasks') ? 'workflow completion' : 'activity completion';
  }
  return path.replace(/^\/worker\//, '').replace(/\/[^/]+\/(?=[a-z]+$)/, '/{id}/');
}

/** A fetch that measures worker-plane answers and, with `strip`, sends no digest header. */
function measuring(answers: Answer[], strip: boolean): (url: string, init: RequestInit) => Promise<Response> {
  return async (url, init) => {
    const headers = { ...(init.headers as Record<string, string>) };
    if (strip) {
      delete headers[HEADER];
    }
    const response = await fetch(url, { ...init, headers });
    const path = new URL(url).pathname.replace(/^\/api/, '');
    if (path.startsWith('/worker/')) {
      const text = await response.clone().text();
      answers.push({ kind: kind(path, text), sent: headers[HEADER], bytes: new TextEncoder().encode(text).byteLength, text });
    }
    return response;
  };
}

/** Runs the workflow once on a worker whose fetch is `fetch`, and returns the worker's capabilities after the run. */
async function runOnce(fetch: (url: string, init: RequestInit) => Promise<Response>, answers: Answer[]): Promise<Record<string, unknown>> {
  const taskQueue = unique('ts-it-digest');
  const workflowId = unique('digest');
  const worker = new Worker({ endpoint: serverUrl as string, token: serverToken, taskQueue, workflows: [flow], activities, pollTimeoutSeconds: 1, fetch });
  const controller = new AbortController();
  const running = worker.run({ signal: controller.signal });
  try {
    // One empty workflow poll first, as in the Server's measurement, that
    // sent a held digest when the worker opted in. A worker that negotiated a
    // continue-as-new target build learns the digest after registration.
    await eventually(async () => (answers.some((answer) => answer.kind === 'empty workflow poll' && answer.sent !== 'none') ? true : undefined));
    await start(workflowId, 'it.digest.flow', taskQueue, ['ada']);
    const run = await closed(workflowId);
    assert.equal(run['status'], 'completed');
    assert.deepEqual(run['output'], { greeting: 'hello ada' });
    return worker.registration?.serverCapabilities ?? {};
  } finally {
    controller.abort();
    await running;
  }
}

/**
 * The first answer of each kind a workflow's run takes, in order. The
 * registration answer is once per worker, not per workflow, and always
 * carries the full (tagged) copy, so it is reported on its own row.
 */
/** An answer whose capabilities are sent in full with the digest they hash to. */
const TAGGED = /"server_capabilities":\{.*"digest":"sha256:[0-9a-f]{64}"/s;

const ROWS = ['empty workflow poll', 'leased workflow poll', 'workflow completion', 'leased activity poll', 'activity completion'];

function first(answers: readonly Answer[], name: string): Answer | undefined {
  return answers.find((answer) => answer.kind === name);
}

/** The second workflow completion is the final one. */
function final(answers: readonly Answer[]): Answer | undefined {
  return answers.filter((answer) => answer.kind === 'workflow completion')[1];
}

describe('capabilities digest against a real Native Server', { skip }, () => {
  test('worker answers drop the capabilities block, and the worker still reads the full object', async () => {
    const full: Answer[] = [];
    const digested: Answer[] = [];
    const fullCapabilities = await runOnce(measuring(full, true), full);
    const digestCapabilities = await runOnce(measuring(digested, false), digested);

    assert.ok(Object.keys(fullCapabilities).length > 10);
    assert.deepEqual(digestCapabilities, fullCapabilities, 'the worker restores the object the digest names');
    assert.ok(!('digest' in digestCapabilities));

    assert.ok(full.every((answer) => answer.sent === undefined));
    const [registration, ...rest] = digested;
    let later = rest;
    assert.equal(registration?.kind, 'register');
    assert.equal(registration?.sent, 'none');
    if (/"continue_as_new_target_build":true/.test(registration?.text ?? '')) {
      // The registration answer adds the capability this worker negotiated,
      // so it is not the current capabilities: Native sends it in full and
      // untagged, and the worker learns the digest from its next answers.
      assert.doesNotMatch(registration?.text ?? '', TAGGED, 'a negotiated registration answer is not tagged');
      const learning = later.filter((answer) => answer.sent === 'none');
      assert.ok(learning.length >= 1 && learning.every((answer) => TAGGED.test(answer.text)), 'the next answers carry a tagged copy');
      later = later.filter((answer) => answer.sent !== 'none');
    } else {
      assert.match(registration?.text ?? '', TAGGED, 'registration learns a tagged copy');
    }
    for (const answer of later) {
      assert.match(answer.sent ?? '', DIGEST, `${answer.kind} sends the held digest`);
      const capabilities = /"server_capabilities":("[^"]*"|\{)/.exec(answer.text)?.[1];
      if (capabilities !== undefined) {
        assert.match(capabilities, DIGEST, `${answer.kind} carries the digest string, not the block`);
      }
    }

    // Each row compares the first answer of its kind that sent the held digest.
    const rows = [...ROWS.map((name) => [name, first(full, name), first(later, name)] as const), ['final workflow completion', final(full), final(digested)] as const];
    let before = 0;
    let after = 0;
    const bytes = (answer: Answer | undefined): string => `${(answer?.bytes ?? 0).toLocaleString('en-US')} B`;
    const lines = ['| Answer | Without the header | With it |', '| --- | ---: | ---: |'];
    for (const [name, without, withDigest] of rows) {
      assert.ok(without !== undefined && withDigest !== undefined, `both runs have a ${name}`);
      before += without.bytes;
      after += withDigest.bytes;
      lines.push(`| ${name} | ${bytes(without)} | ${bytes(withDigest)} |`);
      assert.ok(withDigest.bytes < without.bytes, `${name} is smaller with the digest`);
    }
    lines.push(`| Whole workflow | ${before.toLocaleString('en-US')} B | ${after.toLocaleString('en-US')} B |`);
    lines.push(`| Registration (once per worker) | ${bytes(first(full, 'register'))} | ${bytes(registration)} |`);
    const sum = (answers: readonly Answer[]): number => answers.reduce((total, answer) => total + answer.bytes, 0);
    lines.push(`| Every worker answer (${full.length} and ${digested.length}) | ${sum(full).toLocaleString('en-US')} B | ${sum(digested).toLocaleString('en-US')} B |`);
    const empty = first(later, 'empty workflow poll') as Answer;
    assert.ok(empty.bytes < 1024, `an empty poll is ${empty.bytes} B with the digest`);
    assert.ok(after * 5 < before, `the workflow's answers shrink from ${before} B to ${after} B`);
    console.log(lines.join('\n'));
  });
});
