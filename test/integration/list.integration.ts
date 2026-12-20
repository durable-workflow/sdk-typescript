// Workflow listing against a real Native Server: the visibility query over
// a registered search attribute, the type and status filters, and paging
// through Client.workflows().

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineSignal, defineWorkflow, ServerError, type WorkflowSummary } from '../../src/index.ts';
import { client, control, eventually, registered, skip, unique, withWorker } from './support.ts';

const finish = defineSignal('it.list.finish');

const listed = defineWorkflow(
  'it.list.listed',
  async (ctx, wait: boolean) => {
    if (wait) {
      await ctx.waitForSignal(finish);
    }
    return wait ? 'signalled' : 'done';
  },
  { signals: [finish] },
);

describe('workflow listing against a real Native Server', { skip }, () => {
  test('a visibility query over a search attribute, filters and pages', async () => {
    const attribute = `TsItList${Date.now().toString(36)}`;
    await control()
      .request('register search attribute', '/search-attributes', { plane: 'control', body: { name: attribute, type: 'keyword' } })
      .catch((error: unknown) => {
        if (!(error instanceof ServerError && error.status === 409)) {
          throw error;
        }
      });
    const taskQueue = unique('ts-it-list');
    const batch = unique('batch');
    await withWorker({ taskQueue, workflows: [listed] }, async () => {
      await registered(taskQueue);
      const done = [];
      for (let index = 0; index < 3; index++) {
        const handle = await client().start(listed, { workflowId: unique(`list-done-${index}`), taskQueue, args: [false], searchAttributes: { [attribute]: batch } });
        done.push(handle);
      }
      const open = await client().start(listed, { workflowId: unique('list-open'), taskQueue, args: [true], searchAttributes: { [attribute]: batch } });
      // Another value of the attribute is not in the list.
      const other = await client().start(listed, { workflowId: unique('list-other'), taskQueue, args: [false], searchAttributes: { [attribute]: `${batch}-other` } });
      for (const handle of [...done, other]) {
        assert.equal(await handle.result(), 'done');
      }
      await eventually(async () => ((await open.describe()).status === 'waiting' ? true : undefined));

      const query = `WorkflowType = "${listed.name}" AND ${attribute} = "${batch}"`;
      const all = await eventually(async () => {
        const runs: WorkflowSummary[] = [];
        for await (const run of client().workflows({ query, pageSize: 2 })) {
          runs.push(run);
        }
        return runs.length === 4 && runs.filter((run) => run.isTerminal).length === 3 ? runs : undefined;
      });
      assert.deepEqual(new Set(all.map((run) => run.workflowId)), new Set([...done, open].map((handle) => handle.workflowId)));
      const openRun = all.find((run) => run.workflowId === open.workflowId);
      assert.equal(openRun?.runId, open.runId);
      assert.equal(openRun?.statusBucket, 'running');
      assert.equal(openRun?.isTerminal, false);
      assert.equal(openRun?.taskQueue, taskQueue);
      assert.equal(openRun?.workflowType, listed.name);
      assert.equal(openRun?.searchAttributes[attribute], batch);
      assert.ok(all.every((run) => run.workflowType === listed.name && run.searchAttributes[attribute] === batch));

      // Two pages of two, then the end of the list.
      const first = await client().listWorkflows({ query, pageSize: 2 });
      assert.equal(first.workflows.length, 2);
      assert.equal(typeof first.nextPageToken, 'string');
      const second = await client().listWorkflows({ query, pageSize: 2, nextPageToken: first.nextPageToken as string });
      assert.equal(second.workflows.length, 2);
      const ids = [...first.workflows, ...second.workflows].map((run) => run.workflowId);
      assert.equal(new Set(ids).size, 4);
      if (second.nextPageToken !== null) {
        const third = await client().listWorkflows({ query, pageSize: 2, nextPageToken: second.nextPageToken });
        assert.deepEqual(third, { workflows: [], nextPageToken: null });
      }

      // The status filter and the type filter combine with the query.
      const running = await client().listWorkflows({ query: `${attribute} = "${batch}"`, status: 'running', workflowType: listed.name });
      assert.deepEqual(running.workflows.map((run) => run.workflowId), [open.workflowId]);
      const completed = await client().listWorkflows({ query: `${attribute} = "${batch}"`, status: 'completed' });
      assert.equal(completed.workflows.length, 3);
      assert.ok(completed.workflows.every((run) => run.status === 'completed' && run.closedAt !== null));

      // A plain term matches the workflow id.
      const byId = await client().listWorkflows({ query: open.workflowId });
      assert.ok(byId.workflows.some((run) => run.runId === open.runId));

      await open.signal(finish);
      assert.equal(await open.result(), 'signalled');
    });
  });

  test('a malformed visibility query is refused by the Server', async () => {
    await assert.rejects(client().listWorkflows({ query: 'WorkflowType = ' }), (error: unknown) => {
      assert.ok(error instanceof ServerError, String(error));
      assert.equal(error.status, 422);
      return true;
    });
  });
});
