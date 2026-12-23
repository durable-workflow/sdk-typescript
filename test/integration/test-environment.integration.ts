// Runs the test environment's cases on a real Server and in the environment,
// and compares their ends and histories. `DW_ENV_RECORD=<file>` writes what the
// Server did, for test/testing/server-results.json.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { activities, type CaseHandle, type CaseResult, cases, comparable, play, playHere } from '../testing/cases.ts';
import { client, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const recorded: Record<string, CaseResult> = {};

describe('the test environment does what a real Native Server does', { skip, concurrency: 6 }, () => {
  for (const entry of cases) {
    test(entry.name, async () => {
      const taskQueue = unique('env');
      await withWorker({ taskQueue, workflows: [entry.workflow, ...(entry.children ?? [])] as never, activities: activities as never }, async () => {
        await registered(taskQueue);
        const handle = await client().start(entry.workflow as never, { workflowId: unique('env'), taskQueue, args: (entry.args ?? []) as never });
        const limited = (id: string): Pick<CaseHandle, 'result'> => ({ result: () => client().handle(id).result({ timeoutMs: 60_000 }) });
        // The current run, which is the last one once the workflow has continued as new.
        const events = async (id: string | null): ReturnType<typeof history> => history(id ?? handle.workflowId, (await client().handle(id ?? handle.workflowId).describe()).runId as string);
        const reached = async (type: string, count = 1): Promise<void> => {
          await eventually(async () => ((await events(null)).filter((event) => event.event_type === type).length >= count ? true : undefined), 30_000, 100);
        };
        const server = await play(entry, Object.assign(handle, limited(handle.workflowId)) as unknown as CaseHandle, limited, reached, events);
        recorded[entry.name] = server;
        if (process.env['DW_ENV_RECORD'] !== undefined) {
          writeFileSync(process.env['DW_ENV_RECORD'], `${JSON.stringify(Object.fromEntries(cases.flatMap(({ name }) => (recorded[name] === undefined ? [] : [[name, recorded[name]]]))), null, 1)}\n`);
        }
        assert.deepEqual(comparable(await playHere(entry)), comparable(server));
      });
    });
  }
});
