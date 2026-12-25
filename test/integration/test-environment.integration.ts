// Runs the test environment's cases on a real Server and in the environment,
// and compares their ends and histories. `DW_ENV_RECORD=<file>` writes what the
// Server did, for test/testing/server-results.json, and the whole histories
// beside it, for test/testing/server-histories.json. `DW_ENV_SDK` names the SDK
// in it: `$(git describe --tags --match 'v*')`.

import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { activities, type CaseHandle, type CaseResult, cases, comparable, play, playHere } from '../testing/cases.ts';
import { client, control, eventually, history, registered, skip, unique, withWorker } from './support.ts';

const recorded: Record<string, CaseResult> = {};
const histories: Record<string, Partial<Record<'run' | 'child', unknown[]>>> = {};

const inOrder = <T>(record: Readonly<Record<string, T>>): Record<string, T> => Object.fromEntries(cases.flatMap(({ name }) => (record[name] === undefined ? [] : [[name, record[name]]])));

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
        const server = await play(entry, Object.assign(handle, limited(handle.workflowId)) as unknown as CaseHandle, limited, reached, events, (whose, list) => {
          (histories[entry.name] ??= {})[whose] = (list as Awaited<ReturnType<typeof history>>).map(({ sequence, event_type, payload, timestamp }) => ({ sequence, event_type, payload, timestamp }));
        });
        recorded[entry.name] = server;
        if (process.env['DW_ENV_RECORD'] !== undefined) {
          writeFileSync(process.env['DW_ENV_RECORD'], `${JSON.stringify(inOrder(recorded), null, 1)}\n`);
          // Between two releases the version alone would name the older one.
          const sdkVersion = process.env['DW_ENV_SDK'];
          assert.ok(sdkVersion, 'DW_ENV_SDK names the SDK that made the histories');
          const { version: server } = await control().request<{ version?: string }>('cluster info', '/cluster/info', { plane: 'control' });
          writeFileSync(process.env['DW_ENV_RECORD'].replace(/results\.json$/, 'histories.json'), `${JSON.stringify({ server, sdk: `@durable-workflow/sdk ${sdkVersion}`, cases: inOrder(histories) })}\n`);
        }
        assert.deepEqual(comparable(await playHere(entry)), comparable(server));
      });
    });
  }
});
