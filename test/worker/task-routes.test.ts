import assert from 'node:assert/strict';
import { test } from 'node:test';

import { toEnvelope } from '../../src/index.ts';
import { TaskRoutes } from '../../src/worker/task-routes.ts';
import type { Command, LocalActivityReport } from '../../src/workflow/protocol.ts';

type Given = ConstructorParameters<typeof TaskRoutes>;

test('Each step is encoded once while local activities run, and once more when it has ended itself', async () => {
  const report = { outcome: 'completed', result: toEnvelope('x'.repeat(200)), attempts: [] } as unknown as LocalActivityReport;
  const worker = {
    claims: { deliver: (_operation: string, _ends: number, _context: object, run: () => unknown) => run() },
    payloads: { limits: { requestBytes: 10_000 }, check: async () => {} },
  };
  const routes = new TaskRoutes(worker as unknown as Given[0], {} as Given[1], { run: async () => report } as unknown as Given[2], { task_id: 't1' } as Given[3], [], []);
  const encoded = new Map<number, number>();
  /** A value that counts its encodings under `index`. */
  const counting = (index: number): object =>
    new Proxy({ index }, {
      ownKeys(target) {
        encoded.set(index, (encoded.get(index) ?? 0) + 1);
        return Reflect.ownKeys(target);
      },
    });
  let unrecorded: Command[] = [];
  let recorded = 0;
  const sent: number[] = [];
  for (let index = 0; index < 100; index++) {
    const command: Command = { type: 'record_local_activity', activity_type: 'test.many', arguments: [counting(index)] };
    unrecorded.push(command);
    const record = async (): Promise<void> => {
      sent.push(index - recorded);
      recorded = index;
      unrecorded = [command];
    };
    Object.assign(command, await routes.runLocalActivity({ sequence: index + 1, activity_type: 'test.many', arguments: [] }, unrecorded, record));
  }
  // Each activity counts before it runs, and with its result when the next one runs.
  assert.deepEqual([...encoded.values()], [...Array.from({ length: 99 }, () => 2), 1]);
  // Results count, and the sum starts again after each recording.
  assert.ok(sent.length > 2);
  assert.equal(new Set(sent).size, 1, `recorded ${sent}`);
});
