// Runs that began with SDK 0.6.2 on Server 3.76.0 and went on after the
// upgrade, as real Servers recorded them.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { describe, test } from 'node:test';

import { fromEnvelope, type HistoryEvent, replay } from '../../src/index.ts';
import { upgraded } from './fixtures/replay/upgrade.ts';

interface Recorded {
  runs: Record<string, { recorded_by_0_6_2: number; result: unknown; history: HistoryEvent[] }>;
}
const { runs } = JSON.parse(readFileSync(new URL('./fixtures/replay/upgrade-3.76.json', import.meta.url), 'utf8')) as Recorded;
const decodePayload = (payload: unknown): unknown => fromEnvelope(payload);

describe('runs that began with SDK 0.6.2 on Server 3.76.0', () => {
  for (const [name, definition] of Object.entries(upgraded)) {
    const { recorded_by_0_6_2: before, result, history } = runs[name] as Recorded['runs'][string];

    test(`${name}: replays to the recorded result`, async () => {
      const replayed = await replay(definition, history, { decodePayload });
      assert.equal(replayed.outcome, 'completed', JSON.stringify(replayed));
      assert.deepEqual(replayed.steps, []);
      assert.deepEqual((replayed as { result: unknown }).result, result);
    });

    test(`${name}: replays from every point of its history`, async () => {
      for (let length = 2; length < history.length; length++) {
        const replayed = await replay(definition, history.slice(0, length), { decodePayload });
        const at = `${length} events: ${JSON.stringify(replayed)}`;
        assert.ok(replayed.outcome === 'open' || replayed.outcome === 'completed', at);
        if (replayed.outcome === 'completed') {
          assert.deepEqual(replayed.result, result, at);
        }
      }
    });

    test(`${name}: waits after the upgrade`, async () => {
      const replayed = await replay(definition, history.slice(0, before), { decodePayload });
      assert.deepEqual(replayed.steps, []);
    });
  }
});
