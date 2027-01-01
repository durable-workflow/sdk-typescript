// A reporter for `npm test`. When the process of a test file ends without a
// result, Node.js's own reporters print only "test failed". This one adds how
// it ended.

import type { TestEvent } from 'node:test/reporters';

export default async function* died(events: AsyncIterable<TestEvent>): AsyncGenerator<string> {
  for await (const event of events) {
    if (event.type !== 'test:fail') {
      continue;
    }
    const { exitCode, signal } = event.data.details.error as { exitCode?: number | null; signal?: string | null };
    if (exitCode !== undefined || signal !== undefined) {
      yield `\n✖ ${event.data.name} ended without a result: exit code ${exitCode ?? 'none'}, signal ${signal ?? 'none'}\n`;
    }
  }
}
