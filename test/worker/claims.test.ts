// The lease of a claimed task counts by the clock of the Server that answers, and by this process's monotonic clock.

import assert from 'node:assert/strict';
import { test } from 'node:test';

import { Claims } from '../../src/worker/claims.ts';

const HOUR = 3_600_000;

/** A time of a Server whose clock is `ahead` milliseconds ahead of the first one's. */
const at = (ahead: number, seconds: number): string => new Date(Date.UTC(2020, 0, 1) + ahead + seconds * 1000).toISOString();

test("a lease is measured only against the Server's time in the same answer", () => {
  const claims = new Claims({ logger: {}, stopping: () => undefined, stopEnds: () => 0 });
  const task = { lease_expires_at: at(0, 300) };
  claims.leased(task, 1_000, { server_time: at(0, 0) });
  assert.equal(claims.lease(task), 301_000);
  // The next Server's clock is an hour behind. It can also shorten the lease.
  claims.hold(task, 20_000, at(-HOUR, 70), at(-HOUR, 20));
  assert.equal(claims.lease(task), 70_000);
  // This answer was overtaken by the one before.
  claims.hold(task, 10_000, at(HOUR, 310), at(HOUR, 10));
  assert.equal(claims.lease(task), 70_000);
  // This one doesn't name the Server's time.
  claims.hold(task, 30_000, at(HOUR, 80), undefined);
  assert.equal(claims.lease(task), 80_000);
});
