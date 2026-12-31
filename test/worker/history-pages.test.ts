// Queries and update validations read a run's history like a workflow task:
// by pages, and only the events after the ones that the worker keeps.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineQuery, defineSignal, defineUpdate, defineWorkflow, encodeArguments, fromEnvelope, Worker, type WorkerOptions } from '../../src/index.ts';
import type { PayloadEnvelope } from '../../src/index.ts';
import type { HistoryEvent } from '../../src/workflow/protocol.ts';
import { FakeServer } from './fake-server.ts';

const deposit = defineSignal<[number]>('pages.deposit');
const close = defineSignal('pages.close');
const balance = defineQuery<[], number>('pages.balance');
const spend = defineUpdate<[number], number>('pages.spend');

const wallet = defineWorkflow(
  'pages.wallet',
  async (ctx) => {
    let total = 0;
    ctx.setSignalHandler(deposit, (amount) => {
      total += amount;
    });
    ctx.setQueryHandler(balance, () => total);
    ctx.setUpdateHandler(spend, (amount) => amount, {
      validator: (amount) => {
        if (amount !== total) {
          throw new Error(`the balance is ${total}`);
        }
      },
    });
    await ctx.waitForSignal(close);
    return total;
  },
  { signals: [deposit, close], queries: [balance], updates: [spend], updateValidators: [spend] },
);

function event(sequence: number, event_type: string, payload: Record<string, unknown> = {}): HistoryEvent {
  return { sequence, id: `ev-${sequence}`, event_type, payload };
}

/** A start and three deposits of 1, 2 and 4: seven events. */
const history: HistoryEvent[] = [
  event(1, 'WorkflowStarted', { arguments: encodeArguments([]), workflow_type: 'pages.wallet' }),
  ...[1, 2, 4].flatMap((amount, index) => {
    const signal = { signal_id: `s-${index}`, signal_name: 'pages.deposit' };
    return [
      event(2 * index + 2, 'SignalReceived', { ...signal, signal_wait_id: `signal-command:s-${index}`, arguments: encodeArguments([amount]) }),
      event(2 * index + 3, 'SignalApplied', { ...signal, value: amount }),
    ];
  }),
];

const run = { workflow_id: 'wf-1', run_id: 'run-1', workflow_type: 'pages.wallet', lease_owner: 'worker-1' };

/** The two kinds of task that only read a run. The right answer of both needs every event. */
const kinds = [
  {
    kind: 'a query',
    path: '/worker/query-tasks/t-1',
    attempt: { query_task_attempt: 3 },
    push: (server: FakeServer, fields: Record<string, unknown>) =>
      server.queryTasks.push({ ...run, query_task_id: 't-1', query_task_attempt: 3, query_name: 'pages.balance', query_arguments: encodeArguments([]), workflow_arguments: encodeArguments([]), ...fields }),
    answer: 'complete',
    failure: 'fail',
    right: (body: Record<string, unknown>) => assert.equal(fromEnvelope(body['result_envelope'] as PayloadEnvelope), 7),
  },
  {
    kind: 'an update validation',
    path: '/worker/update-validation-tasks/t-1',
    attempt: { update_validation_attempt: 3 },
    push: (server: FakeServer, fields: Record<string, unknown>) =>
      server.validationTasks.push({ ...run, update_validation_task_id: 't-1', update_validation_attempt: 3, update_name: 'pages.spend', update_arguments: encodeArguments([7]), workflow_arguments: encodeArguments([]), ...fields }),
    answer: 'approve',
    failure: 'reject',
    right: (body: Record<string, unknown>) => assert.equal(body['failure'], undefined),
  },
];

async function working(server: FakeServer, body: () => Promise<void>, workflow: NonNullable<WorkerOptions['workflows']>[number] = wallet): Promise<void> {
  const controller = new AbortController();
  const done = new Worker({ endpoint: 'http://server', token: 'secret', taskQueue: 'q', workerId: 'worker-1', fetch: server.fetch, workflows: [workflow], logger: {} }).run({ signal: controller.signal });
  try {
    await body();
  } finally {
    controller.abort();
    await done;
  }
}

/** Serves `pages` by the token that names their index; without a token, the first. */
function serve(server: FakeServer, path: string, pages: HistoryEvent[][]): void {
  server.handlers.set(`${path}/history`, (body) => {
    const index = Number(body['next_history_page_token'] ?? 0);
    return { status: 200, body: { history_events: pages[index], next_history_page_token: index + 1 < pages.length ? String(index + 1) : null } };
  });
}

for (const { kind, path, attempt, push, answer, failure, right } of kinds) {
  describe(`The history of ${kind}`, () => {
    test('is read to its last page', async () => {
      const server = new FakeServer();
      serve(server, path, [history.slice(0, 3), history.slice(3, 5), history.slice(5)]);
      push(server, { history_events: history.slice(0, 3), next_history_page_token: '1', last_history_sequence: 7 });
      await working(server, async () => {
        const [answered] = await server.until(`${path}/${answer}`);
        right(answered?.body ?? {});
        const claim = { lease_owner: 'worker-1', ...attempt, registration_token: server.token };
        assert.deepEqual(server.calls(`${path}/history`).map((call) => call.body), [
          { ...claim, next_history_page_token: '1' },
          { ...claim, next_history_page_token: '2' },
        ]);
      });
    });

    for (const [name, pages, message] of [
      ['the last page', [history.slice(0, 3), history.slice(3, 5)], /does not reach its end/],
      ['a page in the middle', [history.slice(0, 3), history.slice(5)], /has a gap/],
    ] as const) {
      test(`without ${name} gives a failure and no answer`, async () => {
        const server = new FakeServer();
        serve(server, path, [...pages]);
        push(server, { history_events: pages[0], next_history_page_token: '1', last_history_sequence: 7 });
        await working(server, async () => {
          const [failed] = await server.until(`${path}/${failure}`);
          assert.match(String((failed?.body['failure'] as Record<string, unknown>)['message']), message);
        });
        assert.equal(server.calls(`${path}/${answer}`).length, 0);
      });
    }

    test('starts with the events that the worker keeps, and leaves them for the next workflow task', async () => {
      const server = new FakeServer();
      const task = (id: string, after: number, events: HistoryEvent[]): Record<string, unknown> => ({
        ...run,
        task_id: id,
        workflow_task_attempt: 1,
        arguments: encodeArguments([]),
        sticky_replay_mode: after === 0 ? 'cold_replay' : 'sticky_hit_expected',
        history_after_sequence: after,
        history_last_sequence: after + events.length,
        history_events: events,
        next_history_page_token: null,
      });
      server.workflowTasks.push(task('wt-1', 0, history.slice(0, 5)));
      await working(server, async () => {
        await server.until('/wt-1/complete');
        const suffix = { sticky_replay_mode: 'sticky_hit_expected', history_after_sequence: 5, history_last_sequence: 7, last_history_sequence: 7 };
        push(server, { ...suffix, history_events: history.slice(5), next_history_page_token: null });
        server.wake();
        const [answered] = await server.until(`${path}/${answer}`);
        right(answered?.body ?? {});
        const closing = { signal_id: 's-9', signal_name: 'pages.close' };
        server.workflowTasks.push(
          task('wt-2', 5, [...history.slice(5), event(8, 'SignalReceived', { ...closing, signal_wait_id: 'signal-command:s-9', arguments: encodeArguments([]) }), event(9, 'SignalApplied', closing)]),
        );
        server.wake();
        await server.until('/wt-2/complete');
      });
      assert.equal(server.calls('/history').length, 0);
    });

    test('is read from the first event when the worker keeps none', async () => {
      const server = new FakeServer();
      serve(server, path, [history.slice(0, 4), history.slice(4)]);
      push(server, { sticky_replay_mode: 'sticky_hit_expected', history_after_sequence: 7, history_last_sequence: 7, last_history_sequence: 7, history_events: [], next_history_page_token: null });
      await working(server, async () => {
        const [answered] = await server.until(`${path}/${answer}`);
        right(answered?.body ?? {});
      });
      assert.equal(server.calls(`${path}/history`).length, 2);
    });
  });
}

describe('The history that a task reads again after it delivered a cancellation', () => {
  const flow = defineWorkflow(
    'pages.cancelled',
    async (ctx) => {
      let total = 0;
      ctx.setSignalHandler(deposit, (amount) => {
        total += amount;
      });
      await ctx.sleep(600).catch(() => undefined);
      return total;
    },
    { signals: [deposit] },
  );
  const claimed = [event(1, 'WorkflowStarted', { arguments: encodeArguments([]), workflow_type: 'pages.cancelled' }), event(2, 'CooperativeCancellationRequested', { workflow_command_id: 'c1', reason: 'stop' })];
  const signal = { signal_id: 's-1', signal_name: 'pages.deposit' };
  const later = [event(4, 'SignalReceived', { ...signal, signal_wait_id: 'signal-command:s-1', arguments: encodeArguments([8]) }), event(5, 'SignalApplied', { ...signal, value: 8 })];

  /** Each page has the events in its place, and says that history ends at the sequence in the same place of `ends`. */
  async function afterDelivery(ends: number[], pages: (delivered: HistoryEvent) => HistoryEvent[][], done: (server: FakeServer) => Promise<void>): Promise<void> {
    const server = new FakeServer();
    server.handlers.set('/deliver-cancellation', () => ({ status: 200, body: { delivered: true } }));
    server.handlers.set('/wt-1/history', (body) => {
      const [delivery] = server.calls('/deliver-cancellation');
      const all = pages(event(3, 'CooperativeCancellationDelivered', { ...delivery?.body, workflow_command_id: 'c1' }));
      const index = Number(body['next_history_page_token'] ?? 0);
      return { status: 200, body: { history_events: all[index], last_history_sequence: ends[index], next_history_page_token: index + 1 < all.length ? String(index + 1) : null } };
    });
    server.workflowTasks.push({ ...run, workflow_type: 'pages.cancelled', task_id: 'wt-1', workflow_task_attempt: 1, arguments: encodeArguments([]), history_events: claimed, last_history_sequence: 2, next_history_page_token: null });
    await working(server, () => done(server), flow);
  }

  test('ends where its first page says, although the run goes on', async () => {
    await afterDelivery([3, 5, 5], (delivered) => [claimed, [delivered, later[0] as HistoryEvent], [later[1] as HistoryEvent]], async (server) => {
      const [completed] = await server.until('/wt-1/complete');
      const [command] = completed?.body['commands'] as Array<Record<string, unknown>>;
      assert.deepEqual([command?.['type'], fromEnvelope(command?.['result'] as PayloadEnvelope)], ['complete_workflow', 0]);
      assert.equal(server.calls('/wt-1/history').length, 2);
    });
  });

  test('fails the task if its last page is missing', async () => {
    await afterDelivery([4, 4], (delivered) => [claimed, [delivered]], async (server) => {
      const [failed] = await server.until('/wt-1/fail');
      assert.match(String((failed?.body['failure'] as Record<string, unknown>)['message']), /does not reach its end/);
      assert.equal(server.calls('/wt-1/complete').length, 0);
    });
  });
});
