// Messages applied in the activation that first opens a wait
// (sdk-typescript#22 and #23), replayed from the histories Native records.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

import { defineActivity, defineSignal, defineWorkflow, encodeArguments, fromEnvelope, type HistoryEvent, replay, toEnvelope, type WorkflowContext, type WorkflowDefinition, WorkflowRun } from '../../src/index.ts';

const go = defineSignal<[string]>('go');
const command = { id: 'c1', sequence: 2, message_sequence: 1, type: 'signal', target_name: 'go' };

function prefix(): HistoryEvent[] {
  return [
    { sequence: 1, event_type: 'StartAccepted', payload: {} },
    { sequence: 2, event_type: 'WorkflowStarted', payload: {} },
    { sequence: 3, event_type: 'SignalReceived', payload: { workflow_command_id: 'c1', signal_id: 's1', signal_name: 'go', arguments: toEnvelope(['ada']), command } },
    { sequence: 4, event_type: 'TimerScheduled', payload: { timer_id: 't1', sequence: 1, delay_seconds: 5 } },
    { sequence: 5, event_type: 'TimerFired', payload: { timer_id: 't1', sequence: 1 } },
    { sequence: 6, event_type: 'MessageCursorAdvanced', payload: { stream_key: 'x', previous_position: 0, new_position: 1 } },
    {
      sequence: 7,
      event_type: 'SignalApplied',
      payload: { workflow_command_id: 'c1', signal_id: 's1', signal_name: 'go', signal_wait_id: 'signal-command:c1', value: toEnvelope('ada'), command },
    },
  ] as HistoryEvent[];
}

async function run(definition: unknown, events: HistoryEvent[]) {
  return replay(definition as WorkflowDefinition<readonly unknown[], unknown>, events, { decodePayload: (payload) => fromEnvelope(payload) });
}

describe('messages applied in the activation that first opens a wait', () => {
  test('a signal applied while a condition first opens sends one condition wait (#22)', async () => {
    const flow = defineWorkflow(
      'min',
      async (ctx) => {
        let started = '';
        const other = false;
        ctx.setSignalHandler(go, (who) => {
          started = who;
        });
        await ctx.sleep(5);
        await ctx.condition('ready', () => started !== '' && other, { timeout: 120 });
        return started;
      },
      { signals: [go] },
    );
    const result = await run(flow, prefix());
    assert.deepEqual(
      result.steps.map((step) => (step.kind === 'command' ? step.command['type'] : step.kind)),
      ['open_condition_wait'],
    );
  });

  test('a condition the applied signal makes true is not sent at all', async () => {
    const flow = defineWorkflow(
      'min',
      async (ctx) => {
        let started = '';
        ctx.setSignalHandler(go, (who) => {
          started = who;
        });
        await ctx.sleep(5);
        await ctx.condition('ready', () => started !== '', { timeout: 120 });
        return started;
      },
      { signals: [go] },
    );
    const result = await run(flow, prefix());
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
  });

  test('a wait that takes the buffered signal identity receives the signal (#23)', async () => {
    const flow = defineWorkflow(
      'min',
      async (ctx) => {
        await ctx.sleep(5);
        const [who] = await ctx.waitForSignal(go);
        return who;
      },
      { signals: [go] },
    );
    const events = [
      ...prefix(),
      { sequence: 8, event_type: 'SignalWaitOpened', payload: { signal_name: 'go', signal_wait_id: 'signal-command:c1', sequence: 2 } },
    ] as HistoryEvent[];
    const result = await run(flow, events);
    assert.equal(result.outcome, 'completed', JSON.stringify(result));
    assert.deepEqual(
      result.steps.map((step) => (step.kind === 'command' ? step.command : step.kind)),
      [{ type: 'complete_workflow', result: 'ada' }],
    );
  });
});

// Native records a signal's application when the signal's task ends. An
// activity that ends while that task runs comes before it in history.
describe('a signal applied after the activity that leads to the wait', () => {
  const charge = defineActivity<[], string>('charge');
  const ship = defineActivity<[], string>('ship');
  const stop = defineSignal<[string]>('stop');

  type Row = readonly [type: string, payload: Record<string, unknown>];
  const received = (name: string, id: string, value: string): Row => ['SignalReceived', { signal_id: id, signal_name: name, signal_wait_id: `signal-command:${id}`, arguments: encodeArguments([value]) }];
  const applied = (name: string, id: string, value: string): Row => ['SignalApplied', { signal_id: id, signal_name: name, signal_wait_id: `signal-command:${id}`, value: toEnvelope(value) }];
  const scheduled = (sequence: number, type: string): Row => ['ActivityScheduled', { sequence, activity_type: type }];
  const completed = (sequence: number, type: string): Row => ['ActivityCompleted', { sequence, activity_type: type, result: toEnvelope(type) }];
  const opened = (sequence: number, more: Record<string, unknown> = {}): Row => ['SignalWaitOpened', { sequence, signal_name: 'go', signal_wait_id: `wait-${sequence}`, ...more }];

  const charged: Row[] = [['WorkflowStarted', {}], scheduled(1, 'charge'), received('go', 's1', 'ada'), completed(1, 'charge')];
  const late: Row[] = [...charged, applied('go', 's1', 'ada')];
  const events = (rows: readonly Row[]): HistoryEvent[] =>
    rows.map(([event_type, payload], index) => ({ sequence: index + 1, event_type, payload, recorded_at: `2026-01-01T00:00:${String(index).padStart(2, '0')}Z` }) as unknown as HistoryEvent);

  const capabilities = {
    selection_member_pairs: [
      ['child', 'signal'],
      ['group', 'signal'],
      ['signal', 'signal'],
      ['timer', 'condition'],
    ],
  } as never;

  async function play(run: (ctx: WorkflowContext) => Promise<unknown>, rows: readonly Row[], claimed?: string, inTask = claimed !== undefined) {
    const workflow = new WorkflowRun(defineWorkflow('late', run, { signals: [go, stop] }) as never, { capabilities, decodePayload: (payload) => fromEnvelope(payload) });
    try {
      const result = await workflow.activate(events(rows), claimed === undefined ? undefined : { kind: 'signal', signalId: claimed }, inTask ? ({} as never) : undefined);
      return {
        outcome: result.outcome,
        result: result.outcome === 'completed' ? result.result : undefined,
        sent: result.steps.map((step) => (step.kind === 'command' ? `${String(step.command['type'])} ${String(step.sequence)}` : step.kind)),
      };
    } finally {
      workflow.dispose();
    }
  }

  const wait = async (ctx: WorkflowContext): Promise<unknown> => {
    await ctx.activity(charge);
    const [who] = await ctx.waitForSignal(go);
    return [who, await ctx.activity(ship)];
  };
  const timedWait = async (ctx: WorkflowContext): Promise<unknown> => {
    await ctx.activity(charge);
    const args = await ctx.waitForSignal(go, { timeout: 60 });
    return [args?.[0], await ctx.activity(ship)];
  };

  for (const [name, code] of [
    ['a wait', wait],
    ['a wait with a timeout', timedWait],
  ] as const) {
    test(`${name} takes it and opens nothing`, async () => {
      assert.deepEqual((await play(code, late)).sent, ['schedule_activity 2']);
      assert.deepEqual(await play(code, [...late, scheduled(2, 'ship'), completed(2, 'ship')]), { outcome: 'completed', result: ['ada', 'ship'], sent: ['complete_workflow null'] });
    });

    test(`${name} takes the signal its task was leased for`, async () => {
      assert.deepEqual((await play(code, charged, 's1')).sent, ['schedule_activity 2']);
    });
  }

  describe('while an earlier wait for the signal is open', () => {
    const forWait = (id: string, value: string, sequence: number, waitId = `wait-${sequence}`): Row => ['SignalApplied', { signal_id: id, signal_name: 'go', signal_wait_id: waitId, sequence, value: toEnvelope(value) }];
    // The second signal arrives behind the first, so it reserves no wait.
    const both: Row[] = [
      ['WorkflowStarted', {}],
      opened(1),
      opened(2),
      ['SignalReceived', { signal_id: 's1', signal_name: 'go', signal_wait_id: 'wait-2', arguments: encodeArguments(['ada']) }],
      received('go', 's2', 'bob'),
      forWait('s1', 'ada', 2),
    ];

    test('a wait that gets a signal of an earlier one records it in the same task', async () => {
      // Nothing else is sent: the workflow waits for the activity that already runs.
      const working = async (ctx: WorkflowContext): Promise<unknown> => {
        await ctx.race({ stop: ctx.waitForSignal(stop), go: ctx.waitForSignal(go) });
        const work = ctx.activity(ship);
        const [who] = await ctx.waitForSignal(go);
        return [who, await work];
      };
      const member = (index: number, name: string): Row => {
        const fields = { parallel_group_id: 'select-calls:1:2', parallel_group_kind: 'signal', parallel_group_mode: 'select', parallel_group_base_sequence: 1, parallel_group_size: 2, parallel_group_index: index };
        const own = { ...fields, selection_member_key: name, selection_member_index: index, selection_member_base_sequence: 1 + index, selection_member_size: 1, selection_member_kind: 'signal' };
        return ['SignalWaitOpened', { sequence: 1 + index, signal_name: name, signal_wait_id: `wait-${1 + index}`, ...own, parallel_group_path: [own] }];
      };
      const rows: Row[] = [
        ['WorkflowStarted', {}],
        member(0, 'stop'),
        member(1, 'go'),
        ['SignalReceived', { signal_id: 's0', signal_name: 'stop', signal_wait_id: 'wait-1', arguments: encodeArguments(['now']) }],
        ['SignalApplied', { signal_id: 's0', signal_name: 'stop', signal_wait_id: 'wait-1', sequence: 1, value: toEnvelope('now') }],
        ['SelectionResolved', { selection_group_id: 'select-calls:1:2', member_key: 'stop', member_index: 0, outcome: 'completed' }],
        ['SignalReceived', { signal_id: 's1', signal_name: 'go', signal_wait_id: 'wait-2', arguments: encodeArguments(['ada']) }],
        scheduled(3, 'ship'),
        opened(4),
      ];
      assert.deepEqual((await play(working, rows, 's1')).sent, ['record_version_marker 5']);
    });

    test('the earlier wait gets the next signal, with no record of its own', async () => {
      const two = async (ctx: WorkflowContext): Promise<unknown> => {
        const first = ctx.waitForSignal(go);
        const [second] = await ctx.waitForSignal(go);
        const [who] = await first;
        return [who, second, await ctx.activity(ship)];
      };
      assert.deepEqual((await play(two, both, 's2')).sent, ['schedule_activity 3']);
      assert.deepEqual((await play(two, [...both, forWait('s2', 'bob', 1), scheduled(3, 'ship'), completed(3, 'ship')])).result, ['bob', 'ada', 'ship']);
    });

    test('a wait that begins in the task of that signal opens and does not take it', async () => {
      const three = async (ctx: WorkflowContext): Promise<unknown> => {
        const first = ctx.waitForSignal(go);
        const [second] = await ctx.waitForSignal(go);
        await ctx.activity(charge);
        const [third] = await ctx.waitForSignal(go);
        return [(await first)[0], second, third];
      };
      const rows = [...both, scheduled(3, 'charge'), completed(3, 'charge')];
      assert.deepEqual((await play(three, rows, 's2')).sent, ['open_signal_wait 4']);
      const third: Row[] = [opened(4), received('go', 's3', 'eve'), forWait('s3', 'eve', 4)];
      assert.deepEqual((await play(three, [...rows, forWait('s2', 'bob', 1), ...third])).result, ['bob', 'ada', 'eve']);
    });
  });

  test('each wait of a loop takes one signal, in order', async () => {
    const loop = async (ctx: WorkflowContext): Promise<unknown> => {
      await ctx.activity(charge);
      const names: string[] = [];
      while (names.length < 3) {
        names.push(...(await ctx.waitForSignal(go)));
      }
      return names;
    };
    const two: Row[] = [...charged, received('go', 's2', 'bob'), applied('go', 's1', 'ada'), applied('go', 's2', 'bob')];
    assert.deepEqual((await play(loop, two)).sent, ['record_side_effect 2', 'open_signal_wait 3']);
    const third: Row[] = [['SideEffectRecorded', { sequence: 2, result: toEnvelope(null) }], opened(3), received('go', 's3', 'eve'), ['SignalApplied', { signal_id: 's3', signal_name: 'go', signal_wait_id: 'wait-3', sequence: 3, value: toEnvelope('eve') }]];
    assert.deepEqual((await play(loop, [...two, ...third])).result, ['ada', 'bob', 'eve']);
  });

  describe('of a run in which 0.5.6 opened the wait all the same', () => {
    const twice = async (ctx: WorkflowContext): Promise<unknown> => {
      const names = [await ctx.activity(charge), ...(await ctx.waitForSignal(go)), await ctx.activity(ship)];
      return [...names, ...(await ctx.waitForSignal(go))];
    };
    const stuck: Row[] = [...late, opened(2)];
    const bound = (id: string, value: string, sequence: number): Row => ['SignalApplied', { signal_id: id, signal_name: 'go', signal_wait_id: `wait-${sequence}`, sequence, value: toEnvelope(value) }];
    const forWait = (id: string, value: string, sequence: number): Row => ['SignalReceived', { ...received('go', id, value)[1], signal_wait_id: `wait-${sequence}` }];
    const second: Row[] = [forWait('s2', 'bob', 2), bound('s2', 'bob', 2)];
    const other: Row[] = [received('stop', 's2', 'x'), applied('stop', 's2', 'x')];
    const marker: Row = ['VersionMarkerRecorded', { sequence: 3, change_id: 'durable-workflow:signal-wait:2', version: 1, min_supported: 1, max_supported: 1 }];

    test('a second signal that closed the wait stays the first that the workflow gets', async () => {
      const shipped: Row[] = [...stuck, ...second, scheduled(3, 'ship'), completed(3, 'ship')];
      assert.deepEqual(await play(twice, shipped), { outcome: 'completed', result: ['charge', 'bob', 'ship', 'ada'], sent: ['complete_workflow null'] });
      // The task that applies it gives the same as the replay later.
      assert.deepEqual((await play(wait, [...stuck, forWait('s2', 'bob', 2)], 's2')).sent, ['schedule_activity 3']);
      assert.deepEqual((await play(wait, shipped)).result, ['bob', 'ship']);
    });

    test('a timeout that closed the wait stays, and the next wait gets the signal', async () => {
      const timer = { sequence: 2, timer_id: 't', timer_kind: 'signal_timeout' };
      const again = async (ctx: WorkflowContext): Promise<unknown> => {
        await ctx.activity(charge);
        return [await ctx.waitForSignal(go, { timeout: 60 }), await ctx.waitForSignal(go, { timeout: 60 })];
      };
      assert.deepEqual((await play(again, [...late, opened(2, { timeout_seconds: 60 }), ['TimerScheduled', timer], ['TimerFired', timer]])).result, [null, ['ada']]);
    });

    test('any other task of the run ends the wait, and records that', async () => {
      const rows: Row[] = [...stuck, ...other];
      assert.deepEqual((await play(wait, rows.slice(0, -1), 's2', true)).sent, ['record_version_marker 3', 'schedule_activity 4']);
      const released: Row[] = [...rows, marker, scheduled(4, 'ship'), completed(4, 'ship')];
      assert.deepEqual((await play(wait, released)).result, ['ada', 'ship']);
      // The Server still has the wait open and gives it the next signal.
      assert.deepEqual((await play(twice, [...released, forWait('s3', 'eve', 2), bound('s3', 'eve', 2)])).result, ['charge', 'ada', 'ship', 'eve']);
      assert.deepEqual((await play(twice, [...released, forWait('s3', 'eve', 2)], 's3')).result, ['charge', 'ada', 'ship', 'eve']);
    });

    test('a replay outside a task shows the run as it is', async () => {
      assert.deepEqual(await play(wait, [...stuck, ...other]), { outcome: 'open', result: undefined, sent: [] });
    });
  });

  test('a second wait of the same name records that the first took its signal', async () => {
    const both = async (ctx: WorkflowContext): Promise<unknown> => {
      await ctx.activity(charge);
      return [...(await ctx.waitForSignal(go)), ...(await ctx.waitForSignal(go))];
    };
    assert.deepEqual((await play(both, late)).sent, ['record_side_effect 2', 'open_signal_wait 3']);
  });

  describe('in a race', () => {
    const frame = (base: number, index: number, key: string, kind = 'child', kinds = 'mixed'): Record<string, unknown> => {
      const fields = {
        parallel_group_id: `select-calls:${base}:2`,
        parallel_group_kind: kinds,
        parallel_group_mode: 'select',
        parallel_group_base_sequence: base,
        parallel_group_size: 2,
        parallel_group_index: index,
        selection_member_key: key,
        selection_member_index: index,
        selection_member_base_sequence: base + index,
        selection_member_size: 1,
        selection_member_kind: kind,
      };
      return { ...fields, parallel_group_path: [fields] };
    };
    const early: Row[] = [...charged.slice(0, 3), applied('go', 's1', 'ada'), completed(1, 'charge')];
    const race = async (ctx: WorkflowContext): Promise<unknown> => {
      await ctx.activity(charge);
      const { key } = await ctx.race({ work: ctx.child('work'), go: ctx.waitForSignal(go) });
      return [key, await ctx.activity(ship)];
    };

    for (const [name, rows, claimed] of [
      ['applied before the activity ended', early, undefined],
      ['applied after it', late, undefined],
      ['that the task was leased for', charged, 's1'],
    ] as const) {
      test(`a signal ${name} wins, and nothing starts`, async () => {
        assert.deepEqual(await play(race, rows, claimed), { outcome: 'open', result: undefined, sent: ['schedule_activity 2'] });
      });
    }

    describe('whose loser the workflow awaits', () => {
      const members: Record<string, (ctx: WorkflowContext) => PromiseLike<unknown>> = {
        child: (ctx) => ctx.child('work'),
        group: (ctx) => ctx.all([ctx.child('work'), ctx.child('work')]),
        signal: (ctx) => ctx.waitForSignal(stop),
      };
      const awaiting = (member: string) => async (ctx: WorkflowContext): Promise<unknown> => {
        await ctx.activity(charge);
        const loser = (members[member] as (ctx: WorkflowContext) => PromiseLike<unknown>)(ctx);
        const { key } = await ctx.race({ loser, go: ctx.waitForSignal(go) } as never);
        await ctx.activity(ship);
        return [key, await loser];
      };
      const shipped = (rows: readonly Row[], at: number): Row[] => [...rows, scheduled(at, 'ship'), completed(at, 'ship')];

      for (const [member, sent] of [
        ['child', ['start_child_workflow 3']],
        ['group', ['start_child_workflow 3', 'start_child_workflow 4']],
        ['signal', ['open_signal_wait 3']],
      ] as const) {
        test(`starts a ${member} that never started, once and only then`, async () => {
          for (const rows of [early, late]) {
            assert.deepEqual((await play(awaiting(member), rows)).sent, ['schedule_activity 2']);
            assert.deepEqual((await play(awaiting(member), shipped(rows, 2))).sent, sent);
          }
        });
      }

      test('gets the result of a child it started', async () => {
        const rows: Row[] = [...shipped(late, 2), ['ChildWorkflowScheduled', { sequence: 3, child_workflow_type: 'work' }], ['ChildRunCompleted', { sequence: 3, output: toEnvelope('ok') }]];
        assert.deepEqual((await play(awaiting('child'), rows)).result, ['go', 'ok']);
      });

      test('opens a new wait for one that lost after it opened', async () => {
        const opening: Row[] = ['stop', 'go'].map((name, index): Row => ['SignalWaitOpened', { sequence: 2 + index, signal_name: name, signal_wait_id: `wait-${2 + index}`, ...frame(2, index, index === 0 ? 'loser' : 'go', 'signal', 'signal') }]);
        const rows: Row[] = [
          ['WorkflowStarted', {}],
          scheduled(1, 'charge'),
          completed(1, 'charge'),
          ...opening,
          ['SignalReceived', { signal_id: 's1', signal_name: 'go', signal_wait_id: 'wait-3', arguments: encodeArguments(['ada']) }],
          ['SignalApplied', { signal_id: 's1', signal_name: 'go', signal_wait_id: 'wait-3', sequence: 3, value: toEnvelope('ada') }],
          ['SelectionResolved', { selection_group_id: 'select-calls:2:2', member_key: 'go', member_index: 1, outcome: 'completed' }],
        ];
        const next = shipped(rows, 4);
        assert.deepEqual((await play(awaiting('signal'), next)).sent, ['open_signal_wait 5']);
        // A signal for the wait that lost goes to the code that awaits it.
        const taken: Row = ['SignalApplied', { signal_id: 's2', signal_name: 'stop', signal_wait_id: 'wait-2', sequence: 2, value: toEnvelope('now') }];
        assert.deepEqual((await play(awaiting('signal'), [...rows, received('stop', 's2', 'now'), taken, scheduled(4, 'ship'), completed(4, 'ship')])).result, ['go', ['now']]);
      });
    });

    describe('that begins before the Server applied the signal', () => {
      const first = async (ctx: WorkflowContext): Promise<unknown> => {
        let on = false;
        ctx.setSignalHandler(stop, () => {
          on = true;
        });
        const { key } = await ctx.race({ late: ctx.sleep(60), on: ctx.condition('on', () => on) });
        return [key, await ctx.activity(ship)];
      };
      const byWait = async (ctx: WorkflowContext): Promise<unknown> => {
        const { key } = await ctx.race({ work: ctx.child('work'), go: ctx.waitForSignal(go) });
        return [key, await ctx.activity(ship)];
      };
      const start: Row = ['WorkflowStarted', {}];

      for (const [name, code, signal] of [
        ['a condition', first, 'stop'],
        ['a signal', byWait, 'go'],
      ] as const) {
        test(`${name}: nothing starts, and the signal's own task decides the race`, async () => {
          const rows = [start, received(signal, 's1', 'ada')];
          assert.deepEqual(await play(code, rows, undefined, true), { outcome: 'open', result: undefined, sent: [] });
          assert.deepEqual((await play(code, rows, 's1')).sent, ['schedule_activity 1']);
          assert.deepEqual((await play(code, [...rows, applied(signal, 's1', 'ada'), scheduled(1, 'ship'), completed(1, 'ship')])).outcome, 'completed');
        });

        test(`${name}: a run kept in memory goes on the same way`, async () => {
          const rows = [start, received(signal, 's1', 'ada')];
          const workflow = new WorkflowRun(defineWorkflow('late', code, { signals: [go, stop] }) as never, { capabilities, decodePayload: (payload) => fromEnvelope(payload) });
          assert.deepEqual((await workflow.activate(events(rows), undefined, {} as never)).steps, []);
          const next = await workflow.activate(events(rows), { kind: 'signal', signalId: 's1' }, {} as never);
          assert.deepEqual(next.steps.map((step) => (step.kind === 'command' ? step.command['type'] : step.kind)), ['schedule_activity']);
          workflow.dispose();
        });
      }

      test('a signal that no member uses does not hold it', async () => {
        assert.deepEqual((await play(first, [start, received('go', 's1', 'ada')], undefined, true)).sent, ['start_timer 1', 'open_condition_wait 2']);
      });
    });

    test('the first of two decided members wins, and the other signal goes to the next wait', async () => {
      const both = async (ctx: WorkflowContext): Promise<unknown> => {
        await ctx.activity(charge);
        const first = await ctx.race({ stop: ctx.waitForSignal(stop), go: ctx.waitForSignal(go) });
        return [first.key, ...(await ctx.waitForSignal(first.key === 'go' ? stop : go))];
      };
      const sent = [received('stop', 's2', 'now'), applied('go', 's1', 'ada'), applied('stop', 's2', 'now')];
      assert.deepEqual((await play(both, [...charged.slice(0, 3), ...sent, completed(1, 'charge')])).result, ['stop', 'ada']);
      // Signals that are applied after the race began decide it in their order: a task sees only its own.
      assert.deepEqual((await play(both, [...charged, ...sent])).result, ['go', 'now']);
    });

    test('a handler of another signal runs before the signal that decides the race, as it did in its own task', async () => {
      const order: string[] = [];
      const handled = async (ctx: WorkflowContext): Promise<unknown> => {
        order.length = 0;
        ctx.setSignalHandler(stop, () => {
          order.push('stop');
        });
        await ctx.race({ work: ctx.child('work'), go: ctx.waitForSignal(go) });
        order.push('go');
        return ctx.activity(ship);
      };
      const start: Row[] = [['WorkflowStarted', {}], received('stop', 's1', 'now'), received('go', 's2', 'ada')];
      assert.deepEqual((await play(handled, start, 's1')).sent, []);
      assert.deepEqual((await play(handled, [...start, applied('stop', 's1', 'now')], 's2')).sent, ['schedule_activity 1']);
      assert.deepEqual(order, ['stop', 'go']);
    });

    const openRace = (base: number): Row[] => [
      ['ChildWorkflowScheduled', { sequence: base, child_workflow_type: 'work', ...frame(base, 0, 'work') }],
      opened(base + 1, frame(base, 1, 'go', 'signal')),
    ];

    test('a race that 0.5.6 sent replays as it was recorded', async () => {
      const recorded: Row[] = [...late, ...openRace(2)];
      assert.deepEqual(await play(race, recorded), { outcome: 'open', result: undefined, sent: [] });
      const ended: Row[] = [
        ['ChildRunCompleted', { sequence: 2, output: toEnvelope('ok') }],
        ['SelectionResolved', { selection_group_id: 'select-calls:2:2', member_key: 'work', member_index: 0, outcome: 'completed' }],
        scheduled(4, 'ship'),
        completed(4, 'ship'),
      ];
      assert.deepEqual((await play(race, [...recorded, ...ended])).result, ['work', 'ship']);
    });

    test('the race after a decided one is not taken for it', async () => {
      const loop = async (ctx: WorkflowContext): Promise<unknown> => {
        await ctx.activity(charge);
        const names: string[] = [];
        while (names.length < 2) {
          const winner = await ctx.race({ work: ctx.child('work'), go: ctx.waitForSignal(go) });
          names.push(winner.key === 'go' ? String((winner.value as string[])[0]) : 'work');
        }
        return names;
      };
      assert.deepEqual((await play(loop, late)).sent, ['record_side_effect 2', 'start_child_workflow 3', 'open_signal_wait 4']);
      const second: Row[] = [
        ['SideEffectRecorded', { sequence: 2, result: toEnvelope(null) }],
        ...openRace(3),
        received('go', 's2', 'bob'),
        ['SignalApplied', { signal_id: 's2', signal_name: 'go', signal_wait_id: 'wait-4', sequence: 4, value: toEnvelope('bob') }],
      ];
      assert.deepEqual((await play(loop, [...late, ...second])).result, ['ada', 'bob']);
    });

    const conditionRace = async (ctx: WorkflowContext): Promise<unknown> => {
      let who = '';
      ctx.setSignalHandler(go, (value) => {
        who = value;
      });
      await ctx.activity(charge);
      const { key } = await ctx.race({ late: ctx.sleep(60), known: ctx.condition('known', () => who !== '') });
      return [key, await ctx.activity(ship)];
    };

    test('a condition that the signal meets wins, and nothing starts', async () => {
      assert.deepEqual((await play(conditionRace, late)).sent, ['schedule_activity 2']);
      assert.deepEqual((await play(conditionRace, charged, 's1')).sent, ['schedule_activity 2']);
      assert.deepEqual((await play(conditionRace, [...late, scheduled(2, 'ship'), completed(2, 'ship')])).result, ['known', 'ship']);
    });

    test('cancelLosers() has nothing to do for a member that never started', async () => {
      const cancelling = async (ctx: WorkflowContext): Promise<unknown> => {
        let known = false;
        ctx.setSignalHandler(go, () => {
          known = true;
        });
        await ctx.activity(charge);
        const winner = await ctx.race({ late: ctx.sleep(60), known: ctx.condition('known', () => known) });
        winner.cancelLosers();
        return winner.key;
      };
      for (const rows of [early, late]) {
        assert.deepEqual(await play(cancelling, rows), { outcome: 'completed', result: 'known', sent: ['complete_workflow null'] });
      }
    });

    test('a signal that the Server gave to an earlier wait that lost decides the open race', async () => {
      const again = async (ctx: WorkflowContext): Promise<unknown> => {
        const keys: string[] = [];
        for (let races = 0; races < 2; races++) {
          const winner = await ctx.race({ work: ctx.child('work'), go: ctx.waitForSignal(go) });
          keys.push(winner.key);
          if (winner.key === 'go') {
            // The Server doesn't know this winner, and refuses to cancel its loser.
            winner.cancelLosers();
          }
        }
        return [...keys, await ctx.activity(ship)];
      };
      const rows: Row[] = [
        ['WorkflowStarted', {}],
        ...openRace(1),
        ['ChildRunCompleted', { sequence: 1, output: toEnvelope('ok') }],
        ['SelectionResolved', { selection_group_id: 'select-calls:1:2', member_key: 'work', member_index: 0, outcome: 'completed' }],
        ['SignalReceived', { signal_id: 's1', signal_name: 'go', signal_wait_id: 'wait-2', arguments: encodeArguments(['ada']) }],
        ...openRace(3),
      ];
      assert.deepEqual((await play(again, rows, 's1')).sent, ['record_version_marker 5', 'schedule_activity 6']);
      const applied: Row = ['SignalApplied', { signal_id: 's1', signal_name: 'go', signal_wait_id: 'wait-2', sequence: 2, value: toEnvelope('ada') }];
      const marker: Row = ['VersionMarkerRecorded', { sequence: 5, change_id: 'durable-workflow:signal-wait:4', version: 1, min_supported: 1, max_supported: 1 }];
      assert.deepEqual((await play(again, [...rows, applied, marker, scheduled(6, 'ship'), completed(6, 'ship')])).result, ['work', 'go', 'ship']);
    });

    test('a condition race that 0.5.6 sent stays won when its timer fires', async () => {
      const recorded: Row[] = [
        ...late,
        ['TimerScheduled', { sequence: 2, timer_id: 't1', delay_seconds: 60, ...frame(2, 0, 'late', 'timer') }],
        ['ConditionWaitOpened', { sequence: 3, condition_wait_id: 'w3', condition_key: 'known', condition_definition_fingerprint: 'revision:v1:1', condition_wait_occurrence_id: 'ts:condition:v1:1', ...frame(2, 1, 'known', 'condition') }],
        scheduled(4, 'ship'),
        ['TimerFired', { sequence: 2, timer_id: 't1' }],
        ['SelectionResolved', { selection_group_id: 'select-calls:2:2', member_key: 'late', member_index: 0, outcome: 'completed' }],
        completed(4, 'ship'),
      ];
      assert.deepEqual((await play(conditionRace, recorded)).result, ['known', 'ship']);
    });
  });
});
