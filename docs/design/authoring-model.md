# Authoring model: replayed async functions

## Decision

TypeScript workflows are plain `async` functions, replayed from history. The
generator fallback is not needed. All three replay criteria pass on Node
22.18.0, 22 and 24:

| Criterion | Evidence | Result |
| --- | --- | --- |
| Deterministic command ordering across 1,000 randomized replays | `test/workflow/randomized-replay.test.ts` | 1,000 replays of each of the 12 corpus scenarios. Per seed that is about 21,100 tasks (about 4,500 of them warm), 12,000 full cold replays and 4,000 upgrade replays. Every task sends exactly the corpus steps. Checked with seeds 1891 (the CI default), 7 and 424242. |
| Suspended workflows keep nothing alive | `test/workflow/gc.test.ts` with `fixtures/gc-leak.ts` under `--expose-gc` | 3,000 runs are suspended across 6 shapes and 5 lifecycles, with 12,000 objects tracked by `FinalizationRegistry`. All are collected except one run kept deliberately as a negative control. 64 KiB of ArrayBuffer is retained, which is the control's payload. The long-lived worker signal has 0 `abort` listeners afterwards. |
| No fatal `unhandledRejection` from losing or cancelled promises | `test/workflow/unhandled-rejection.test.ts` | In process: 7 targeted cases and 645 corpus replays produce 0 `unhandledRejection`, 0 `rejectionHandled` and 0 rejection warnings. In child processes: 1,245 replays each under the default mode, `--unhandled-rejections=throw` and `--unhandled-rejections=strict`, all exiting 0 with empty stderr. |

`node --test` runs the 111 authoring tests in about 4.5 seconds, or 395 with
the codec suite. The randomized seed and iteration count can be overridden
with `DW_REPLAY_SEED` and `DW_REPLAY_ITERATIONS`.

## The three ordering rules

Workflow code runs without a sandbox. The engine decides every step from three
rules:

1. **Quiescence.** Workflow code runs until the microtask queue is empty, which
   the engine detects with one macrotask hop (`setImmediate`, or `setTimeout`
   where that is missing). Durable calls made in the meantime are intents.
   Nothing is numbered or sent while workflow code is still running.
2. **Slots.** At quiescence, intents become steps in the order they claimed a
   slot:
   - a standalone call claims a slot when it is made;
   - an SDK combinator claims a slot when it is called, and its members take
     consecutive sequences in member position.

   When a member branch reaches its durable call does not matter. Ten
   microtask hops in the first branch and none in the second still give
   sequences 1 and 2.
3. **History order.** The engine applies one history event at a time and lets
   workflow code reach quiescence before the next event. The first failure is
   the first one recorded, and a selection's winner is the member that
   `SelectionResolved` names. Neither ever depends on timing.

A test with a microtask-only scheduler shows that rule 1 is load-bearing.
Without the macrotask hop, a member branch that awaits 20 helpers misses its
group and the task is refused with `group_member_not_ready`.

Record events (`ActivityScheduled`, `TimerScheduled`, `CancellationScopeOpened`,
`ScopeCancellationRequested` and the selection-cancel and delivery records) are
compared with what the code would send at that point. A mismatch is a
`nondeterminism` result naming the authored sequence and the recorded event
type. A step that history has already recorded is acknowledged and not sent
again.

## Authoring surface

```ts
const charge = defineActivity<[Order], Receipt>('orders.charge');

export const fulfil = defineWorkflow('orders.fulfil', async (ctx, order: Order) => {
  const receipt = await ctx.activity(charge, order);
  const s = await ctx.race({ shipped: ctx.activity(ship, order), timeout: ctx.sleep(86_400) });
  await s.cancelLosers();
  return { receipt, outcome: s.key };
});
```

- **Explicit identities.** Every workflow, activity, signal, query and update
  reference takes a wire name string. The name must be 1 to 255 characters,
  well-formed UTF-16, and have no control characters or surrounding
  whitespace. `Function.name` is never read, so minifiers and bundlers cannot
  change a wire name. A function passed where a name belongs is refused with a
  message saying so.
- **Explicit condition keys.** `ctx.condition(key, predicate)` validates `key`
  the same way (at most 191 characters). The key, never the predicate's
  source text, is the wait's identity on the wire.
- **No sandbox, decorators, compiler directives, isolates, bundler or native
  addon.** The package is erasable-syntax ESM, runs directly under Node's type
  stripping, and has no runtime dependencies. `src/` imports no `node:`
  module, so the authoring core is portable.

### Messages and other durable calls

| API | Protocol form |
| --- | --- |
| `ctx.waitForSignal(ref)` | `open_signal_wait` with `signal_name`, resolved by the `SignalApplied` that carries its sequence. Resolves with the signal's argument list. A signal Native applied earlier with no wait open and no handler set is taken without a command. |
| `ctx.setSignalHandler(ref, handler)` | No command. Runs for each signal Native applies outside a signal wait (`SignalApplied` without a sequence). Signals delivered before the handler was set are passed to it when it is set. A throwing handler fails the workflow. |
| `ctx.condition(key, predicate, { timeout, revision })` | Nothing if the predicate already holds. Otherwise `open_condition_wait` with `condition_key`, `condition_definition_fingerprint` (`revision:v1:<revision>`, default revision `1`), `condition_wait_occurrence_id` (`ts:condition:v1:<ordinal>`) and `timeout_seconds`. Re-checked when Native wakes it; a false wake reopens the same logical wait with the remaining timeout. Resolves `true`, or `false` on timeout. |
| `ctx.setUpdateHandler(ref, handler)` | `complete_update` with the handler's result, or `fail_update` with its failure. When an update makes an open condition's predicate hold, `resolve_condition_wait` in the condition-input task. |
| `ctx.setQueryHandler(ref, handler)` | No command. A query task replays the history and calls the handler. |
| `ctx.child(workflow, { args, workflowId, taskQueue, parentClosePolicy, ... })` | `start_child_workflow`. Settles on `ChildRunCompleted`, or rejects with a `ChildWorkflowFailure` on `ChildRunFailed`, `ChildRunCancelled` or `ChildRunTerminated`. A member context's `m.child()` makes a child an all-group member (`parallel_group_kind: child`). |
| `ctx.sideEffect(fn)` | `record_side_effect` with `fn()`'s value. Replay returns the recorded value and does not call `fn`. |
| `ctx.getVersion(changeId, min, max)`, `ctx.patched(changeId)` | `record_version_marker` with `max` at the frontier. Replay uses a recorded marker, and returns `DEFAULT_VERSION` (-1) without a marker when history recorded another step there. `patched(id)` is `getVersion(id, -1, 1) === 1`. |
| `ctx.continueAsNew(args, { workflowType, taskQueue })` | `continue_as_new`, a terminal command. The returned promise never settles. |

Workflow definitions declare the messages they accept:
`defineWorkflow(name, run, { signals, queries, updates })`. The worker
declares them to Native when it registers, and Native refuses a signal,
query or update the worker did not declare. [worker.md](worker.md) describes
how signals, updates and condition wakes are applied live and on replay.

### Combinators and their protocol forms

| API | Protocol form |
| --- | --- |
| `ctx.all(members)` | All-group, `parallel_group_policy: propagate`. Rejects with the first recorded failure. |
| `ctx.all(members, { onFailure: 'cancel_remaining' })` | All-group, `cancel_remaining`. |
| `ctx.allSettled(members)` | All-group, `settle`. Resolves to `PromiseSettledResult`s in member order. |
| `ctx.race({ a, b })` | Two-member selection (`select-calls:<base>:2`, `parallel_group_mode: select`). The winner is the member `SelectionResolved` names, and its failure rejects the race. Returns a `SelectionHandle` whose result is `{ key, index, value }`. |
| `ctx.any({ a, b })` | Selection that settles on the first success. When every member fails it rejects with an `AggregateError` in member order. |
| `handle.cancelLosers()` | `cancel_selection_operation` for each open loser. Valid only after the selection resolves. |
| `ctx.cancellationScope(body, { shieldParent })` | `cancellation-scopes/open`. `scope.cancel(reason)` sends `request_scope_cancellation`. Delivery uses `cancellation-scopes/deliver`. |

Group ids, kinds (`activity`, `timer` or `mixed`), indexes, `parallel_group_path`
and the `selection_member_*` fields are derived exactly as in the corpus.
Selections are admitted only for pairs in `server_capabilities.selection_member_pairs`
(unordered). If the list is missing, the six original pairs are admitted, as
in Go. Scopes need `server_capabilities.cancellation_scopes`.

A member is either a durable promise created in the same scope that hasn't
been sent yet, or a **member branch** `(m) => ...` that makes exactly one
durable call through `m` and may await non-durable helpers first. The branch's
result is the member's result.

### Why only SDK combinators group

`Promise.all([ctx.activity(a), ctx.activity(b)])` reaches the SDK only as two
`then` calls. JavaScript gives no way to tell that from
`const x = ctx.activity(a); const y = ctx.activity(b); await x; await y;`. To
record a group from native combinators, the SDK would have to guess from
timing, and that would break rule 2. So the engine refuses the native form:
at quiescence, if workflow code is waiting on two or more unsettled durable
promises outside a combinator, the task is refused with
`ungrouped_concurrent_await`, and the message names `ctx.all`, `ctx.race` and
the others. Awaiting promises created earlier one at a time stays allowed and
ungrouped. The corpus bindings were updated to record this
(durable-workflow/.github#814).

## Refusal before send

Shapes the protocol cannot express are refused before any step is sent. The
task fails with `outcome: 'refused'`, a typed `Refusal` (`kind`, `message`,
`before_steps`, optional `capability`) and no steps. The run is not closed.
The refusal kinds are:

- `unsupported_selection_shape`
- `unsupported_group_member`
- `group_member_not_ready`
- `group_member_extra_call`
- `group_member_already_started`
- `group_member_scope_mismatch`
- `ungrouped_concurrent_await`
- `operation_outside_activation`
- `operation_after_completion`
- `unsupported_delivery_boundary`
- `unsupported_capability`
- `unsupported_operation`
- `unsupported_history_event`

A refusal never throws into workflow code. The refused call returns a durable
promise that never settles, and the run is halted. Workflow code that would
have caught the error therefore cannot carry on and send something else, and a
refusal can never become an unhandled rejection. When history already holds a
record event past the refused point, the result is reported as
`nondeterminism` instead, so a code change that introduces a refused shape
also shows up as a replay failure.

## Durable promises and rejections

`DurablePromise` is a custom thenable, not a native `Promise`. Its settlement
is stored privately. A native promise is created only when workflow code calls
`then`, `catch` or `finally`, and the SDK's own bookkeeping uses a
non-consuming listener. A loser, a cancelled sibling or a scope-cancelled
call that workflow code never observes is therefore never a rejected native
promise, so Node has nothing to report. Combinators observe their members
through the same listener. When a member is a native thenable, which the SDK
refuses, the SDK attaches a no-op `catch` first, so that member's later
rejection is handled too.

This covers every case in the corpus where a rejection outlives the code that
could observe it:

- `all-failure-caught`: the open sibling settles after the group rejected;
- `race-loser-fails-late`: the loser fails after the winner;
- `race-failure-wins-finally`: the losers are cancelled in `finally`;
- `all-cancel-remaining`: siblings are cancelled;
- `scope-cancel-finally-cleanup`: calls in a delivered scope reject.

It also covers the targeted cases: an activity nobody awaits fails, a race
handle nobody awaits rejects, a branch throws while its sibling is open, a
native-promise member is refused, and a run is disposed mid-await.

## Lifetime and GC

A `WorkflowRun` holds its workflow's closures only through state it owns:
operations, combinators, scopes, the durable promises and the outbox. Nothing
module-level points at a run.

- **Disposal.** `run.dispose()` abandons every durable promise. The promises
  are left unsettled, so no `finally` runs workflow code outside a task. For
  the same reason it does not abort the scope controllers, because that would
  call workflow listeners. It clears the run's maps and drops the definition. A dropped run
  that is never disposed is collected too, because no SDK registry holds it.
- **External signals.** A worker shutdown `AbortSignal` passed as
  `options.signal` gets one listener. That listener reaches the run only
  through a `WeakRef`, so the signal cannot keep the run alive.
  `dispose()` removes the listener. If a run is dropped without disposal, a
  `FinalizationRegistry` removes the listener after the run is collected.
- **Scope signals.** `ctx.signal` and `scope.signal` belong to the run's own
  `AbortController`s. Listeners workflow code adds to them live and die with
  the run.
- **Sticky cache.** `RunCache` is a bounded LRU. It disposes the runs it
  evicts, and it never keeps a closed or disposed run.

The GC test covers six ways a workflow can be suspended at task completion:

- on an activity;
- in a race with a root-signal listener;
- in a group whose member branch awaited first;
- in a cancellation scope with a scope-signal listener;
- on a native promise that never resolves;
- refused.

Each runs under five lifecycles: disposed; dropped; disposed and dropped with
the long-lived worker signal; and kept in and evicted from a sticky cache. It
tracks four objects per run (a closure-only marker holding a 64 KiB payload,
the abort listener, the `WorkflowContext` and the run). The negative control
keeps one run, and the test requires exactly that run's four objects to stay
alive, so a broken check cannot pass.

## Replay and the worker loop

`new WorkflowRun(definition, options).activate(history)` processes one workflow
task. `history` is the normalized history the Server sent: events in
`sequence` order with `event_type` and `payload`. The result is `open`,
`completed`, `failed`, `refused` or `nondeterminism`, with that task's `steps`
in send order. A sticky worker keeps the run and passes the longer history
next time. A cold worker creates a new run from the full prefix. The corpus
tests run both, and they must send identical steps.

Activity results are passed through `options.decodePayload` when one is set.
That is where the Avro Value codec (`src/codec`) plugs in, for example
`decodePayload: (p) => decodePayload(p as string)`. A test decodes recorded
Avro results this way. A decoding error, such as `unsafe_integer` for a
`LongValue` past ±(2^53−1), fails the task, not the workflow, and disposes
the run so it is never reused half-applied. Decoding with `{ longs: 'bigint' }`
accepts such values. A decoding error never rejects the activity's promise
inside workflow code.

## Corpus conformance

`fixtures/async-ordering/scenarios-v1.json` is pinned to a `.github` commit in
`fixtures/manifest.json`, with its SHA-256. `npm run fixtures:verify` checks
it, and `npm run fixtures:refresh -- --pin durable-workflow/.github=<commit>`
moves it. `test/workflow/corpus.test.ts` checks:

- every turn of every scenario;
- the warm concatenation;
- the full cold replay;
- every upgrade translation.

The upgrade translations are:

- `sequential-await`: `same_steps`;
- `all-member-order`, translated with member branches: `same_steps`;
- `all-member-order`, translated with a native async IIFE member:
  `replay_refused`;
- `upgrade-durable-await-detected`: `replay_refused`.

For each `replay_refused` translation, every cut after the recorded event must
give `nondeterminism` at the corpus's `at_sequence` and `recorded_event_type`.

The corpus review found one error. The terminal turn of
`upgrade-durable-await-detected` was cut before the second completion. It was
fixed, with a structural guard, in durable-workflow/.github#813.

## Known limits

- **One message wait at a time.** A signal or condition wait opened while
  another is open is refused with `concurrent_message_wait`, and signal and
  condition waits are not combinator members. The `child+signal`,
  `child+condition`, `group+signal`, `group+condition` and `signal+signal`
  selection pairs are therefore not available.
- **Handlers.** Update handlers cannot await durable calls
  (`update_handler_not_settled`); there are no update validators. Query
  handlers answer synchronously. Signal waits have no timeout; use a
  condition with a timeout.
- **Member branches make exactly one durable call.** Multi-step branches are
  refused with `group_member_extra_call`.
- **Scope delivery** is supported at a standalone activity or timer await.
  Delivery that would land on a group or selection await is refused with
  `unsupported_delivery_boundary`. The worker does not declare cooperative
  cancellation, which scopes need, so it refuses scopes with
  `unsupported_capability`.
- **The concurrent-await check is conservative.** A side-effect `.then` on one
  durable promise while awaiting another also counts as waiting on two, and
  is refused.
- **Side-effect values** are recorded as Avro payload values, and replay
  returns the decoded value. A side effect should return a value the codec
  round-trips unchanged; `undefined` is recorded as `null`.
- Search attributes, memos, local activities and message streams are not
  implemented.
- The engine takes history and returns steps; the worker
  ([worker.md](worker.md)) feeds it Native histories and sends its steps.
  Routes for scope open and delivery are injected. The engine tests use a
  scripted stand-in for the Server.
