# Authoring model: replayed async functions

## Decision

TypeScript workflows are plain `async` functions, replayed from history. The
generator fallback is not needed. All three replay criteria pass on Node
22.18.0, 22 and 24:

| Criterion | Evidence | Result |
| --- | --- | --- |
| Deterministic command ordering across 1,000 randomized replays | `test/workflow/randomized-replay.test.ts` | 1,000 replays of each of the 12 corpus scenarios. Per seed that is about 21,100 tasks (about 4,500 of them warm), 12,000 full cold replays and 4,000 upgrade replays. Every task sends exactly the corpus steps. Checked with seeds 1891 (the CI default), 7 and 424242. |
| Suspended workflows keep nothing alive | `test/workflow/gc.test.ts` with `fixtures/gc-leak.ts` under `--expose-gc` | 4,500 runs are suspended across 9 shapes (one of them a saga awaiting a compensation, another a redriven run) and 5 lifecycles, with 18,000 objects tracked by `FinalizationRegistry`. All are collected except one run kept deliberately as a negative control. 64 KiB of ArrayBuffer is retained, which is the control's payload. The long-lived worker signal has 0 `abort` listeners afterwards. |
| No fatal `unhandledRejection` from losing or cancelled promises | `test/workflow/unhandled-rejection.test.ts` | In process: 8 targeted cases (one of them a saga whose compensation fails) and 645 corpus replays produce 0 `unhandledRejection`, 0 `rejectionHandled` and 0 rejection warnings. In child processes: 1,245 replays each under the default mode, `--unhandled-rejections=throw` and `--unhandled-rejections=strict`, all exiting 0 with empty stderr. |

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
| `ctx.waitForSignal(ref, { timeout })` | `open_signal_wait` with `signal_name`, resolved by the `SignalApplied` that carries its sequence. Resolves with the signal's argument list, which is in its `SignalReceived`. A signal Native applied earlier with no wait open and no handler set is taken without a command. With `timeout` (whole seconds) the command carries `timeout_seconds`; Native schedules a `signal_timeout` timer, and its `TimerFired` resolves the wait with `null`. Several signal and condition waits may be open at once; Native binds a signal to the newest open wait of its name. |
| `ctx.setSignalHandler(ref, handler)` | No command. Runs for each signal Native applies outside a signal wait (`SignalApplied` without a sequence). Signals delivered before the handler was set are passed to it when it is set. A throwing handler fails the workflow. |
| `ctx.condition(key, predicate, { timeout, revision })` | `open_condition_wait` with `condition_key`, `condition_definition_fingerprint` (`revision:v1:<revision>`, default revision `1`) and `timeout_seconds`, once, also if the predicate already holds. `resolve_condition_wait` with the wait's sequence as soon as the predicate holds. See [Conditions](#conditions). Resolves `true`, or `false` on timeout. |
| `ctx.setUpdateHandler(ref, handler, { validator })` | `complete_update` with the handler's result, or `fail_update` with its failure. The answers go first in the completion, in the order of the updates. A `validator` for an update listed in `defineWorkflow(..., { updateValidators })` runs in an update validation task before Native accepts the update; see [worker.md](worker.md#update-validation-tasks). |
| `ctx.setQueryHandler(ref, handler)` | No command. A query task replays the history and calls the handler. |
| `ctx.child(workflow, { args, workflowId, taskQueue, parentClosePolicy, ... })` | `start_child_workflow`. Settles on `ChildRunCompleted`, or rejects with a `ChildWorkflowFailure` on `ChildRunFailed`, `ChildRunCancelled` or `ChildRunTerminated`. A member context's `m.child()` makes a child an all-group member (`parallel_group_kind: child`). See [Child retries](#child-retries) for `retryPolicy`. |
| `ctx.upsertMemo(entries)` | `upsert_memo` with `entries`, an Avro payload envelope of the map (`null` deletes a key). Native records `MemoUpserted` at the command's sequence. Keys match `^(?!-?[0-9]+$)[A-Za-z0-9_.:-]{1,64}$`. |
| `ctx.upsertSearchAttributes(attributes, types)` | `upsert_search_attributes` with plain JSON `attributes` (`null` clears one) and optional `attribute_types` (`string`, `keyword`, `keyword_list`, `int`, `float`, `bool`, `datetime`). Native records `SearchAttributesUpserted`. Each name must be registered in the namespace. A value goes out as written. If the Server refuses it, the run waits and goes on with corrected code. |
| `ctx.sideEffect(fn)` | `record_side_effect` with `fn()`'s value. Replay returns the recorded value and does not call `fn`. If `fn` throws, the value is `{ type: "durable-workflow.side-effect-failure", exception_type, message, non_retryable, details? }`, and the call rejects with an `ApplicationFailure` made from it, in the first run as on replay. |
| `ctx.now()` | No command. The replay-safe clock whose cases are in [`fixtures/replay-clock`](../../fixtures/replay-clock), in milliseconds: the task's `replay_clock` at entry, then the latest `recorded_at` (`reused_recorded_at` after a redrive) of an activity, timer, child, service call or wait timeout whose result the workflow has gone on with. A result that nobody has awaited leaves it: history lists what ended while a task ran before the task's own steps, so replay can't tell whether the task knew of it. A group moves it to its latest member and a selection to its `SelectionResolved`; the loser's outcome doesn't count. A signal wait moves it to the signal's `SignalReceived`, never back. A condition that became true moves it to the `resolved_at` of its `ConditionWaitSatisfied`, or to the task's start before that is recorded. Signal handlers, side effects, local activities and cancellations leave it. 0.7.0 moved it with a result that nobody had awaited, too. If a cold replay diverges after code read a time that 0.7.0 would have read differently, the run replays once more with that clock. Without a proved start, a read before the first result fails the task with `replay_clock_unavailable`. |
| `ctx.appendWorkflowStream(name, items, { maxPendingItems })`, `ctx.closeWorkflowStream(name, { retentionSeconds })`, `ctx.failWorkflowStream(name, reason, { retentionSeconds })` | `record_side_effect` with the result `null` and a `workflow_stream` directive: `operation` `append`, `close` or `error`, `stream_name`, 1 to 100 inline `items`, and `command_ordinal`, which counts the run's directives. The worker encodes the items and adds `command_identity` (the task's `workflow_command_id` or `task_id`) and each item's `idempotency_key` `dw-stream:<identity>:<ordinal>:<index>`, as the other SDKs do, so a repeated completion writes an item once. Native applies it with the completion. Replay takes the `SideEffectRecorded`. The test environment has no streams and refuses a directive with `unsupported_capability`. A stream that has ended or is full makes Native refuse the completion (`stream_closed`, `stream_errored`, `stream_full`), and the task fails. |
| `ctx.serviceOperation(ref, { namespace, args, ... })`, `ctx.startServiceOperation(ref, ...)` | `start_service_operation` with `endpoint_name`, `service_name`, `operation_name`, the Avro `request_payload` (the argument list), `mode_override` and `wait_for` (`sync` and `completed`, or `async` and `accepted`). Without `idempotencyKey`, Native derives one from the run and the sequence. Native records `ServiceCallStarted` at the sequence and later `ServiceCallCompleted`, `ServiceCallFailed` or `ServiceCallCancelled`; a call that ends with its admission records only that event. A call that waits for its admission settles at `ServiceCallStarted`. Replay compares the names, the namespace and what the call waits for, and not the arguments. The run's cancellation is delivered at `call_kind: service_operation`, for which the worker registers `nexus_cooperative_cancellation`; Native releases the task until the target has closed. The call is refused in a scope, during cancellation cleanup and as a combinator member, because Native refuses it there. Needs the command in `supported_workflow_task_commands`. |
| `ctx.localActivity(ref, ...args)` | `record_local_activity`, sent after the worker ran the activity's attempts in its own process during the task. Settles with the result, or rejects with an `ActivityFailure`, before workflow code continues. Replay settles it from the recorded `ActivityScheduled` (`execution_mode: local`) and terminal event, and does not run it. See [Local activities](#local-activities). |
| `ctx.getVersion(changeId, min, max)`, `ctx.patched(changeId)` | `record_version_marker` with `max` at the frontier. Replay uses a recorded marker, and returns `DEFAULT_VERSION` (-1) without a marker when history recorded another step there. `patched(id)` is `getVersion(id, -1, 1) === 1`. |
| `ctx.deprecatePatch(changeId)` | `getVersion(changeId, -1, 1)` with the result discarded, as in the Go, Python and Rust SDKs. It replaces `patched(changeId)` at the same place once no open run took the legacy branch: a new run records the same marker (version 1), and runs that recorded it still find a matching call. |
| `ctx.historyBudget()` | `record_side_effect` with `{ type: "durable-workflow.history-budget", event_count, size_bytes, fan_out, continue_as_new_recommended, pressure, pressure_dimensions }`, the value the Go, PHP, Python and Rust SDKs record, read from the workflow task's `total_history_events` (or `last_history_sequence`, or the history the run received), `history_size_bytes`, `history_fan_out`, `continue_as_new_recommended`, `history_budget_pressure` and `history_budget_pressure_dimensions`. Resolves with a frozen `HistoryBudget` (`eventCount`, `sizeBytes`, `fanOut`, `continueAsNewRecommended`, `pressure`, `pressureDimensions`); a missing figure is `null`. Replay returns the recorded reading. A recorded side effect at that position that does not have exactly these fields, with the tag, is nondeterminism. |
| `ctx.scheduleOrigin()` | No command. The run's first `ScheduleTriggered` event (recorded before `WorkflowStarted`) as `{ scheduleId, occurrenceTime, triggerNumber }`, or `null` when no schedule started the run. `occurrenceTime` is the time the scheduler evaluated, and `null` for a fire recorded without one, such as a manual trigger. |
| `ctx.signalExternalWorkflow(target, signal, ...args)` | `signal_external_workflow` with `workflow_id`, `run_id` (from `{ workflowId, runId }`, or `null`), `signal_name` and the Avro `arguments`; it takes the next authored sequence. Native delivers the signal in the completion, keyed on the target as `workflow-signal:<run id>:<sequence>`, and records `ExternalSignalRequested` and then `ExternalSignalDelivered` or `ExternalSignalFailed` at that sequence. The promise settles on the next task with an `ExternalSignalResult`: `delivered`, `outcome` (`delivered`, `target_not_found`, `target_closed`, `rejected`), `reason`, `message`, the target ids, `requestId` and `retained`. A failed outcome is a result, not a rejection. Replay settles it from the recorded outcome and sends nothing; a different target, run or signal name at the recorded sequence is nondeterminism. A signal in a cancellation scope is `unsupported_operation`, and as a combinator member `unsupported_group_member`. |
| `ctx.messageStream(name).receive(maxItems)`, `.receiveOne()` | No command of its own. Native delivers each appended message as the reserved signal `__durable_workflow_message_stream` (`schema: durable-workflow.v2.message-stream.message`, `stream_name`, `message_id`, `position`, `payload_envelope`); the run holds messages by stream in position order, dropping one at or below the stream's cursor or with a held position or message id. A receive with no held message opens `open_condition_wait` with `condition_key: message-stream:<name>:<cursor>`, which a message satisfies. It resolves with up to `maxItems` (1 to 100) held messages, frozen `{ streamName, messageId, position, args }`, and moves the cursor to the last. Each completion sends `message_stream_cursors` (`{ stream_name, through_position }` per stream the run consumed) and `message_stream_waits` (`{ stream_name, after_position }` per stream a receive waits on); Native records `MessageCursorAdvanced`. A continued run receives a cursor checkpoint (`schema: durable-workflow.v2.message-stream.cursor`, `through_position`) and the unconsumed messages; checkpoints count from the run's history before the first task. Replay delivers each one at its `SignalApplied`. A receive is awaited on its own (not a combinator member), as in the PHP, Python and Rust SDKs. Stream names are 1 to 128 of `[A-Za-z0-9._:-]`. |
| `ctx.continueAsNew(args, { workflowType, taskQueue, targetBuild })` | `continue_as_new`, a terminal command. The returned promise never settles. `targetBuild` (`inherited` or `promoted`) is sent as `target_build` at protocol 1.21. |

Workflow code also reads its run's identity and logs without repeating
itself on replay:

| API | What it reads |
| --- | --- |
| `ctx.workflowId`, `ctx.runId` | The task's `workflow_id` and `run_id`, which the worker passes to the run. Offline, the `workflow_instance_id` and `workflow_run_id` of the run's `WorkflowStarted` event, or the `workflowId` and `runId` options. A run started by continue-as-new keeps the workflow id and has its own run id. Reading them sends nothing. |
| `ctx.logger.debug/info/warn/error(message, fields)` | Writes to the worker's `logger` (the run's `logger` option offline) with `workflowId`, `runId` and `workflowType` added, while the run executes code for the first time. It drops the record while the run replays: until the history cursor passes the last event an earlier task wrote (a recorded step, or a `SignalApplied`, `UpdateApplied`, `UpdateCompleted` or `ConditionWaitSatisfied` its completion recorded), unless the task has reached its own signal, update or condition claim. Query tasks and update validation replay without a logger, and a call outside a task writes nothing. A sink that throws is ignored. A task that fails and is retried runs its new code again, so it can write those records again, as in the Go, PHP, Python and Rust SDKs. |

Workflow definitions declare the messages they accept:
`defineWorkflow(name, run, { signals, queries, updates })`. The worker
declares them to Native when it registers, and Native refuses a signal,
query or update the worker did not declare. [worker.md](worker.md) describes
how signals, updates and condition wakes are applied live and on replay.

A definition may also carry a revision:
`defineWorkflow(name, run, { revision: 'orders-2' })`, 1 to 128 ASCII
letters, digits, dots, underscores or hyphens, starting with a letter or
digit. The worker registers it as the definition fingerprint
`revision:v1:<revision>`, as a Go worker registers the same
`WorkflowRegistrationOptions.Revision`. Native records the fingerprint at
start, pins the run's tasks to workers that register it, and redrives a
failed run only while the workers on its task queue still register it
([client.md](client.md#redrive)). Keep the revision when the code changes
compatibly (a refactor, a rebuild or a move to another file), and change it
when the workflow would replay its existing histories differently. A
definition without a revision registers no fingerprint, and its runs cannot
be redriven. The PHP and Python SDKs compute a fingerprint from the
workflow's source, and the Rust SDK takes the source text; a bundled or
minified TypeScript function has no reliable source text, so the revision
is explicit, as in Go.

### Combinators and their protocol forms

| API | Protocol form |
| --- | --- |
| `ctx.all(members)` | All-group, `parallel_group_policy: propagate`. Rejects with the first recorded failure. |
| `ctx.all(members, { onFailure: 'cancel_remaining' })` | All-group, `cancel_remaining`. Native records the open siblings' cancellations with the failure, so the SDK sends no cancellation commands. A member whose `cancellationPolicy` is `wait_cancellation_completed` is refused with `unsupported_group_member` before anything is sent, because Native does not admit it. |
| `ctx.allSettled(members)` | All-group, `settle`. Resolves to `PromiseSettledResult`s in member order. |
| `ctx.race({ a, b })` | Two-member selection (`select-calls:<base>:<size>`, `parallel_group_mode: select`). The winner is the member `SelectionResolved` names, and its failure rejects the race. Returns a `SelectionHandle` whose result is `{ key, index, value }`. Members may be activities, timers, children, signal waits, conditions, or a `ctx.all()` of children; the pair must be one the Server admits (activity+timer, child+signal, child+condition, group+signal, group+condition, signal+signal, child+timer, group+timer, timer+condition), and any other pair is refused with `unsupported_selection_shape` before anything is sent. See [Waits as combinator members](#waits-as-combinator-members). |
| `ctx.any({ a, b })` | Selection that settles on the first success. When every member fails it rejects with an `AggregateError` in member order. |
| `handle.cancelLosers()` | `cancel_selection_operation` for each open activity or timer loser. Valid only after the selection resolves. A losing condition needs no cancellation. A losing child, child group or signal is refused with `wrong_call`, also if it has ended or never started, because Native cancels only activity and timer losers. To cancel a child, run the race in a cancellation scope and cancel the scope. |
| `ctx.cancellationScope(body, { shieldParent })` | `cancellation-scopes/open`. `scope.cancel(reason, { cleanupTimeoutSeconds })` sends `request_scope_cancellation`. Delivery uses `cancellation-scopes/prepare` and `cancellation-scopes/deliver`; see [Cancellation](#cancellation). |
| `ctx.cancellationShield(body)` | Nothing. It holds back `deliver-cancellation`; see [Sagas](#sagas). |
| `defineActivity(name, options)`, `withActivityOptions(ref, options)` | `schedule_activity` fields: `queue`, `start_to_close_timeout`, `schedule_to_start_timeout`, `schedule_to_close_timeout`, `heartbeat_timeout`, `retry_policy` and `cancellation_policy` (`try_cancel`, `wait_cancellation_completed` or `abandon`; `abandon` needs a schedule-to-close timeout). A retry policy sends only what it names, and the Server fills in the rest: no limit on attempts, and waits of 1, 2, 4 and so on up to 100 seconds. |
| `ctx.child(workflow, { cancellationPolicy })` | `cancellation_policy` on `start_child_workflow`: what a cancellation does to the child, of its scope, of the run or by a `cancel_remaining` group. Always sent, by default as `try_cancel`; the Server records `abandon` for a command without it. A child outside of a scope that nobody waits for runs on, whatever its policy. |

A condition of an all-group that already holds is opened with the other members
and named true in the same completion.

Group ids, kinds (`activity`, `timer` or `mixed`), indexes, `parallel_group_path`
and the `selection_member_*` fields are derived exactly as in the corpus.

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

### Why a member branch makes one durable call

A branch such as `(m) => m.activity(a).then((x) => m.activity(b, x))` is
refused with `group_member_extra_call`, and neither the Go nor the Rust SDK
offers it. The protocol has no sound place for the second call:

- **A group's leaves are admitted together.** Native admits every leaf of a
  new all-group in one completion, each at its own sequence, and refuses a
  completion that names only some of a group's leaves (`docs/contracts/parallel-all-groups.md` and `validate_batch` in
  `src/runtime/all_groups.rs` in the Server). The second call depends on the
  first call's result, so it cannot be in that completion, and a later
  completion cannot add it to the group.
- **Sending it outside the group changes the group's meaning.** Native
  applies `propagate`, `cancel_remaining` and `settle`, and resolves a
  selection, from the leaves it admitted. A follow-on call sent as an
  ungrouped command would not be cancelled with `cancel_remaining`, would
  not count toward a race, and Native would treat the group as finished
  once its leaves were, while the branch was still running. Replay could not tell it apart from code that awaited
  the same calls one after another.

A branch can await non-durable helpers before its one call. For more steps,
use a child workflow as the member (`m.child(...)`), or sequence the steps
after the combinator settles.

## Refusal before send

Shapes the protocol cannot express are refused before any step is sent. The
task fails with `outcome: 'refused'`, a typed `Refusal` (`kind`, `message`,
`before_steps`, optional `capability`) and no steps. The run is not closed.
The refusal kinds are:

- `wrong_call`: a call got an argument or an option that it doesn't take. The
  message names the call and the value.
- `unsupported_selection_shape`
- `unsupported_group_member`
- `group_member_not_ready`
- `group_member_extra_call`
- `group_member_already_started`
- `group_member_scope_mismatch`
- `cancelled_scope_loop`
- `ungrouped_concurrent_await`
- `step_never_awaited`
- `operation_outside_activation`
- `operation_after_completion`
- `unsupported_capability`: something the test environment doesn't have
- `unsupported_operation`
- `unsupported_history_event`
- `undeclared_signal`: a new wait or handler for a signal that isn't in the
  workflow's `signals`. Replaying a recorded wait isn't refused.

A refusal never throws into workflow code. The refused call returns a durable
promise that never settles, and the run is halted. Workflow code that would
have caught the error therefore cannot carry on and send something else, and a
refusal can never become an unhandled rejection. When history already holds a
record event past the refused point, the result is reported as
`nondeterminism` instead, so a code change that introduces a refused shape
also shows up as a replay failure.

All checks of a call's arguments and options run inside `guarded()`, which
turns a `WrongCallError` into the refusal `wrong_call`. A new check throws one
with `wrongCall(rule, value)` and needs nothing else. A reference from
`defineActivity` or `withActivityOptions` can be made from data just before the
call, so it keeps what is wrong with it until it's called or implemented.
Outside workflow code, for example in the client, the same error is an ordinary
`TypeError`.

`step_never_awaited` covers activities, timers and groups of them. It is raised
when the workflow returns or continues as new while a step that it called in
the same task was never awaited, so the step would never start. It is also
raised when a step's promise is sent in place of its result, by itself or
inside a text, and when reading a property that only the result has ends in a
`TypeError`. The promise notes such reads and conversions, which is how these
cases are told apart from the workflow's own errors. Text in a log is allowed.
A workflow that throws anything else fails as usual.

A step that nobody awaited is only logged when it started, unless it completed:
whether it ends before the workflow does is a matter of timing. It is also only
logged when the workflow got past another `await` after the call, such as a
local activity or a signal that was already there: that outcome may have
decided that the step isn't needed. `ignore()` leaves out the `await` on purpose. Losers of a selection,
steps in a scope whose cancellation was requested, and runs whose cancellation
was requested are exempt.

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

Native promises that the code itself leaves behind are another matter: an
`async` function nobody awaits, or one awaited only after a later step. Node.js
ends the process for them, and the next worker that gets the task would end too.
`src/worker/rejections.ts` ties each to its run or attempt:

- **Whose it is.** The worker runs workflow and activity code in an
  `AsyncLocalStorage` context, and Node.js reports a rejection in the context
  of its promise. Workflow code keeps its owner for good. An attempt gives it
  up one turn after its function has settled.
- **What fails.** The workflow task fails with the type `UnhandledRejection`,
  and the kept run is dropped, so the next attempt replays from the start. A
  query or an update validation fails alone. An activity attempt fails with the
  error itself.
- **All others.** A listener switches off what Node.js does by default. So the
  worker's listener collects the rejections that aren't its own and rejects
  them once more in a turn of their own, while the listener is off. Node.js
  then treats them as it would without a worker: the same message, exit code
  and events. The listener is back before any other code runs. If the
  application listens for them itself, nothing is rejected again.
- **One listener for each process,** counted by its workers, also across copies
  of this package. A worker that stops doesn't change it for the others.

`test/worker/rejections.test.ts` sends random bursts from two workers and from
outside while a third starts and stops, and counts that each arrives once where
it belongs.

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
That is where the Avro Value codec (`src/codec`) plugs in: the worker gives a
`WorkflowRun` its decoder. `replay(definition, history)` decodes recorded Avro
envelopes by itself, reads the input from the history or the export, and
throws when it can't read a payload. A decoding error, such as `unsafe_integer` for a
`LongValue` past ±(2^53−1), fails the task, not the workflow, and disposes
the run so it is never reused half-applied. For a payload history records,
`activate` throws `HistoryPayloadError`, a `CodecError` that names the event
type and history position, which the worker reports as
`payload_type_mismatch` (see [worker.md](worker.md#the-codec-at-the-wire-boundary)). Decoding with `{ longs: 'bigint' }`
accepts such values. A decoding error never rejects the activity's promise
inside workflow code.

A redriven run starts with Native's `StartAccepted` and a `WorkflowStarted`
with `recovery_kind: redrive`, followed by the steps it copied from the
failed run, each marked `reused_from_run_id`: completed activities (an
`ActivityCompleted` without its `ActivityScheduled`, which records the step
and its result at once), fired timers, side effects and version markers.
Replay matches them as it matches the steps the run recorded itself, so the
workflow code takes the reused results and sends only the failed activity
again. An activity failure that escapes the workflow, as is or through
`Error.cause`, names its step on `fail_workflow`
(`failed_step_sequence`, `failed_activity_execution_id`), which is what
makes the run redrivable; `test/workflow/redrive.test.ts` and the recorded
fixture `fixtures/replay/redrive.json` cover both.

**What has to match.** The type and the order of the steps, and what identifies
each one: an activity's type, a child's type and its `workflowId`, a signal's
name, a condition's key and version, the scope around the step, the members of a
group or race, and whether a group waits for all its members. The option
`changedArguments` decides about arguments. No other option is compared, and the
recorded one counts: a recorded `shield_parent` decides which cancellation
reaches the scope, and a recorded `cancellation_policy` whether the delivery
waits for the activity. All five SDKs follow this rule
(`conformance/continued-runs` in https://github.com/durable-workflow/.github).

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

## Cancellation

Cancellation is cooperative and follows Native's `cancellation_scopes` v1
contract, as the other SDKs do.

**Opening.** A scope takes the next authored sequence through
`cancellation-scopes/open`. If the task already authored commands before the
scope, Native requires them committed first
(`cancellation_scope_sequence_mismatch` otherwise), so the engine sends them
through `cancellation-scopes/checkpoint` and leaves them out of the completion.
A checkpoint takes every command that doesn't end the run.
Each checkpoint has a random `checkpoint_id`: two of one task can start at the
same sequence, because the answer to an update takes none.

**Members.** A scoped call carries `cancellation_scope_id`. Before sending,
the engine checks the call's kind against `member_kinds`, an activity's or
child's `cancellation_policy` against `activity_cancellation_policies` and
`child_cancellation_policies`, and refuses a child inside a group in a
scope, which Native does not admit.

**Delivery.** `scope.cancel(reason, { cleanupTimeoutSeconds })` records
`request_scope_cancellation`. The Server allows 30 seconds without the option.
Replay doesn't compare it: the recorded time applies.
Native then wakes the run with `CancellationScopeRequested`, and the engine
delivers the cancellation at the boundary the workflow awaits, once the task
has nothing else to send:

| Awaited | `call_kind` | Sequence fields |
| --- | --- | --- |
| an activity, timer, child, signal or condition wait | `activity`, `timer`, `child`, `signal`, `condition` | `sequence` of the call |
| an all-group | `parallel` | `sequence` of the first leaf, `sequence_span` the leaf count |
| a race or `any` selection, resolved or not | `selection_handle` | `sequence` the next authored sequence (the handle consumes it), `operation_sequence` and `operation_sequence_span` the members |

A condition wait that a signal woke in vain is open again at a later sequence,
and the cancellation is delivered at that latest opening. Replay also accepts a
recorded delivery that names an earlier one. A condition that already held
recorded nothing, so a later wait's delivery never belongs to it.

If the awaited call finishes after the request and before the delivery, the
cancellation still arrives at that call, and its outcome isn't used. The engine
can't leave the delivery to a later task: Native offers a task for the request
only while the run has no other open one, so the task that brings the outcome
may be the last (#130). Once history records a later step, a task has already
gone on from the outcome, and the delivery waits for the next awaited call.

`any` exists only in the SDK. For Native a selection is decided by the first
member that ends, also by a failure. A signal for the other member still
arrives, but a condition's wait is over, so the engine opens the condition
again as a wait of its own, right after the failure.

A scope opens once all that history has before it has reached the workflow, and
once the local activities and true conditions called before it have ended. A
scope that opens behind `scope.cancel()` opens in the next task. The signals and
updates that come before that are handled before the scope opens, and a replay
does it in the same order.

If the workflow waits for nothing in the scope, but steps of the scope still
run, the engine delivers the cancellation at the first of these steps, also if
workflow code doesn't await it (#245). It first records the task's other steps
in a checkpoint. The workflow goes on where it waits. It sees the cancellation
where history has `CancellationScopeDeliveryPrepared`, also when the Server
still waits for a step to stop. A later task then delivers again, so that the
Server can record `CancellationScopeDelivered`. Steps with the policy `abandon`
run on, and a scope that has no others open is left alone.

When the run itself is being cancelled, a scope starts no new step either. A
scope's delivery then takes the place of a wait that was never sent,
as the run's delivery does (see "A cancellation that arrives before the next
step"). A group or selection is one `parallel` boundary here too, but Native
counts every member: the next step comes after the whole span.

The worker calls `prepare` then `deliver`. On delivery the engine rejects the
boundary and every unsettled call in the scope and its unshielded descendants
with `CancelledError` (`scopeId`, `reason`) and aborts `scope.signal`.
Workflow code may catch it and carry on, for example with cleanup outside the
scope. In replay the delivery happens exactly at the recorded
`CancellationScopeDeliveryPrepared`.

Native holds a delivery while a `wait_cancellation_completed` activity has
not acknowledged its stop (`cancellation_scope_activity_stop_not_acknowledged`)
or a child's close is not established. The task then ends with no steps. The
activity's stop or the child's close wakes the run to deliver again, and so
does the end of the Server's wait. It ends with the stop, with the activity's lease or one of its time limits, or at
the limit in the Server's `docs/contracts/worker-cancellation.md`. So a replay
takes any `evidence_source` of `ActivityCancellationAcknowledged`, and a
delivery behind a child without `ChildCancellationResolved`. An `abandon` activity is not fenced
and runs on, but the workflow sees the cancellation at the call it waited on.

The run's own delivery is held in the same way. What Native records meanwhile
(`ActivityCancelled`, `ChildCancellationRequested`, the child's close) doesn't end
the wait: when the work has stopped, the engine asks again and the workflow sees
the cancellation at that wait
(https://github.com/durable-workflow/sdk-typescript/issues/140).

**One order for the first run and every replay.** History alone decides what the
workflow is told next, in the first run as in a replay:

- **After a delivery,** the worker reads the events recorded since the task
  began, and the run goes on from them, the delivery included
  (`recordedSince()`). An outcome can be recorded while the task delivers, and
  only history says which came first. If the read fails, the task fails, and the
  next attempt replays from the recorded delivery; no command was sent before
  (https://github.com/durable-workflow/sdk-typescript/issues/120).
- **A step and its record** have the same number (`#recordAt()`). A delivery that
  this run hasn't made yet matches no step. When history reaches it, the pending
  cancellation that it names arrives at the wait with that number, also if the
  delivery took the place of a step that was never sent. If the workflow waits
  somewhere else, it arrives at the step with that number, which history has
  already. Anything else is nondeterminism (`#deliverRecorded()`).
- **What a task ends itself,** a local activity or a condition that is true,
  comes once the workflow has all that its task had read (`#dueEnd()`). In the
  task itself that is the whole history. In a replay the `history_sequence` of
  the recorded condition says how much it was, and what was recorded while the
  task ran comes later.

**When the workflow ends,** the Server stops its open activities and timers, but a
child or a service call goes on. So if one still runs in a cancelled scope, the
task first sends its steps, the request among them, and delivers. Then it ends the
run (`#leftRunning()`). Workflow code hears nothing of that delivery, because
it could start another step.

Only the first run decides when to ask for a delivery, because a replay can't: it
finds the delivery in history. The request can't contradict the replay, as the
run takes the order from history again right after it. `WorkflowTestEnvironment`
records a task's routes when the task calls them, as a Server does.

**An outcome recorded before the delivery.** Native refuses a delivery only at a
wait that closed before the request. An activity, a timer or a child can
therefore finish while the task that delivers is running, and history then lists
the outcome before the delivery. The task didn't know of it, so the run leaves it
out, and the step is still open when the delivery comes (`#endedUnseen()`). It
makes no difference whether the workflow waited there already, or only later, for
example behind a local activity. An outcome that leaves a group open keeps its
place, because the workflow may have read that member by itself. A signal isn't
left out: it goes to the next wait (`#deliveryBefore()`). Times aren't used, as
Server nodes can have different clocks.

**The run's own cancellation.** `handle.cancel()` records
`CooperativeCancellationRequested`. The engine delivers it at the root
scope's awaited boundary through `deliver-cancellation`, which Native records
as `CooperativeCancellationDelivered` after fencing that boundary only. The
awaited call rejects with `CancelledError` (`scopeId` `root`) and
`ctx.signal` aborts. Cleanup may then schedule more calls, and whatever the
workflow closes with is recorded as `WorkflowCancelled` with
`cancellation_cleanup`. If Native releases the task instead (`delivered:
false`), the result is `outcome: 'released'` and the worker reports nothing.
`handle.terminate()` closes the run at once. The error's
`cancellationCause` is `cancellation`, and its `request` holds what Native
recorded with the request: who asked, why, when, until when cleanup may run,
and the parents' requests that led to this one. The workflow sees it only at
the delivery, so a replay sees it at the same place. For timeout cleanup it is
the Server's own request. A scope's error has both if the scope was cancelled with
the run.

**Work that ends between the request and the delivery.** No worker may be free
when the run is cancelled, and the activity, timer, child or signal that the
workflow waits for can arrive before one is. History then lists the outcome after
the request, and the engine still delivers at that wait, as Python and Rust do
and as a scope does. The workflow might have no later step where it could see the
cancellation, and would close without its cleanup
(https://github.com/durable-workflow/sdk-typescript/issues/145).
The outcome counts, and the next step sees the cancellation, in these cases:

- The outcome came before the request.
- History has a later step, so an earlier task went on from the outcome.
- The step started after a scope had seen its cancellation, in a shield, so it's a
  cleanup.

**A cancellation that arrives before the next step.** The request can be
recorded before the run's first task, or between two steps. The step the
workflow then waits on isn't sent, because it would only be started to be
cancelled. The delivery takes the step's place:

- A single call is delivered at the call's own kind and sequence.
- A group, a race or an `any` that was never sent is delivered as one
  `parallel` boundary with its member count as `sequence_span`. The delivery
  still takes one sequence, so the first cleanup step comes right after it.
  Go counts the same way; PHP, Python and Rust count every member.
- Steps before it in the same task, such as a side effect, a call that isn't
  awaited or the answer to an update, go first, in a checkpoint. The same task
  then delivers.
- If other steps follow the one that the workflow waits for, all of them have
  their sequences already. So all are sent, and the delivery is at the started step.
- A service call in that checkpoint can end with its admission. The task reads
  that from history before it delivers, because nothing can be delivered at a
  step that has ended.

After the delivery, the cleanup can use every step
(https://github.com/durable-workflow/server/issues/2073). The deadline is its only
limit. `ctx.continueAsNew()` closes the run as cancelled and starts no other.

**A run cancelled while the workflow waits in a scope.** Native sends the request
on to every unshielded scope, so there are two deliveries: the scope's, and then
the run's where the scope's error leaves the outermost scope
(https://github.com/durable-workflow/.github/issues/904). Both happen in one task,
because Native may not offer another. The code outside gets one error for both, with
the scope's `scopeId`, `ctx.signal` is aborted, and the next step is a normal cleanup
step.

| The scope's error | The run's delivery |
| --- | --- |
| leaves the outermost scope, as it is or as the `cause` of another error | there |
| leaves only an inner scope | none yet |
| is caught inside, or replaced by an error that doesn't name it | at the next step outside, which is interrupted |
| comes from a request of the workflow for the scope, made before the run's | at the next step outside |
| comes out at a wait outside, for a step of a scope that has ended, also if the step has already failed | at that wait |
| can't come, because a shield is around the scope | at the first step after the shield |

- **The event** is `CooperativeCancellationDelivered` with the `call_kind`
  `cancellation_scope`. It takes the next sequence. A scope that nothing is delivered at
  takes none.
- **Holding the error.** The engine settles the scope's promise only after the delivery, so
  workflow code can't make a step before it. For a step of a scope that has ended, it holds
  what the scope's delivery settles.
- **Steps before the exit** that aren't sent yet go first, in a checkpoint.
- **Replay** expects the delivery at the exit. A step or another delivery in its place is
  nondeterministic. Without either, the task asks for it. An outcome that history lists before
  the delivery came while the task was running, so the workflow sees it afterwards.

A query replays without delivering anything. It sees the workflow as it was
before the cancellation.

**How the cleanup went.** The Server goes by a marker on `fail_workflow`:
`failure: { interruption: "cancellation" }`, or `"timeout_cleanup"` at the run's
time limit. The engine sends it only for an error that it raised itself for the
run's own request. In a scope it knows them by the `lineage` of the
`CancellationScopeRequested`: one of its entries has `scope_id: "root"` and the
request of this run. In a child, the parent's request comes before it. A
cleanup that cancels a scope of its own and ends with that cancellation has no
such entry, so history says that it failed
(https://github.com/durable-workflow/.github/issues/985).

**Timeout cleanup.** A run started with `timeoutCleanupSeconds` (or a child
started with it) reserves the end of its execution or run timeout for
cleanup. At the work deadline Native records `WorkflowTimeoutCleanupStarted`,
which the engine reads as information, and then a
`CooperativeCancellationRequested` whose `cancellation.cause` is `timeout`.
The engine delivers it like any run cancellation, and the `CancelledError`
it raises has `cancellationCause: 'timeout'`. When workflow code lets that
exact error escape, the `fail_workflow` command carries
`failure: { interruption: "timeout_cleanup" }`, and Native records the cleanup
as completed; any other failure, including an error that wraps it or a new
`CancelledError`, is failed cleanup, and returning a value is completed
cleanup. Native closes the run with `WorkflowTimedOut` and
`timeout_cleanup.outcome` whatever the workflow sends; replay matches that
event to the workflow's own terminal command. A `WorkflowTimedOut` without a
cleanup outcome is the Server's own close, as for a termination or a
passed cleanup deadline. Native first
records `ActivityCancelled` and `TimerCancelled` for what is still open. No
workflow code observes any of that, so replay ends before it, and a query finds
the workflow where it was. A child's `timeoutCleanupSeconds` is sent as
`timeout_cleanup_seconds`.

## Messages and conditions of a task

The Server applies every signal and update that has arrived when it hands out a
workflow task, and records that before the task's own steps
(`docs/contracts/workflow-messages.md` and `docs/contracts/condition-waits.md`
in the Server). A task then runs in this order:

1. Replay. A handler runs where history has the application, before the
   workflow goes on from the step it waits for. So a read shows what was applied
   before the next recorded step, live and in replay. In a run's first task, the
   workflow first runs up to its first step.
2. Answer each update that has no answer yet, in order.
3. The workflow goes on.
4. End what the task can end by itself: run the local activities, and evaluate
   the open conditions. One that holds is named. The workflow goes on from each
   of these in the same task, in the order in which the task sends them. This
   repeats until none is left.
5. Send everything in one completion, the answers first. With nothing to send,
   the task fails with `WorkflowTaskWaitingForHistory`.

### Conditions

- A condition opens once and takes one sequence. A signal or an update that
  leaves it false records nothing.
- One that already holds when the workflow reaches it is opened and named in the
  same completion, with `resolve_condition_wait` right behind its opening. So it
  is recorded like any other, and time and order don't depend on when it became
  true. An all-group opens its members first and names the true ones after them.
- Outside of races, all open conditions that hold are named. In a race it's the
  first one in the order of the members.
- A wait ends with the first of these in history: `ConditionWaitSatisfied`, the
  `TimerFired` of its time limit, the `SelectionResolved` of a race it lost, or
  a cancellation.
- A member of its race or its time limit can end while the task still runs. The
  Server then refuses `resolve_condition_wait` and the whole task. So the engine
  sends a condition of an earlier task through `cancellation-scopes/checkpoint`
  before the task runs a local activity or a side effect. Otherwise the next
  task would run that code again.
- The same goes for every step in front of a local activity that the Server may
  refuse for its content, for example a search attribute or a timer. If it
  refuses the checkpoint, the activity hasn't run, and the task fails with the
  reason. `ACCEPTED_COMMANDS` in `engine.ts` names the steps that don't need this.
- `ConditionWaitSatisfied.history_sequence` is the last event that the task knew
  when it named the condition. An outcome recorded while the task ran stands
  between the two, and replay goes on from the condition first, as the task did.
- If a cancellation of the run is requested, a true condition is still recorded,
  in a checkpoint, and so is a local activity. The same task then delivers the
  cancellation in place of the next step.

## Waits as combinator members

Signal waits and conditions follow the Go and Rust SDKs and Native's
recorded shapes:

- **Signal member.** The wait carries the full selection frame
  (`selection_member_kind: signal`, size 1). When the signal that wins is
  applied, Native records `SignalApplied` with the member's sequence and then
  `SelectionResolved` (`operation_kind: signal`). A losing signal wait stays
  open on Native. The next signal of that name goes to a newer wait if one is
  open; otherwise Native binds it to the loser, and the SDK passes it on like
  an unbound signal: to the next `waitForSignal` of that name, or to the
  handler.
- **Condition member.** When the predicate holds, or the timeout fires, Native records
  `SelectionResolved` (`operation_kind: condition`). A losing condition is
  not evaluated again.
- **Already decided member.** A signal that has arrived, or a condition whose
  predicate holds, wins at once when the race is made, and nothing else of the
  race starts. A signal sends nothing. A condition is opened alone, without the
  race's frame, and named in the same completion. If both are decided, the first
  in the list wins, and the signal of the other goes to the next wait.
- **Awaited loser.** Awaiting a member that never started starts it, once, as
  a call of its own. An activity, a timer, a child or a group that did start
  settles with its own outcome. A signal or condition wait that lost gets a new
  wait. So the code doesn't depend on whether the signal came just before the
  race or just after it.
- **Child group member.** `ctx.race({ kids: ctx.all([...children]), ... })`
  sends the children as the member's leaves: each carries the selection
  frame (`selection_member_kind: group`, `selection_member_size` = the child
  count) and the inner `parallel-children:<base>:<n>` frame, with
  `parallel_group_path` holding both. Only `ctx.all()` with the default
  `propagate` policy, made in the same activation and holding only children,
  can be a member.
- **All-groups.** A condition can be an all-group member. A signal wait cannot,
  because Native refuses it (`unsupported_group_member`).
- **Timed signal waits** are not combinator members
  (`unsupported_group_member`); race an untimed wait against a timer instead.

The winner of a race between waits is the member that settles first in the
task that sees the signal or the condition. Replay checks it against the recorded
`SelectionResolved` and reports nondeterminism if they differ.

## A signal that no wait took

A signal can be applied before the workflow reaches the wait for it:

```
SignalReceived       go
ActivityScheduled    1
ActivityCompleted    1    <- the workflow goes on here, to waitForSignal(go)
SignalApplied        go   <- no sequence: no wait was open
```

Native never hands an applied signal to a wait that opens later. So the engine
keeps it, and the next wait or race for that name takes it and sends nothing.

A recorded wait that is still open although the buffer holds a signal of its
name would stay open for good. That happens when the signal arrives while the
task that opens the wait runs, and Native gives it to an earlier wait that had
lost its race. The
run's next workflow task gives the wait the signal and records the version
marker `durable-workflow:signal-wait:<sequence>`, so a replay does it at the
same place. An open race gets its winner in the same way. Native doesn't know
that winner, so `cancelLosers()` sends nothing for it. Queries and offline replays don't: they show the run as it is. The
Server still has that wait open and binds the next signal of the name to it,
which goes on like one that no wait took. The same holds for the wait that
lost a race.

## Local activities

`ctx.localActivity(ref, ...args)` follows Native's `local_activities`
contract, version 1, the way the Go and Rust SDKs run a local activity
outside a cancellation scope.

**Running.** The call claims a slot like any durable call and takes the next
authored sequence when the workflow goes quiet. The engine then calls the
task's `runLocalActivity` route and waits for it: the worker runs every
attempt in its own process during the workflow task (see
[worker.md](worker.md#local-activities)) and returns a report. The engine
sends the report as `record_local_activity` with `activity_type`,
`arguments`, the timeouts, `retry_policy`, `outcome`, the ordered `attempts`
(`attempt_id`, `attempt_number`, `outcome`, `duration_ms`, the failure
fields, `retry_reason`, `backoff_seconds` and `heartbeats`) and the result
or the failure. The call settles with the report, so workflow code goes on in
the same task and its next steps take the following sequences. Several local
activities can run one after another in one task. Native records the command
as `ActivityScheduled`, an `ActivityStarted` per attempt,
`ActivityHeartbeatRecorded`, `ActivityRetryScheduled` between attempts, and
`ActivityCompleted`, `ActivityFailed` or `ActivityTimedOut`, all with
`execution_mode: local` and `local_activity: true`. It creates no activity
task.

**What workflow code sees.** The result goes through the run's
`decodePayload` in the task that runs the activity too, so workflow code gets
the value replay returns. A failure is built from the fields Native records
on the terminal event, with the message and type trimmed as Native trims
them, so the `ActivityFailure` (`message`, `failureType`, `nonRetryable`, `details`,
`timeoutKind`) is the same live and on replay. The call settles once workflow
code waits: a side effect or version in a branch beside it settles first, as it
does on replay. The activity runs at that point too, or earlier if a
cancellation scope opens behind it: the checkpoint before the scope carries
its outcome.

**Beside something else that ends in the task.** A local activity, a condition
that is already true and a second local activity end in the order in which the
task sends them, which is the order of history. So a branch behind a condition
waits for a local activity that was called before it. What is recorded while the
task runs, such as the end of a child, comes later for the workflow, although it
stands before them in history. `ConditionWaitSatisfied.history_sequence` says
where the task began, so a replay goes the same way.

**The run is cancelled while it runs.** The task ends right behind the outcome.
Nothing that the workflow called after the local activity is sent: no step, no
true condition and not the end of the workflow. The next task replays the run and
makes these calls again.

**Replay.** A recorded `ActivityScheduled` with the local marker is matched
at the call's sequence by activity type. A remote activity where history
records a local one, or the reverse, is a nondeterminism error. The call
settles when replay reaches the terminal event, and the route is never
called for it. Without the route (a query task, update validation, offline
`replay()`) a local activity at the frontier stays pending and nothing runs.

**Options.** The reference's `ActivityOptions` apply:

- `startToCloseTimeout` bounds each attempt, `scheduleToCloseTimeout` the
  whole execution with its retries and backoff, and `heartbeatTimeout` the
  gap between heartbeats. The worker enforces them. With none of the three
  set, each attempt gets a 3,600-second start-to-close timeout, the default
  in Go and Rust.
- Without a `retryPolicy` a local activity has one attempt, because each retry
  keeps the workflow task waiting. The policy allows at most 100 attempts, at most `maxAttempts - 1`
  backoff entries of at most 86,400 seconds each, and no repeated
  non-retryable type.
- `cancellationPolicy` `try_cancel` and `wait_cancellation_completed` are
  accepted and change nothing, as in Go, because a local activity runs only
  in the root scope.

These are refused with `unsupported_operation` before the activity runs, because Native would refuse
the report only after the activity had run:

- a `taskQueue` and a `scheduleToStartTimeout`, which the contract's
  `routing.rejected_options` names (`queue`, `schedule_to_start_timeout`;
  its `connection` has no TypeScript option), and a `workerSession`;
- `cancellationPolicy: 'abandon'`: a local activity cannot outlive the task
  that runs it;
- a schedule-to-close timeout shorter than the start-to-close timeout, a
  heartbeat timeout longer than it, and a retry policy past the limits above.

**Retries.** The contract lets a retry wait out its backoff through the
next workflow task's `available_at` (`retry.backoff:
durable_workflow_task_available_at`). That applies to the prepared local
activity routes, which admit and record each attempt as it happens, so a
retry ends the task. For a local activity outside a scope, Go and Rust run
every attempt in one task, wait out each backoff in the worker while they
renew the task's lease, and report every attempt in one command. This SDK
does the same, so a long backoff holds the workflow task; use
`ctx.activity` for long retry schedules.

**Cold replay.** Native writes a local activity's schedule, attempts and
outcome in the one completion that carries `record_local_activity`, so a
history this SDK produced never holds a started attempt without its outcome.
A worker lost before that completion leaves nothing recorded: the task's
lease expires, Native's repair reclaims the task, and the next task runs the
activity again from attempt 1. A local activity must therefore be
idempotent. A task that fails, for example because the workflow waits for
an undeclared signal, first records what it did up to its last local activity
that has run (`recordFinished`), so the next try doesn't run that again. Before
an activity runs, the worker builds the steps in front of it. If one of them
can't be sent, the task fails and the activity doesn't run. The contract's rule for a started attempt with no terminal event
(a retry with `retry_reason: cold_replay`) belongs to attempts started
through the prepared routes. History like that is refused with
`unsupported_history_event`, because continuing it needs those routes.

**Refused shapes, and why:**

- **In a cancellation scope** (`unsupported_operation`). Native admits a
  local activity into a scope only through the prepared local activity
  routes (`local-activities/prepare`, `outcome`, `recover` and the others),
  which admit each attempt before its callback runs and record each outcome
  as it happens. A plain `record_local_activity` cannot join a scope, which
  the Server also states where it fences cancellation cleanup. This SDK does
  not use the prepared routes, so it refuses a scoped local activity, as Go
  does without them. A scope's cancellation is therefore never delivered at a
  local activity. The run's cancellation is, if the worker knows of it before the
  activity starts: the delivery (`call_kind` `local_activity`) takes the
  place of the step, and the activity does not run. The engine keeps the steps
  behind it until then. [worker.md](worker.md)
  has what happens when the request arrives while the activity runs.
- **As a combinator member** (`unsupported_group_member`). A group or a
  selection needs leaves that Native admits together and settles later; a
  local activity settles inside the task that runs it. The Server's
  `prepared_local_activity_groups` admits local leaves only through the
  prepared routes, which is also the only way Go offers it.

**Where this differs from Go and Rust:**

- An activity type the worker does not register fails the workflow task, so
  a fixed deployment resumes the run. Go and Rust record a non-retryable
  `ActivityNotRegistered` failure instead.
- The worker declares local activities whenever it runs a workflow type. Go
  and Rust need a worker option to turn them on.

## Child retries

`ctx.child(workflow, { retryPolicy })` sends `retry_policy` on
`start_child_workflow`, with the activity retry policy's shape and checks:
`max_attempts` (`maxAttempts`), `backoff_seconds` and
`non_retryable_error_types`. Unlike an activity, a child has one attempt unless
the policy names more. A bad policy is refused with `wrong_call`.

Native retries the child itself: after a failed child run it starts the
next run after the backoff, without a parent workflow task. History records
`ChildWorkflowScheduled` with the policy, a `ChildRunStarted` for each run
(a retry carries `retry_attempt`, `child_run_number` and the run it
retries), and one `ChildRunCompleted` or `ChildRunFailed` for the last run.
The child's promise settles on that event, so it settles once, with the
last run's result or failure; a run that fails with a type in
`non_retryable_error_types`, or a non-retryable failure, ends the retries.
Replay reads the extra `ChildRunStarted` events as information. The policy is not compared on replay, as no option is.

`timeout_cleanup_seconds` and `await: started` are not sent from
`ctx.child()`.

## Sagas

`ctx.saga()` returns a `Saga` with the contract of the Go, PHP, Python and
Rust saga helpers. It adds nothing to the protocol: each compensation is an
ordinary durable call.

```ts
const result = await ctx.saga().run(async (saga) => {
  const flight = await ctx.activity(bookFlight, trip);
  saga.addCompensation(cancelFlight, flight);
  const hotel = await ctx.activity(bookHotel, trip);
  saga.addCompensation(cancelHotel, hotel);
  saga.addCompensation('notify', (root) => root.child(notifyTraveller, { args: [trip] }));
  return ctx.activity(charge, trip);
});
```

- `addCompensation(activity, ...args)` registers an activity call, with the
  reference's options; `addCompensation(name, fn)` registers a function that
  receives the root workflow context and makes its own durable calls.
  Registration order starts at 1. Registering after compensation started is
  refused with `wrong_call`.
- `compensate(initiatingFailure)` runs the compensations in reverse
  registration order, one at a time, and resolves when all succeed. The
  first that throws stops the rest: the promise rejects with
  `SagaCompensationFailed`, which keeps `initiatingFailure`,
  `compensationFailure` (also its `cause`), `compensationName`,
  `compensationActivityType` (`null` for a function) and
  `compensationRegistrationOrder`. Compensations run once: a later call
  resolves again after a success, or rejects with the same error after a
  failure. Calling `compensate()` from a compensation is a compensation
  failure.
- `run(forward)` returns `forward`'s result. When it throws, including the
  run's `CancelledError`, the saga compensates and rethrows that failure,
  or the `SagaCompensationFailed`. A refused shape (`WorkflowShapeError`)
  passes through without compensating.

**The cancellation shield.** While the body of `ctx.cancellationShield()`
runs, the run's own cooperative cancellation is not delivered at its awaits.
It is delivered at the first await after the body, if the workflow makes
one. A scope opened while the body runs is opened with `shield_parent`, so
Native does not pass a request of the run or of the parent scope on to it.
Its own request is delivered as always. That holds only if the shield began
after the parent scope opened: a scope nested in a scope that is itself inside
the shield is opened without `shield_parent`, so that it is still cancelled
with its parent. Every scope opened
during that time counts, also one that concurrent code outside the body opens.
The cancellation of a scope is held back too while a shield that began in it
runs. Once the workflow has left the scope, a shield isn't in it any more, so
the scope's own `cancel()` reaches its steps, also when they are awaited in a
shield, and also when the run was cancelled before. After the shield, a waiting
cancellation arrives at the next wait and stops all open steps it covers,
including those started in the shield. A step that must outlive it belongs in a
scope with `shieldParent: true`. A replay takes a recorded delivery where history has it, also in a shield.
The shield itself is local to the engine, as in the PHP, Python and Rust SDKs:
no Server scope is opened for it, so it records nothing and replays the same way. Adding or removing a shield can
still change where a cancellation is delivered, so it changes the replay of
runs whose cancellation was already delivered at that point.

**A shield in a scope that is already cancelled.** Native admits no step there,
and a call without a shield ends at once with the scope's cancellation. A call
in a shield that began in the cancelled scope goes to the nearest scope around
it that isn't cancelled, or to the run. A scope with `shieldParent` opens there
too, also without a shield.

**The wait after a shield in a cancelled scope.** Native offers one task for the
delivery of a scope's cancellation. If the workflow waits in a shield then, that
task delivers nothing. So the engine doesn't start the next step that the
workflow waits for in the scope: the task that reaches it sends the steps before
it in a checkpoint and delivers the cancellation in its place.

The same goes for a wait for a step of the scope that already runs, for example a
child that was started before the cancellation. If the workflow ran a local
activity, recorded a side effect or passed a condition that is true just before,
Native creates no other task for those. So the engine sends them in a checkpoint
and delivers the cancellation at the running step, in the same task.

**Steps that end while a cancellation is delivered.** History can have the
outcome of another step before the delivery, and the task didn't know it. So
the engine reads history again after each delivery and goes on from there. That
is the way that every replay takes.

**What still runs of a race or a group that has ended.** It stands for itself
then: a group of children that lost its race is a boundary (`parallel`), and so
is a single step whose group has already failed. A cancellation is delivered
there if the workflow waits for it, or if nothing else of the cancelled scope is
awaited. Without that, the step ran on beside the cleanup.

**A scope that waits for the next task.** The engine keeps a scope that opens
behind `scope.cancel()` for the next task, and with it every step behind it,
because a replay opens the scope first. Only the answers to updates go out.
If the cancellation of the scope around it is delivered meanwhile, Native would
refuse to open it. So it's left out, with the steps in it, which end with that
cancellation. One with `shieldParent` opens in the nearest scope that isn't
cancelled.

**A step behind a delivery.** The worker delivers a scope's cancellation at a
step that still runs, and another step can end just before the Server records
that. The workflow then goes on from this end first, as a replay does, and may
start a step in the scope. History already has the delivery, so Native would
refuse the step. The engine gives it no sequence, and it ends with the delivery.

**An update beside `ctx.continueAsNew()`.** The messages of the first task are
handled when the workflow gets to its first `await`. If it calls
`ctx.continueAsNew()` before, the next run's arguments are fixed, and Native
takes no completion that leaves an update without an answer. So the engine
doesn't run the handler and fails the update with `UpdateNotHandled`.

A loop that catches the cancellation and goes on in the scope would never give
the task back. After 2,000 calls in a row that ended at once, the engine refuses
the next one as `cancelled_scope_loop`.

A saga compensates under a shield. Compensations are made in the root scope,
outside any cancellation scope the saga was created in, so cancelling that
scope does not reach them. A run cancelled at a forward step still
compensates, its calls being cleanup that Native accepts until the cleanup
deadline. Compensations
run in sequence; the Go SDK's option to continue past a failed compensation
and parallel compensation are not offered.

## The test environment

`WorkflowTestEnvironment` (`src/testing/environment.ts`) plays the Server for the
engine a worker uses. `ServerHistory` (`src/testing/server-history.ts`) records what
Native records for each step, and the environment decides what comes next: it starts
attempts, fires timers and closes children.

- **Every workflow task replays the run from the start.** So code that isn't
  deterministic fails in the test, without a cache that could hide it.
- **The clock moves only when nothing else can run** and the test has had a turn of the
  event loop. A test can therefore ask for the result first and send a signal after.
  Activity functions that take real time are waited for before any timer fires.
  They get the real time until the next timer, which then fires, so that a function that
  hangs runs into its own timeout. `env.sleep()` goes there at once.
- **Errors that a Server would answer with endless retries end the test:** a
  divergence, a refused call, a missing implementation. Nothing in a test would deploy
  a fixed version. An activity without a limit that failed 100 times in a row ends it
  too, unless the run waits for something else as well.
- **The Server is the reference.** `test/testing/cases.ts` has workflows that run in
  the environment and on a Server. The integration test compares their ends and event
  types directly. `test/testing/server-results.json` keeps what the Server did, for the
  unit tests. A change of the environment starts with a case there.

## Known limits

- **Update handlers cannot await durable calls**
  (`update_handler_not_settled`), and neither the Go nor the Rust SDK allows
  it. Native expects an update task to answer its own update: after every
  workflow task completion it creates a new task for the earliest accepted
  update that has no `complete_update` or `fail_update` yet, and an update
  task may only answer its own update. A handler still waiting on an
  activity or timer would therefore receive a fresh update task after every
  completion until its call finishes. Checked against Native 3.68.0: an
  update task completed with only `schedule_activity` makes Native create the
  activity task and, at once, another update task for the same update. Query
  handlers and update validators answer synchronously.
- **Member branches make exactly one durable call.** Multi-step branches are
  refused with `group_member_extra_call`; see
  [Why a member branch makes one durable call](#why-a-member-branch-makes-one-durable-call).
- **A scope opened after `scope.cancel()` in the same task** opens in the next
  one. The task ends with the request, and the steps from the new scope on are
  held.
  - If that scope is inside the cancelled one, its first wait is where the
    cancellation arrives. Native offers only one task for this delivery, so the
    task that opens the scope also delivers: it sends the steps before the wait
    as a checkpoint, and the wait itself is never sent.
  - If history already has the request, for example the run's, `scope.cancel()`
    sends nothing, and the new scope opens at once.
  - A replay without routes, such as a query's, stops before a scope that
    history doesn't have yet.
- **The concurrent-await check is conservative.** A side-effect `.then` on one
  durable promise while awaiting another also counts as waiting on two, and
  is refused.
- **Side-effect values** are recorded as Avro payload values, and replay
  returns the decoded value. A side effect should return a value the codec
  round-trips unchanged; `undefined` is recorded as `null`.
- **Signals to other workflows are sent one at a time, in the root scope.**
  Native has no scope membership, group leaf or cleanup-time form for
  `signal_external_workflow`, so those shapes are refused; await each signal,
  as with other durable calls, rather than awaiting two at once with
  `Promise.all`.
- **Local activities run in the root scope, outside combinators.** A scoped
  or grouped local activity is refused; see
  [Local activities](#local-activities).
- The engine takes history and returns steps; the worker
  ([worker.md](worker.md)) feeds it Native histories and sends its steps.
  Routes for scope open, checkpoint and delivery, for the run's
  cancellation delivery, and for running a local activity, are injected. The engine tests use a
  scripted stand-in for the Server.
