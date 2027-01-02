# Changelog

## Unreleased

### Fixed

- **A condition that a step makes true in time no longer ends as "time is over".** In `ctx.all([step, condition])`, the
  step's `.then()` can set what the condition checks. If the step ended and the condition's `timeout` ran out before the
  worker had the next workflow task, `ctx.condition()` gave `false`. Now history decides: if the step's end comes first,
  the workflow gets `true`. A signal that came in time already gave `true`. What comes after the limit still doesn't
  count.
- **A local activity that blocks the event loop past its time limit has timed out.** It holds up the timer of its own
  limit, so the worker saw first that it had returned, and recorded its result or its error. Now the time at which it
  returned decides, and a timeout gets its next attempt as always.
- **A cancelled run no longer waits for the loser of a race from a cancelled scope.** If a race is decided at once, its
  other member never starts, and a condition that loses is no longer waited for. After the scope's cancellation, an
  `await` of that member in `ctx.cancellationShield()` started it all the same, or waited for the condition anew. The
  shield then held back the run's cancellation, so a run whose condition never came true didn't end. Now the `await`
  gives the scope's cancellation, as it does outside a shield. A new step in the shield still starts (#382).
- **A cancelled scope gives its cancellation once its steps have stopped, also if the workflow waits elsewhere.** A step
  with `cancellationPolicy: 'wait_cancellation_completed'` can take time to stop. If the workflow waited outside the scope
  when it was cancelled, each later `await` of something in the scope gave the cancellation at once, while the step was
  still at work, and the run could end before it. Now such an `await` gives the cancellation when the step has stopped,
  and the run ends after that too. Steps outside the scope go on meanwhile (#381).

## 0.15.0 - 2027-01-02

This version needs Durable Workflow Server 3.85.0 or later.

### Fixed

- **An activity starts also when the Server's answers take 3 seconds or longer.** The worker asks the Server before it
  starts an activity. It gave that request 3 seconds, and each repeat the same. So the activity never started, and the run
  stood still until the Server was faster. Now each repeat gets twice the time of the one before. The same goes for the
  requests of a scope and of a local activity, which had 10 seconds.
- **A slow Server no longer holds up the end of a local activity.** While the worker waited for the answer to a lease
  renewal, it noticed neither that a local activity had ended nor that its time limit was over. It also renewed the lease
  once more before it reported the end. If the worker stopped meanwhile, the result was lost and the activity ran again.
  Now the worker reports the end at once.
- **No request waits any more while the SDK reads the Server's settings again.** The SDK reads the payload limits and the
  external payload storage once a minute, and with `avroJson` also what the Server takes as JSON. The request that came
  next waited for that, also the report of an activity that had ended. Now the SDK uses what it knows and reads the
  settings beside the request. If that fails, they stay as they are. Only before the SDK refuses a value as too large
  does it wait for the latest ones.
- **A short outage of the Server no longer ends an activity that sends few heartbeats.** If a heartbeat got no answer,
  it was lost, and only the next one could count. An activity with a heartbeat every 6 seconds and a `heartbeatTimeout` of
  10 lost its attempt when the Server was away just as one was due. Now the worker sends the newest heartbeat again until the
  Server answers it or the activity sends a newer one. `ctx.heartbeat()` itself doesn't wait for that.
- **A worker that takes longer than 30 seconds to stop keeps its tasks.** Once its `signal` had aborted, it no longer told
  the Server that it's alive. After 30 seconds the Server took it for dead and gave its tasks to another worker: a local
  activity ran twice, and an activity in a worker session failed while it was still running. Now the worker reports until
  its last task has ended, and says that it takes no new ones. Only then it signs off.
- **A wrong clock on the worker's machine no longer ends a worker session.** If the clock was ahead by more than the
  session's `ttlSeconds`, the worker stopped renewing the session's lease while no activity ran in it. The next activity
  then started in a new session, or with `noReacquire` never. Now the Server alone says when a session is over. The worker
  also measures each lease only against the Server's time in the same answer, and counts it, and the time limits of local
  activities, on its own monotonic clock.
- **A race with a wait that has no time left gives the cancellation of its scope.** If a workflow cancelled its scope and
  then raced a step against a condition with `timeout: 0` that isn't true, it got the result of the race and went on.
  Waiting for that condition alone gave it the cancellation. Now both do. If the condition is already true, the workflow
  goes on, as before.
- **After the run was cancelled, each `await` of a step that was still open gives the cancellation.** Only the step that the
  workflow waited for did that. If the cleanup awaited another one that was still running, it got that step's result, or
  waited for it as long as it took. Now it gets the cancellation at once, as in a cancelled scope. The step itself goes
  on, and a step that had already ended keeps its end.
- **A cancelled scope no longer waits for a step from outside.** If a workflow started a step, opened a scope and awaited
  the step in it, it got the scope's cancellation only when the step had ended. Now it arrives at once, at that `await`.
  The step goes on, and a later `await` outside the scope, or in a shield in its cleanup, gives the step's own end. An
  `await` of the same step beside the scope gets the cancellation too, if it began after the scope opened. So await the
  step after the scope has ended or, if both have to run side by side, call `step.then(...)` before you open the scope.
- **A scope with `shieldParent` holds the cancellation back also while it awaits a step from outside.** If the run, or the
  scope around it, was cancelled then, the cancellation came inside the shielded scope and stopped the step, so a cleanup
  there broke off. Now the cancellation arrives after the shielded scope. Until then the steps around it go on, and the
  `await` gives the step's own end.
- **A run no longer stands still if its worker stops in a local activity behind a race that was decided at once.** If a
  race's condition is already true, the race starts nothing else. In front of a local activity, the worker had only the
  opening of that wait recorded, and its end later. If the worker stopped in between, the next one started the other steps
  of the race, and the task failed with a `NondeterminismError` at each try. Now both are recorded together.
- **A run no longer stands still if an update and the run's cancellation reach it just before a local activity.** If one
  workflow task brought both and the workflow called a local activity in it, the cancellation takes the activity's place
  and the activity doesn't run. But because of the answer to the update, the worker sent the local activity to the Server
  without an outcome. The Server refused it, and every further workflow task failed the same way.

## 0.14.2 - 2027-01-01

This version needs Durable Workflow Server 3.84.0 or later, like 0.14.1.

### Fixed

- **Half an emoji in an error's text no longer stops a run.** `text.slice(0, 100)` can cut a character in two, and JSON
  can't hold the half that stays. So the Server refused the whole report: an activity's failure never arrived, and the
  activity waited for its time limit. After such an error in a local activity, in the workflow itself or in an update
  handler, every workflow task failed. Now every report has "�" in its place: in the type and message of an error, in
  its details and causes, and in the message and details of a heartbeat.
- **An update whose result can't be sent fails alone.** With half an emoji in the result, for example, or a function,
  every workflow task of the run failed. So did a value that the handler gave to a step. Now only that update fails, with
  the reason.
- **A text that the Server can't take is refused in the call.** With a NUL character or half an emoji, some texts got as far
  as the Server, which refused every workflow task of the run: the reason of `scope.cancel()`, a search attribute, the
  target of `ctx.signalExternalWorkflow()`, `retryPolicy.nonRetryableErrorTypes`, the error reason of a workflow stream, and
  the labels, memo and search attributes of a service operation. In an update handler, only that update fails.
- **A worker that stood still no longer leaves its activity lying.** A worker has to confirm an activity before it runs it.
  If the process stood still right after it had asked for that, for longer than the Server reserves the activity, it gave
  the activity up, although the Server had started the attempt. Nobody ran it until its lease of 5 minutes ended. With
  only one attempt allowed, it failed without ever having run. Now the worker asks again until the Server answers.

## 0.14.1 - 2027-01-01

This version needs Durable Workflow Server 3.84.0 or later, like 0.14.0.

### Fixed

- **A wrong call in an update handler no longer stops the run. 0.14.0 has this fault, so use this version instead.** If the
  handler of an update gave a call an argument or an option that it doesn't take, every workflow task of the run failed
  until the code was corrected, and other updates got no answer. Such a value can come from the caller of the update. Now
  the call throws a `TypeError` in the handler, also behind an `await`: only this update fails, with the reason, and the
  run goes on. A handler that catches the error answers the update itself. In the workflow's own code and in the handler
  of a signal, a wrong call still fails the workflow task, and the run waits.

## 0.14.0 - 2027-01-01

This version needs Durable Workflow Server 3.84.0 or later, like 0.13.0.

### Changed

- **A wrong call no longer ends a run or sends it another way.** If a call of the workflow context gets an argument or an
  option that it doesn't take, such as a time that isn't a number, the workflow task fails, and the run waits for
  corrected code. The reason names the call and the value: `ctx.sleep(): it takes a number of seconds, not NaN`. Until
  now, the call threw a `TypeError`. The run then failed for good, or went on without the step if the code caught the
  error. **Code that catches such a `TypeError` on purpose has to check the value before the call.**
- **`defineActivity()`, `withActivityOptions()` and `defineServiceOperation()` no longer throw for a wrong name or option.**
  The call that uses the reference is refused, and `implementActivity()` throws.
- **`ctx.sleep()` and the `timeout` of `ctx.condition()` and `ctx.waitForSignal()` take any number of seconds,** also the
  time left until a deadline that has passed. A fraction is rounded up. A number below 0 counts as 0: the timer fires at
  once, and the wait ends at once, unless the condition already holds or the signal has already arrived. Until now, each
  of these had to be a whole number, and a `timeout` at least 1.

### Fixed

- **A side effect runs once, also if the workflow then waits for something that is already open.** After a side effect,
  a memo, a search attribute or a version, the workflow waited for an activity, a timer, a child, a condition or a
  signal that it had begun before. The worker then kept the step back until something else went to the Server. So the
  function of `ctx.sideEffect()` ran again in each workflow task, and the workflow could get another value each time.
  A memo and a search attribute became visible only after the wait. Now each of them is recorded at once.
- **A run no longer stands still if a race is over before the cancellation arrives there.** The scope or the run was
  cancelled, and then both members of `ctx.race()` or `ctx.any()` ended before a worker came back. If the one that lost
  was a condition, each workflow task failed with `history delivers the cancellation of … where this workflow has no
  pending cancellation waiting there`. A run that stands still like that goes on once a worker of this version takes it.
- **Nothing interrupts the cleanup any more if a group had failed just before the cancellation.** In a cancelled scope or
  run, the workflow waited at `ctx.all()` with `onFailure: 'cancel_remaining'`, and a member failed before the
  cancellation arrived there. The workflow then got the cancellation twice: first at the group, as the cancellation of
  one member, and again at the first step of its cleanup. So the other steps of the cleanup were lost, even in a shield.
- **The cleanup of a cancelled run can wait again for a condition or a signal that lost its race.** The workflow awaits
  the handle of the member that lost, which begins a new wait, and the run is cancelled there. Until now, the handle
  then gave the cancellation forever. Now the next await, in a shield, begins a new wait with a new time limit, as in
  the PHP and Python SDKs. If the scope that the wait belongs to is cancelled, the handle gives that cancellation
  again, as before.

## 0.13.0 - 2027-01-01

This version needs Durable Workflow Server 3.84.0 or later. **Update the Server first:** a worker of this version
doesn't start with an older one, and says why. Its runs wait until a worker can start.

### Changed

- **A workflow can pass on large values.** With external payload storage, the arguments of a child workflow, of
  `continueAsNew()` and of a signal to another workflow may now have more than 2 MB. Until now, they failed the
  workflow task ([durable-workflow/server#2341](https://github.com/durable-workflow/server/issues/2341)).
- **A search attribute is sent as written.** The SDK no longer takes the space around a date, or around a
  text that is too long with it, out of the value, and no longer clears an attribute for an empty text. If
  the Server refuses a value, the run waits, and its description names the attribute and the reason. An open run
  that recorded a value otherwise than its workflow writes it can't go on: write it as recorded.

### Removed

- **`payloadReference` of `WorkflowStreamItem`.** Server 3.84.0 takes no reference in a stream item, so the
  field would always be null. This SDK never wrote one. The item's value is in `payload`
  ([durable-workflow/server#2341](https://github.com/durable-workflow/server/issues/2341)).

### Fixed

- **A local activity doesn't run behind a step that the Server refuses,** for example a search attribute that
  is too long. It ran before the Server had seen the step, so it could run again with another worker. Now the
  Server accepts such a step first. This costs one more request for each local activity with a new search
  attribute, memo, timer or similar step in front of it
  ([durable-workflow/.github#1089](https://github.com/durable-workflow/.github/issues/1089)).
- **A run that is cancelled while a workflow task records its local activities ends as cancelled.** If the
  remaining local activities took less than a second together, the worker didn't hear of the cancellation,
  and the run completed ([#334](https://github.com/durable-workflow/sdk-typescript/issues/334)).
- **Fewer pointless requests after a refused checkpoint.** The Server records the local activities in it
  itself and takes the task back. The worker sent the checkpoint a second time, and logged an error when
  its report about the task was refused, too
  ([#330](https://github.com/durable-workflow/sdk-typescript/issues/330)).
- **A local activity doesn't run again if a workflow task's completion is refused with `413`,** for example
  by a proxy in front of the Server. The worker records it before it reports the task.
- **`replay()` of a run that failed accepted another error.** It now reports a workflow that fails with
  another type of error than the recorded one, as the other SDKs do. Its message may still differ.
- **`replay()` of a run with a large result rejected,** because the Server stores such a result outside the
  history. It now names the result in `notCompared`, and goes on.

## 0.12.0 - 2026-12-31

This version needs Durable Workflow Server 3.83.0 or later, like 0.11.0.

### Added

- **`WorkflowUpdateFailedError` has `failureType`:** the type that the update's handler or validator failed
  with. For a handler, it needs a Server after 3.83.0; until then it's `null`. `WorkflowTestEnvironment`
  sets it for both.

### Changed

- **Queries and update validators read a run's history by pages, as workflow tasks do.** If the worker
  still has the run in memory, it reads only what is new.
- **A workflow task's history ends with the task's last event.** If the run went on while the worker read
  the pages, it read those events too, and didn't use the run that it had in memory. When a task reads
  history again after a cancellation, the first page says where it ends.
- **A history with a gap or without its last page fails the task.** The worker didn't check that for
  every read.
- **Many short local activities run faster.** The worker renews the workflow task's lease at most once a
  second between them. Before, it did so twice for each. If the run is cancelled between two of them, the
  workflow gets the cancellation within about a second, and those that start until then still run.
- **`WorkflowTaskRoutes` requires `recordedSince` and `deliverRunCancellation`,** and `deliverScope` has to
  give an answer. The replay engine shows the workflow a cancellation only once it has read it from
  history. This matters only for code that drives the engine itself.

### Fixed

- **A signal handler that starts a step no longer hides a cancellation.** If a run was cancelled while it
  waited for a step, and that step ended before a worker delivered the cancellation, the workflow went on
  as if nothing had happened, or was cancelled only at its next step. That happened if a signal's handler
  started a step in the same task. Now the workflow gets the cancellation at the wait where it was.

## 0.11.0 - 2026-12-31

This version needs Durable Workflow Server 3.83.0 or later. Update the Server first, then the workers.

### Fixed

- **A local activity no longer runs again on every try of a task that fails after it.** That happened if
  the workflow then waited for a signal it doesn't declare, ended without awaiting a step, passed an
  argument that can't be sent, or left a rejected promise behind. The result is now recorded first.
- **A step that waits behind a scope and then joins a race or a group is sent once.** That can happen if
  the workflow starts a scope and then a step, and in the same task goes on with something else that has
  ended. The step was sent twice, and the run then stood still.
- **A child in a cancelled scope is always cancelled, also if the workflow then ends.** The child ran on
  if the workflow had left the scope and then ended right after `scope.cancel()`, or as soon as its last
  step had ended. A return, an error and continue-as-new all did this.
- **`WorkflowTestEnvironment` shows that cancellation too,** because it now records a scope, a checkpoint
  and a delivery while the task runs, as a Server does.
- **A run no longer stands still for good after a value with more than 1,048,576 values and map keys.**
  The worker sent it, for example as the result of an activity, and then couldn't read it back from
  history. Now the encoder refuses it with `avro_value_limit_exceeded`, so the activity or the workflow
  task fails instead.
- **A stream item that no payload can hold, such as a function, fails only the workflow task.** Before,
  `ctx.appendWorkflowStream()` threw the error into the workflow, so the run failed, or went on without
  the item if the workflow caught it. Now the run goes on with corrected code, as after every other step.
- **A heartbeat with a value that can't be sent fails the activity once.** With a `bigint` or an object
  that contains itself, an activity ran again and again, and with a local activity the run stood still.
  `NaN`, functions, dates, maps and bytes reached the next attempt as something else. Now
  `ctx.heartbeat()` refuses them all, and details that nest more than 16 levels, with a non-retryable
  `ActivityCodecError`. An activity that catches it goes on, and its last recorded heartbeat stays the
  checkpoint.
- **A value over the Server's size limit no longer stops a run.** The limit is 2 MB, encoded, if the
  namespace has no external payload storage:
  - The result of an activity fails it once, with `ActivityResultTooLarge`. The worker could not report
    it, so the run stood still, and the activity ran again when its lease had ended. The same limit now
    goes for the result of a local activity.
  - With storage, a large argument or result of a local activity is now stored there too. The arguments of
    a child and of continue-as-new stay inline, because the Server takes no reference there and the run
    stood still.
  - The arguments of a local activity fail the workflow task before the activity runs. So does a step
    before it that is too large. Before, a restarted worker ran the activity again.
  - A heartbeat rejects with `ActivityCodecError`, and the activity fails once. Before, it was retried
    without end. The heartbeats of one local activity may have 16 MB together.
  - The details of a failure are left out with a warning, and the failure is reported.
  - The answer to an update fails the update, with `UpdateResultTooLarge`. Before, the caller got no answer.
    Its limit is 256 KB, with or without storage.
  - An item of a workflow stream fails the workflow task, too. Before, the Server took it.
  - The answer to a query has the same limit. The error now names the size and the limit.
  - Several results of local activities, or their heartbeats, no longer stop the run if only together they
    are too large for one completion (32 MB). The worker has them recorded in between.
  - A local activity doesn't start while a value over the limit in a step before it, or in its own
    arguments, waits for storage that can't be reached. Before, a restarted worker ran it again.
  - A workflow task that fails because of a value that is too large, or that no payload can hold, has the
    reason `payload_encode_failed`, as in the other SDKs. The message still names the cause.
  - The client throws an `ExternalPayloadError` with the code `payload_too_large`, and no longer a
    `ServerError`.
- **A run no longer stands still after about 1,700 local activities in one task.** Together they wrote more
  than the 5,000 events that the Server records at once. The worker now has them recorded in parts. A local
  activity behind more than 5,000 other steps no longer runs before the task fails.
- **A local activity no longer fails after 1,000 heartbeats.** The Server takes no more, so each further one
  replaces the last. Before, `ctx.heartbeat()` threw, and the activity failed for good.
- **A run no longer waits for external storage that can't be reached if its values fit inline.** The worker
  and the client try to store a value over the namespace's threshold once, and then send it inline. Only
  values over the Server's limit wait for the storage.
- **An activity that takes long to stop no longer keeps a workflow task slot busy.** When a cancelled
  scope waited for such an activity, its workflow task held the slot for almost the whole lease. Four of
  them held up every other run of a worker with default settings.
- **An update is answered while a cancelled scope waits for a child or an activity to stop.** The answer
  had to wait for the delivery, and the worker kept the task until then. An update that cancels another
  scope is still answered after the delivery, but the worker no longer keeps the task for it.
- **A stopping worker starts no local activity after `activityShutdownGraceMs`.** One could still start if
  the time ended just before it, and its signal then never aborted.
- **A signal with arguments that can't be read no longer stops the run.** The worker reports it, the
  Server rejects the signal, and the run goes on as if it hadn't come. The worker logs a warning with
  the signal's name and ID. This includes every encrypted signal, because this SDK doesn't
  support encrypted payloads.

## 0.10.0 - 2026-12-30

This version needs Durable Workflow Server 3.82.0 or later. Let the open runs finish, stop the
workers, update the Server, then start the workers with this version.

### Removed

- **Staged patches:** `supportedPatchIds` of the worker, `stagedPatchIds` and `turns` of a replay, the
  types `StagedPatchState`, `WorkflowTaskTurn` and `WorkflowTurns`, and `UnsupportedWorkflowPatchError`.
  `ctx.patched()`, `ctx.deprecatePatch()` and `ctx.getVersion()` work as before, and a run that has
  recorded a staged patch keeps its branch. If you use `supportedPatchIds`, let the runs that took the
  old branch of a patch finish first: one that recorded no decision could take the new branch.
- **Two options that only switched something on:** `workerSessions: true` and
  `externalPayloads: { offload: true }`. Delete them from your code, because every worker and client now
  works that way. `workerSessions` still takes `maxConcurrentSessions` (default 10) and `capabilities`,
  and `externalPayloads` still takes `thresholdBytes` and `cacheBytes`.

### Changed

- **A cancellation arrives one workflow task sooner** if the workflow has just started other steps, for
  example a side effect. The task sends them and delivers the cancellation itself. Before, the next one did.
- **A step that ends while the task runs no longer hides a cancellation.** If the workflow then waits
  for that step, it gets the cancellation instead of the step's result. In a cancellation scope this
  was already so.

### Fixed

- **Activities in a worker session run on a worker with default settings.** Before, every task of the
  workflow failed. If only the activity's worker lacked the option, the activity waited forever, and
  the run showed no reason.
- **A large payload no longer fails a workflow in a namespace with external storage.** Worker and
  client now store it there by themselves.
- **A signal or update that arrives behind `await ctx.startServiceOperation()` or
  `await ctx.signalExternalWorkflow()` keeps its place in a replay.** If the workflow had gone on without
  a new step, a replay gave it the later message first, and could then take another path.
- **A local activity could run twice behind a condition that ended a race.** That happened if the
  same task cancelled a scope or the losers of a race, sent a signal to another workflow or called a
  service before the activity, and another member of the race ended while the activity ran.
- **A race's loser that ends just before it is cancelled no longer fails the workflow task.** If the same
  task then delivered a cancellation, it reported nondeterminism although nothing had changed.
- **A cancellation scope can open behind every step.** Behind a signal to another workflow or a service
  call in the same task it was refused with `unsupported_operation`. So was the next step in a cancelled
  scope, if the workflow had just opened a second scope there and cancelled that one too.
- **In the test environment, a local activity behind a condition that ends a race no longer fails
  the workflow with `NondeterminismError`.** The environment recorded the condition's end behind the
  activity, although the task had sent it before. Runs on a Server weren't affected.

## 0.9.0 - 2026-12-30

This version needs Durable Workflow Server 3.81.0 or later. Let the open runs finish, stop the
workers, update the Server, then start the workers with this version. A run that was cancelled in a
cancellation scope before the update can fail its replay as nondeterministic.

### Check your code for these

- **A cleanup after a cancellation scope runs when the whole run is cancelled, also without a
  shield.** The scope's error and the run's cancellation now arrive together, outside the outermost
  scope. Before, the run's came at the next step, so the first step of the cleanup never started.
  **Code that catches the scope's error and goes on isn't interrupted any more,** and its next
  steps run as cleanup until the workflow ends or the cleanup's time is over. Check
  `ctx.signal.aborted` first if you go on with other work.
- **A workflow has to declare the signals that it waits for or handles.** The Server refuses a
  signal that no worker declares, so a wait for one never ended, without a word. Now the workflow
  task fails and names the signal. Add it to the `signals` of `defineWorkflow()` and start the run
  again: a run keeps the signals that were declared when it started.
- **`cancelLosers()` throws for a losing child workflow, group or signal in every case.** For a
  child it threw only while the child ran, so the workflow could go one way or the other, and for
  a signal it did nothing. To cancel a child, run the race in a cancellation scope with
  `scope.race()` and call `scope.cancel()`. A signal wait needs no cancellation.

### Added

- **A child workflow can be in a group or a race in a cancellation scope.** `scope.all()`,
  `scope.allSettled()`, `scope.race()` and `scope.any()` take children now, also in a shield.
  If the scope is cancelled, each child is treated as its `cancellationPolicy` says
  ([#243](https://github.com/durable-workflow/sdk-typescript/issues/243)).
- **`replay()` compares the arguments of child workflows too.** If changed code gives a recorded
  child other arguments, the replay test fails and shows both values, as for an activity. Workers
  do the same with `changedArguments: 'warn'` or `'block'`.

### Changed

- **A scope's `CancelledError` says whether the run was cancelled.** Its `cancellationCause` and
  `request` are set then, and null if only the scope was cancelled.
- **A cancelled run has its cleanup, also if a worker is gone.** With
  `wait_cancellation_completed`, the workflow waited for an activity or a child until the cleanup
  time was over, and the cleanup was lost. Server 3.81.0 ends that wait in time. **The activity or
  the child can still run during the cleanup then.** If they must not overlap, let the activity
  send heartbeats and give it a `heartbeatTimeout`.
- **All steps of an `allSettled` or `any` stop at once when the run is cancelled,** also if one of
  them has already failed. Before, one of the open steps stopped at once and the others when the
  run ended.

### Fixed

- **A local activity beside other steps no longer breaks a run.** This happened if the workflow
  didn't await the local activity at once, for example in a `Promise.all` with a condition that was
  already true ([#191](https://github.com/durable-workflow/sdk-typescript/issues/191)):
  - If a signal arrived or a child ended while the local activity ran, a replay went on from the
    two in another order. The run could then stop as nondeterministic after a worker restart. Now
    both end in the order of the calls, so a condition can wait for a local activity that was
    called before it.
  - If the run was cancelled while the local activity ran, the run stood still, the local activity
    ran twice, or a child that was started after it never started. Now the task ends right behind
    the local activity, and the next one goes on from there.
  - If a worker took over such a task and the run was cancelled then, the worker sent steps again that
    history already had, and the Server refused them.
  - If the run was cancelled in a shield, a cancellation could arrive at a step that was started
    before the local activity, and no replay could follow. It arrives with the next task now.
- **A step that ends at the moment when a cancellation arrives no longer breaks the replay.** The
  workflow didn't see its result, but a replay did.
  The same happened if a step ended right after the cancellation of a run arrived, while the task
  still went on from a condition that was already true. The replay saw the two in the other order.
- **`scope.cancel()` reaches the steps of a scope that the workflow has left.** If they were awaited
  in a shield, the cancellation waited for the end of the shield, so nothing stopped them. If the
  workflow awaited one in another scope after the run was cancelled, the run stood still and lost
  its cleanup.
- **A cancellation scope can open after `scope.cancel()` if the run was cancelled just before.** It
  was refused, and the run stood still.
- **A run no longer stands still when a cancelled scope's open step is awaited after a shield.**
  If the workflow ran a local activity, recorded a side effect or passed a condition that was
  already true in between, or if a signal ended a condition in the shield, the cancellation didn't
  arrive, and the run waited until the step ended by itself. The cancellation arrives right away now.
- **A cancellation stops what still runs of a group or a race that has ended.** If one step of
  `ctx.all()` failed and the workflow then called `scope.cancel()`, the other steps ran on beside
  the cleanup. The same happened to a group of children that had lost a race. A workflow that
  waited for them, in a scope or in a run that was cancelled, went on only when they had ended.
  If a run was cancelled at an open race with such a group, awaiting the group gave a
  `ChildWorkflowFailure` and not the cancellation.
- **A scope that opens in a cancelled scope no longer stops the run.** If a step of the cancelled
  scope ended before the next task, the worker asked the Server to open the new scope too late. The
  Server refused it on every attempt, and the run stood still, also when it was cancelled. Now such
  a scope is cancelled with the one around it. With `shieldParent: true` it opens outside of it.
- **A step that starts in a cancelled scope no longer stops the run.** The worker stops the steps
  that still run in a cancelled scope. If another step ended while it asked the Server to, and the
  workflow then started one more step in that scope, the Server refused this step on every attempt.
  Now the step isn't sent, and ends with a `CancelledError` like the others.
- **A signal that arrives before a cancellation scope opens keeps its place in a replay.** If the
  scope opened behind `scope.cancel()`, a replay could run the signal's handler at another point,
  and the run could then stop as nondeterministic.
- **A worker that stood still starts nothing that another worker already has.** If its process was
  paused for longer than a lease, for example with a virtual machine, it could start an activity or
  a local activity once more after it woke up. Now it looks first whether the lease still lasts.
- **Two checkpoints of one task no longer stop the run.** If a task answered an update or passed a
  condition, delivered the cancellation of a scope and then opened another scope, it sent two
  checkpoints with the same ID. The Server refused the second one on every attempt, and the run
  stood still.
- **A cancellation isn't delivered at a signal wait that has ended.** If two waits for the same signal
  raced, a second signal ended the wait that had lost. If the workflow then cancelled the scope and
  went on in a shield, the worker delivered the cancellation at that wait, and the Server refused
  the task.
- **An update that arrives while a scope waits for its child no longer blocks the run.** The worker gave
  the task back without the update's answer, which the Server doesn't take. The run then waited
  until the task's lease was over. Now the worker keeps the task and waits for the child.
- **A local activity beside a race with a condition no longer runs twice.** If the race's other member
  ended while the task ran the activity, the Server refused the task. The next one ran the activity
  again, and the other member had won. Now the worker has the condition recorded before the activity
  starts.
- **A cleanup in `scope.cancellationScope(…, { shieldParent: true })` runs also in a scope that is
  cancelled already.** It got the scope's cancellation again, and nothing in it ran. It opens in the
  nearest scope around it that isn't cancelled now.
- **After an outage, a worker is back within 5 seconds.** While the Server didn't answer, a
  worker waited up to 30 seconds between two attempts, so it could stay idle that long after
  the Server was back ([#248](https://github.com/durable-workflow/sdk-typescript/issues/248)).

## 0.8.0 - 2026-12-25

This version needs Durable Workflow Server 3.79.0 or later. Let the open runs finish, stop the
workers, update the Server, then start the workers with this version.

### Check your code for these

- **A cancellation now reaches child workflows too.** If a run was cancelled while it waited for
  a child, the child ran on. The same happened to the children of a cancelled scope, and to the
  other children of a group with `cancel_remaining` after a failure. They're cancelled now, as
  activities are, and can clean up. **To keep a child running, set
  `cancellationPolicy: 'abandon'` in `ctx.child()`.** When a run is cancelled, a child that
  nobody waits for runs on.
- **`scope.cancel()` stops the steps that the workflow doesn't wait for.** If steps ran in a
  scope while the workflow waited outside of it, for example because a signal's handler or an
  update cancelled the scope, they ran to their end, or until the workflow waited for something
  in the scope again. They're cancelled right away now, and the workflow goes on where it is. A
  step with the policy `abandon` still runs on.
- **A cleanup that used to be broken off runs now, and can stop at a step it never reached
  before.** This concerns workflows that clean up in `ctx.cancellationShield()` with steps made
  through a cancellation scope. If the scope was cancelled, such a cleanup was broken off
  without a word. Now it runs to its end. But four steps can't run in a scope: a child workflow
  in `scope.all()`, `scope.allSettled()` or `scope.race()`, `scope.localActivity()`,
  `scope.serviceOperation()` and `scope.signalExternalWorkflow()`. If the cleanup reaches one,
  the run stands still there. After five attempts, about 15 seconds, `dw workflow:describe` and
  Waterline show the step, the scope, the line in your code and what to write instead. Correct
  the code and restart the worker: the run goes on at this step, and what has already run
  doesn't run again. If the run itself was cancelled, that has to happen before the time for its
  cleanup is over.
  **Before you upgrade,** look in your code for these calls on the `scope` that
  `ctx.cancellationScope()` passes. The same calls on `ctx` are fine.
- **`WorkflowTestEnvironment` treats a cancellation as a Server does.** Some workflows passed a
  test and then behaved differently on a Server. Four things changed:
  - A scope that a cancelled workflow opens before it has got the cancellation is cancelled as
    well, unless it's shielded.
  - When a scope is cancelled, all its open steps are cancelled, also those that nobody waits
    for.
  - An activity with the policy `abandon` runs on. It was cancelled.
  - The histories have the fields that a Server records, such as the reason of a scope's
    cancellation and a child's `cancellationPolicy`. A test now compares each kind of event with
    recordings from Server 3.79.0.
  If a test of yours fails after the upgrade at one of these points, the workflow does the same
  on a Server.

### Runs that stood still

- **`ctx.any()` goes on with a signal or a condition after its other member has failed.** If a
  child workflow or a child group failed first, the workflow never got the signal, or never saw
  that the condition was true. The run stood still. Both arrive now. A condition with a time
  limit starts its limit again when the other member fails.
- **An update no longer stops a run that opens several scopes in a row.** If a workflow
  cancelled a scope and opened the next one, and an update came in between, the task ended
  without an answer to the update. The Server refused each attempt with `update_not_answered`.
  The update gets its answer now.
- **A cancellation arrives after a member of `ctx.allSettled()` or `ctx.any()` has failed.** If
  the run or the scope was cancelled while the workflow still waited for the other members, the
  Server refused each delivery. The run stood still, and its cleanup never began. The
  cancellation arrives now. When a run is cancelled there, one of the open members stops at once
  and the others when the run ends. In a scope, all stop at once.
- **A cancellation scope opens while a wait is open.** A workflow that started a wait for a
  signal or a condition and then opened a scope, without awaiting the wait first, was refused,
  and the run stood still. The scope opens now.
- **A stopping worker loses no task.** If a worker got SIGTERM while it ran an activity, and the
  Server had just given it another task, that task was lost. Its workflow, query or update stood
  still until the worker had ended, up to 25 seconds by default, although other workers were
  free. The worker does such a task now, or gives it back. It still takes no new work, and an
  idle worker stops as fast as before.
- **A signal that arrives while a workflow returns no longer stops the run for good.** If a
  signal came during the run's last workflow task, and that task also recorded a step such as
  `ctx.sideEffect()`, the signal's handler ran after the return. If it called `scope.cancel()`
  or started a step, the task failed on every attempt, and the run stayed open. The run ends
  with its result now. `scope.cancel()` does nothing at that point, and a step throws an
  `ApplicationFailure` of the type `WorkflowEnded` in the handler.
- **An update no longer stops a run whose task ended early.** If a workflow task got an update
  and delivered the cancellation of a scope, and then ended before the Server had its result,
  the next attempt left out the update's answer. The Server refused each attempt with
  `update_not_answered`. That could happen if the run was cancelled in between, or if the worker
  stopped.
- **A race with a group ends with `CancelledError` in a cancelled scope,** as other races do. It
  was refused with `group_member_already_started`, and the run stood still before its cleanup.
- **A cancelled scope stops at once after a cleanup in a shield.** If a workflow cancelled its
  own scope, cleaned up in `ctx.cancellationShield()` and then waited for something in the
  scope, the wait still began, and the cancellation arrived only when it had ended. A wait of
  more than 30 seconds left the run open for good. The cancellation arrives instead of the wait
  now.
- **A workflow can cancel several scopes in a row when another worker takes over.** The new
  worker sent steps again that history already had, and the run never ended.
- **No failing tasks while a cancelled scope waits for a child.** If a scope was cancelled whose
  child has the policy `wait_cancellation_completed`, and the workflow then called another step
  in a scope inside it, the Server refused the task again and again until the child had stopped.
  The run went on then, with the right result. The SDK doesn't send that step any more.
- **A run no longer fails because a worker stood still.** If a worker's process was paused or
  cut off while it waited for work, the Server could still hand it an activity. The activity
  then waited for up to five minutes, and that counted as an attempt. If it had only one, the
  run failed although no code had run. The worker now confirms an activity before it runs, and
  no attempt is lost any more. While the worker stays frozen, the activity can still wait for up
  to 300 seconds before another one gets it.

### Cancellation and cleanups

- **A shield protects a cleanup inside a scope that gets cancelled.** If a scope was cancelled
  while a shield in it was running, the shield's steps ended with `CancelledError` when they
  were made through the scope: `scope.activity(refund)` was cancelled, and only
  `ctx.activity(refund)` went through. Both finish now, and the cancellation arrives at the
  scope's first wait after the shield.
- **A run that is cancelled and gets a signal at the same time keeps its cleanup.** If the
  signal's handler cancels a scope, and another worker then took the run over, its tasks could
  fail with a `NondeterminismError` until the cleanup time was over.
- **A run that was cancelled at a group with a child keeps its cleanup.** If a run was cancelled
  at `ctx.all([activity, child])`, or at another group with a child behind another step, and a
  worker then replayed it from the start, its tasks failed with a `NondeterminismError`. The
  rest of the cleanup never ran.
- **A cancelled run whose cleanup gave up no longer says that the cleanup is completed.** If a
  cleanup cancelled a scope of its own and the workflow ended with that cancellation, history
  said `completed`. It says `failed` now, and `cleanupFailure` of the `WorkflowClosedError` has
  the error. The same goes for a `CancelledError` that the workflow made itself.
- **A cleanup after a time limit is recorded as completed** also if the limit was reached in a
  cancellation scope. The closing event said that the cleanup had failed.
- **No failed task after a cancellation on a Server with `DW_WORKFLOW_TURN_ENROLLMENT=true`.**
  If a step ended while a worker delivered a cancellation, the worker read the history as it was
  before, and the task failed with
  `history does not record the cancellation that this task delivered`. The next attempt went on.
  The worker reads the present history now.

### Replays

- **`ctx.now()` reads the same time on replay if something else ended meanwhile.** If an
  activity, a timer or a child workflow that nobody had awaited ended while a workflow task ran
  a local activity or delivered a cancellation, a replay read that later time, and the first run
  hadn't. A run whose steps depended on it could stop with a `NondeterminismError`. The time
  moves only with results that the workflow has gone on with now.
- **`ctx.now()` reads the same time on replay after a condition that was true at once.** If such
  a condition was created after `scope.cancel()`, another scope opened behind it, and the
  workflow awaited the condition later, the first run could read a later time than a replay. A
  workflow that decides by the time could then stop with a `NondeterminismError`.
- **A local activity beside a side effect ends in the same order on replay.** In
  `Promise.all([ctx.localActivity(price), ctx.sideEffect(now)])` the first run saw the local
  activity end first, and a replay the side effect. After a worker restart the run could stop
  with a `NondeterminismError`. The side effect ends first now. If its branch then starts
  another step while the local activity is open, the task is refused with the reason. The same
  goes for a condition that was already true when it was called before the local activity.
- **A local activity has run when a scope opens behind it.** If a workflow called a local
  activity and opened a cancellation scope before it awaited the activity, and a signal came
  with that task, the worker sent the activity without a result.
- **Parallel branches can cancel a scope each.** The Server opens the second scope only in the
  next task. Steps that came after it were sent before it, so a replay found another order and
  stopped with a `NondeterminismError`.
- **A workflow can catch an error of `ctx.sideEffect()` and go on.** Nothing was recorded, so
  the next replay failed. The error is recorded now. The workflow gets it as an
  `ApplicationFailure` with the message, and the error's name as `type`.
- **A long run replays faster.** The time of a cold replay now grows with the length of the
  history and no longer with its square. After 5,000 updates or signals it takes about 0.1
  seconds instead of 2 to 5.

### Messages and workers

- **The refusal of `Promise.all` over durable steps gives the right advice.** It named `ctx.all`
  also for a local activity, a signal to another workflow and a message stream, which `ctx.all`
  doesn't take. It says to await those on their own now. It also says that `.then()` or
  `.catch()` on a step counts as waiting for it, and names `.ignore()` for a step that nobody
  waits for, such as a child workflow that is only started.
- **The refusal of a step that can't run in a cancellation scope says what to write instead,**
  and names the scope and the line of the call.
- **A staged patch that a worker doesn't declare is named.** If workflow code reached
  `ctx.patched()` with an ID that is staged on the task queue and not in the worker's
  `supportedPatchIds`, the Server refused each attempt with `staged_workflow_patch_unready`, and
  nothing said which patch it was. The failed task names the ID and the option now. The run
  waits, and goes on when a worker that lists the ID gets its task.
- **A name with "determinism" in it no longer marks a run as impossible to replay.** The Server
  judged some failed workflow tasks by their message, which can quote the ID of a patch or the
  name of a workflow or activity. It showed such a run as `workflow_replay_blocked` and waited
  up to five minutes between attempts instead of one. The worker sends a `reason` with each
  failed task now, and the Server goes by that.
- **A scope where history has another step is reported as nondeterminism.** After a change of
  the code, the worker asked the Server to open the scope there, was refused, and tried again
  without end.
- **An update isn't answered as handled if the next run doesn't know of it.** If the first thing
  a run awaited was `ctx.continueAsNew()`, an update that came with its first task was answered,
  but the next run's arguments were fixed before its handler ran. It fails with
  `UpdateNotHandled` now, and the message says to send it again. If the workflow awaits a step
  before, such as `ctx.historyBudget()`, the update counts.
- **A worker with a `workerId` no longer stops after a pause.** If its process stood still for
  half a minute or longer, it could have to register again when it went on. If a heartbeat of
  the old registration was still on its way, the worker took its own new registration for
  another process and ended with a `WorkerIdInUseError`. It goes on now.
- **`nonRetryableErrorTypes` of a local activity ignores spaces at the ends of a type,** as it
  does for other activities.

## 0.7.0 - 2026-12-24

This version needs Durable Workflow Server 3.77.1 or later. **Stop the workers, update
the Server, then start the workers with this version.** A worker checks the Server's
version once when it starts and stops with a sentence that names both versions if the
Server is older.

**Names that are gone.** Most of them only matter to code that calls `replay()` or
`WorkflowRun` itself:

| Gone | Use instead |
| --- | --- |
| The option `capabilities` of `replay()` and `WorkflowRun` | Nothing. To replay as a host without a feature, name it in `missing`. |
| The types `ServerCapabilities`, `CancellationScopeCapability` and `LocalActivitiesCapability` | Nothing |
| `Registration.serverCapabilities` | Nothing. The worker checks the Server's version. |
| The type `TaskClaim`, the second argument of `WorkflowRun.activate()` | `TaskStart`, with the time at which the task was handed out |
| `WorkflowTurns.readOnly` | `TaskStart.readOnly` |
| The refusal `unsupported_delivery_boundary` | Nothing. Such a cancellation is delivered now. |
| `handle.requestCancellation()`, also in the test environment | `handle.cancel()` |
| The `parentClosePolicy` `request_cancel` | `request_cancellation`, or `terminate` to close the child at once |

**What changed**

- **Activities are retried by default.** An activity without a `retryPolicy` is now tried
  until it succeeds. The waits are 1, 2, 4 seconds and so on, up to 100. So a run no longer
  fails for good because a worker was restarted or a service was down for a minute.
  - An activity that must not run twice needs `retryPolicy: { maxAttempts: 1 }`.
  - `ApplicationFailure.nonRetryable()`, `nonRetryableErrorTypes` and
    `scheduleToCloseTimeout` still end the retries. Only then does workflow code see the
    error. So a saga compensates for a declined card only if the activity reports it as
    not retryable, or has a limit.
  - A `retryPolicy` without `maxAttempts` has no limit either. It meant one attempt before.
  - Local activities and child workflows still have one attempt unless the policy names
    more.
  - The worker's log names the attempt and says when the next one follows.
  - `WorkflowTestEnvironment` retries in the same way. If an activity without a limit has
    failed 100 times in a row and the run waits for nothing else, the test fails and shows
    the activity's last error.
- **A long activity no longer starts again while it still runs.** The worker now renews the
  lease of every running activity by itself. Until now, only `ctx.heartbeat()` did. An
  activity without heartbeats started again after 5 minutes, and one that cleans up after a
  cancellation after 10 seconds.
  - `heartbeatTimeout` works as before: an activity that has one must send heartbeats.
  - An activity without heartbeats now notices a cancellation too: `ctx.signal` aborts
    within 30 seconds.
  - The worker can't renew a lease while code blocks the event loop, so move long
    computations to a worker thread.
- **A condition opens once and waits until it's true.** Until now, each signal closed it, and
  the SDK opened it again if it was still false. History has one `ConditionWaitOpened` now,
  however many signals arrive, and a time limit keeps running.
  - A condition that is already true when the workflow reaches it is recorded too. It takes a
    step in history, where it left none before.
  - After a condition, `ctx.now()` is the time at which it became true. It was the time of the
    step before.
  - A race that begins with a condition that is already true starts nothing else.
- **A task handles every signal and update that has arrived.** Each one had a task of its own
  before. Their handlers have all run before the workflow goes on.
- **`handle.cancel()` lets the workflow clean up.** It closed the run at once before, and the
  code never got the chance to refund a payment. It now does what `requestCancellation()`
  did: the workflow gets a `CancelledError`, cleans up and closes as cancelled. Use
  `handle.terminate()` to close a run at once.
  - It takes `cleanupTimeoutSeconds` (default 600) and returns a receipt. `closed` in it
    says that the run closed at once because no worker had begun it.
  - A run with more than 10,000 history events closes at once as well, without a cleanup.
    `closed` is true then, too. Let long workflows continue as new before that.
  - The meaning changes when you upgrade the Server, also for clients with an older version
    of this SDK. Their `requestCancellation()` gets a 404 until you upgrade them.
- **The cleanup of a cancelled run can use every step.** `ctx.all()`, `ctx.race()`, a child
  workflow, a scope, a wait for a signal or a condition, a signal to another workflow and a
  service operation were refused there. The run then stood still until the deadline, and the
  rest of its cleanup was lost. The time for the cleanup is the only limit now.
  - A scope that the cleanup opens isn't cancelled with the run. The workflow can cancel it.
  - `ctx.continueAsNew()` ends the cleanup. The run closes as cancelled and starts no other.
  - An update that arrives during the cleanup isn't handled. Wait for a signal instead.
- **`scope.cancel()` takes `cleanupTimeoutSeconds`,** from 1 to 3,600. Without it, a scope
  that the workflow cancels has 30 seconds to end. If no worker runs in that time, the
  Server no longer delivers the cancellation, and the run stays open. With
  `scope.cancel('stopped', { cleanupTimeoutSeconds: 300 })`, it goes on after a longer
  break. Runs that were recorded without the option replay as before.
- **A cleanup that fails is visible.** If a cancelled workflow ends with another error than
  the cancellation, for example because the refund was refused, the run closes as cancelled
  with the closed reason `cleanup_failed`. `handle.result()` throws a `WorkflowClosedError`
  whose message names the error, and `cleanupFailure` has its type and message. Until now
  the run looked as if its cleanup had gone well.
  - Throw the `CancelledError` again when the cleanup is done, or return. An error that has
    the cancellation as its `cause` counts as a failed cleanup.
  - A parent sees it in `closedReason` of the `ChildWorkflowFailure`: `cancelled`,
    `cleanup_failed` or `cleanup_timed_out`. It was always `cancelled`.
- **A cleanup after a cancellation scope still needs `ctx.cancellationShield()`.** This hasn't
  changed, but it's easy to miss. If the run is cancelled while the workflow waits in a
  scope, the next step after the scope gets the run's cancellation too. Without the shield,
  that is the first step of the cleanup. It never starts, and the run closes as `cancelled`
  without a sign that something is missing:

  ```ts
  try {
    await ctx.cancellationScope((scope) => scope.activity(ship, orderId));
  } catch (error) {
    await ctx.cancellationShield(() => ctx.activity(releaseStock, orderId));
    throw error;
  }
  ```

  `ctx.saga()` has a shield of its own.
- **Cancelling a run reaches every wait.** A workflow that waited in `ctx.race()`,
  `ctx.any()` or `ctx.all()` with a condition or a child workflow didn't learn of the
  cancellation. The Server closed the run at the deadline, without its cleanup. The
  workflow now gets the `CancelledError` there too.
- **A cancelled run cleans up even if steps started earlier are still open.** This is about
  steps that are started first and awaited later, such as
  `const later = ctx.activity(ship); await ctx.all([…]); await later;`. If the run was
  cancelled in between, a replay could report nondeterminism, and the run stood still
  without its cleanup. The same happened to a child workflow that ran beside a cancellation
  scope, and to a race that was already decided when the workflow awaited it.
- **A local activity that ends after its run was cancelled keeps its outcome.** The worker
  threw it away, and nothing in the history said that the activity had run. Now the
  workflow gets the outcome, and the cancellation goes to its next call.
  - The activity's `signal` still aborts, now with the reason `cancelled`. An activity that
    throws `signal.reason` or an `AbortError` counts as stopped, and its own call gets the
    `CancelledError`.
  - A local activity that the workflow calls after the cancellation doesn't start. Until
    now it ran. A cleanup that needs it calls it in `ctx.cancellationShield()`, or after the
    `CancelledError`.
- **A short outage of the Server no longer makes a local activity run twice.** If the Server
  didn't answer while a workflow task opened a cancellation scope or delivered a
  cancellation, the worker gave the task up, and the next one ran the local activity again.
  The worker now repeats these requests until the task's lease is over, as it already did
  for the result of a task. A running local activity also goes on until the lease is
  over when its renewals fail. Until now it stopped 15 seconds earlier.
- **An error without a message no longer stops the run.** After `throw new Error()` in a
  workflow or an update handler, the Server refused the result, and the task repeated
  without end. The message is now `Error was thrown without a message.`, with the error's
  own type. An activity's error gets the same sentence; until now its message was only the
  type.
- **Spaces in search attributes are sent as you write them.** Server 3.77 no longer trims a
  text or turns an empty one into a removal. Where it would refuse what worked before,
  `ctx.upsertSearchAttributes()` changes the value itself:
  - A date is sent without the spaces around it.
  - A text or a list entry that is over its limit only because of the spaces at its ends is
    sent without them.
  - An empty text clears the attribute if you declare its type as a number, a boolean, a
    date or a list. Without the declaration, the Server refuses it, and the task repeats
    until you correct the code. Use `null` instead.
- **A worker stops when another process registers its `workerId`.** Until now both processes
  registered again and again and took the ID from each other. Now the one that registered
  first takes no new tasks, lets its running activities finish within the shutdown grace
  period, and `run()` rejects with the new `WorkerIdInUseError`. Leave `workerId` out, or
  give each worker process its own.
- **A local activity that blocks the event loop no longer runs without end.** While it
  computes for longer than the workflow task's lease, about a minute, the worker can't renew
  that lease. The Server then offered the task again, and the activity started over each
  time. The worker now logs a warning, keeps the outcome and uses it for the next task of the
  run. Another worker process may still run the activity in the meantime, so move long
  computations to a worker thread.
- **An update can end a race.** If it made the condition in a race, a group or a
  cancellation scope true, the workflow waited on.
- **Several races can start in one task,** without a step to wait for in between. The Server
  refused the workflow task before.
- **You can change a step's options while runs are open.** On replay, only the type and the
  order of the steps have to match. The recorded options apply to a step that is already in
  history, and the new ones from the next step on. Until now, another duration for
  `ctx.sleep()`, another time limit for a condition or another `shieldParent` was reported
  as nondeterminism.
- **A child workflow with another `workflowId` is reported as nondeterminism.** The workflow
  could signal the child by that ID later, and the signal wouldn't arrive.
- **A run that waited for a signal or a condition and then opened a cancellation scope
  survives a restart of its worker.** Server 3.76.0 recorded the scope before the signal, and
  the new worker reported nondeterminism. Runs that stand still for that reason go on after
  the upgrade.
- **A run that no longer matches its code goes on by itself** once you deploy the right
  code. The Server tries it again, so `dw workflow:repair` is no longer needed.
- **A cancellation scope can open right after a local activity.** The workflow task was
  refused before.
- **A run that failed because an activity timed out can be redriven,** as one whose
  activity failed ([#89](https://github.com/durable-workflow/sdk-typescript/issues/89)).
- **A cancelled workflow can read who cancelled it and why.** `CancelledError.request` has
  the caller, the reason, the time and the deadline for the cleanup, and for a child
  workflow the parent's request
  ([#171](https://github.com/durable-workflow/sdk-typescript/issues/171)).
- **A workflow's result is copied when the workflow returns it,** as arguments are. If a
  signal's handler changed the returned object in the same task, a replay reported a
  different result.
- **Runs that began before 0.6.2** have to finish before the upgrade. Runs that began with
  0.6.2 go on, with three exceptions. The first one the SDK has never supported: several `async`
  branches that run at once under `Promise.all()` instead of `ctx.all()`. 0.6.2 normally
  refuses them (`ungrouped_concurrent_await`), but let them pass when none of them had to
  wait. Such a run stops after the upgrade if one branch went on from a condition that was
  already true, a later branch went on from a signal that had already arrived, and the run
  is still open:

  ```ts
  await Promise.all([
    (async () => { await ctx.condition('ready', () => true); await ctx.activity(ship); })(),
    (async () => { await ctx.waitForSignal(approve); await ctx.sideEffect(() => 'noted'); })(),
  ]);
  ```

  The worker logs `workflow task failed` with the type `NondeterminismError` and the text
  "the workflow recorded a side effect where history records ActivityScheduled". The run
  stays open, and `dw workflow:describe ID --json` shows the text under `task_attention`. Let
  such runs finish on 0.6.2, or terminate them, and put the steps into `ctx.all()`.

  The second one is a workflow that waits for a signal, a condition or a race, and then reads
  a message stream whose messages had arrived before the signal:

  ```ts
  await ctx.waitForSignal(approve);
  const orders = await ctx.messageStream('orders').receive(10); // two orders came before the approval
  ```

  Most of these runs go on. A few stop, because Server 3.76.0 recorded the messages in an
  order that no replay can follow: 0.6.2 continues such a run only while its worker keeps it
  in memory, and it would stop there too when the worker restarts. The same goes for a run
  that was cancelled at the moment in which it took a signal. The worker logs
  `NondeterminismError`, often with "history records ConditionWaitOpened" or the name
  `message-stream:orders` in the text. Before the upgrade, let runs that have already read
  from such a stream finish. If one has stopped, terminate it and start it again.

  The third one is a workflow that gave up its wait for a signal, with the scope around it,
  and then waits for the same signal again:

  ```ts
  try {
    await ctx.cancellationScope(async (scope) => {
      scope.cancel('given up');
      await scope.waitForSignal(approve);
    });
  } catch { /* cancelled */ }
  await ctx.waitForSignal(approve);
  ```

  Such a run goes on, unless the signal had arrived before the scope gave up and 0.6.2
  replayed the run from its start before the second wait got a signal. That happens without a
  sticky cache and after a restart, and also with default settings, if an activity ends while
  the task with the signal is running. 0.6.2 lost the signal then, and 0.7.0 finds it:

  - If the second wait had already got a later signal from 0.6.2, the task fails with
    `NondeterminismError`, for example "the workflow scheduled activity ship at sequence 6,
    where history records SignalWaitOpened", and the run stays open.
  - If the second wait was still open at the upgrade, the run goes on, but reads the lost signal
    late: the open wait gets the next signal, and the wait after it gets the lost one.
  - If the second wait stands in a race, the run can stop, or go on with another signal value
    than its recorded steps used. The worker compares the arguments of the recorded steps only
    with `changedArguments: 'warn'` or `'block'`; `replay()` always does.

  Let such runs finish before the upgrade, or terminate them and start them again.
- **`WorkflowTestEnvironment` names a timed-out activity's failure `activity_timed_out`,** as
  Server 3.76.0 does. It appears as the `failureType` of the `ActivityFailure`.

## 0.6.2 - 2026-12-23

- **A wait with its own time limit in a race no longer stands still after a signal.** Take a
  race such as
  `ctx.race({ late: ctx.sleep(week), ok: ctx.condition('approved', () => approved, { timeout: day }) })`.
  If a signal arrived and the condition was still false, the Server refused every workflow
  task from then on (`development_parallel_group_unqualified`), and the run stood still.
  The same happened in `ctx.all()`. The wait now goes on after such a signal, and it still
  ends when its first time limit does
  ([#196](https://github.com/durable-workflow/sdk-typescript/issues/196)). A condition
  that isn't in a race or a group was never affected.

  **Runs that stand still today** go on by themselves once every worker of their task queue
  has 0.6.2. For a wait that began with an earlier version, the Server accepts only the
  whole time limit again. So its limit starts again with each signal that leaves it false.
  The first signal after the original end still ends it.
- Workflow replay understands condition waits that move `ctx.now()` to the time of the
  signal or update that made them true. This version doesn't record such waits yet. A later
  version will, and a worker with 0.6.2 can then continue its runs.

## 0.6.1 - 2026-12-23

- **A forgotten `await` no longer looks like a success.** A workflow that returned right
  after `ctx.activity(…)` without `await` completed, and the activity never ran. The
  workflow task now fails and names the call and its line, and the run goes on once the
  code is corrected. This applies to activities, `ctx.sleep()` and groups of them, when the
  workflow returns or continues as new before the step could start. It also applies when a
  step's promise is used in place of its result: `Hello ${name}` as an argument, the
  promise itself as an argument, or `receipt.items.length`, which throws a `TypeError`.

  An error that the workflow throws itself still fails the run, whatever wasn't awaited
  yet. The run also completes as before if a step did start, or if the workflow awaited
  something else after the call and then didn't need the step. The log has a warning then,
  unless the step had completed
  ([#187](https://github.com/durable-workflow/sdk-typescript/issues/187)).
- **`.ignore()` for a step without `await` on purpose.** `ctx.activity(warmUp).ignore()`
  says that the workflow doesn't need the outcome, and the log has no warning.
- **A signal handler beside a local activity.** When a signal arrived during an activity
  and the workflow then called a local activity, the handler ran after the local activity.
  A replay ran it before, so a workflow that used what the handler had set could stop with
  a nondeterminism error after a restart. A local activity now runs after the signal, as on
  replay. So if the handler throws, the run fails, even if the workflow returns right after
  the local activity ([#189](https://github.com/durable-workflow/sdk-typescript/issues/189)).
- **A wrong token is named.** If the first program stopped its worker because
  `client.start()` had failed, `worker.run()` ended with `register worker: aborted`, and
  that hid the real error. A worker that is stopped while it registers now ends without an
  error, and the 401 says to check the `token` option.
- **Shorter log lines for failed activities.** The stack in the log shows only your own
  code, without the calls inside this SDK and Node.js.

## 0.6.0 - 2026-12-23

- **Workflow streams.** A workflow shows its progress or a model's tokens while it
  runs: `ctx.appendWorkflowStream(name, items)` writes to a durable output stream of
  the run, and `ctx.closeWorkflowStream` and `ctx.failWorkflowStream` end it. Clients
  read it with `handle.workflowStream(name)`: `items()` waits for new items until the
  stream ends, and throws when it or its workflow failed. `read()` returns one page, and
  `append()` writes from outside the workflow. Replays and repeated requests write an
  item once
  ([#53](https://github.com/durable-workflow/sdk-typescript/issues/53)).
- **Calls to other namespaces.** `ctx.serviceOperation(operation, { args })` calls an
  operation that a namespace publishes in its service catalog, and returns its result. A
  failed, refused or cancelled call is a `ServiceOperationFailure`.
  `ctx.startServiceOperation()` waits only until the call is admitted. When the run is
  cancelled, the workflow that the call started is asked to cancel too, if the operation
  allows it ([#54](https://github.com/durable-workflow/sdk-typescript/issues/54)).
- **Test workflows without a Server.** `WorkflowTestEnvironment` in
  `@durable-workflow/sdk/testing` runs a workflow in the test's own process, with
  mocked or real activities and child workflows, and a clock that skips waits
  ([#55](https://github.com/durable-workflow/sdk-typescript/issues/55)).
- **The time in workflow code.** `ctx.now()` returns a `Date` that is the same on every
  replay, so code can compare it with a deadline. It is when the run started, and then
  when the latest result was recorded that the workflow received, or the signal arrived
  that it waited for.
  `handle.describe()` returns `startedAt`, which `replay()` takes for `ctx.now()`
  ([#34](https://github.com/durable-workflow/sdk-typescript/issues/34)).
- **Why an activity failed.** Give an `ApplicationFailure` a `FailureCause` as its
  `cause`, and workflow code in any SDK finds its type and message in the failure's
  `causes`. The Server takes causes with `DW_ACTIVITY_FAILURE_CAUSES_ENABLED=true`;
  without it the failure arrives as before
  ([#34](https://github.com/durable-workflow/sdk-typescript/issues/34)).
- **Forgotten arguments no longer compile.** `client.start(workflow, { … })` without the
  `args` that the workflow requires is a type error now, as are `signalWithStart` and
  `ctx.child`. So is an activity or a handler whose result lacks a field of the declared
  type.
- **Waiting for an update survives a Server that is away.** Once the Server had accepted
  an update, one failed read still ended `handle.update()` with an error. It now waits
  on for up to 5 minutes, as `handle.result()` does.
- **More in two answers.** A `WorkflowUpdateFailedError` has the `runId`, and the Server's
  answer as its `cause` when the request was refused. `requestCancellation()` also returns
  `requestedAt` and `cleanupDeadlineAt`, the time until which the run can clean up.
- **`replay()` finds changed arguments.** If changed workflow code gives a recorded
  activity, local activity or signal to another workflow other arguments, `replay()`
  reports a nondeterminism that shows both values. A renamed input field that old runs
  don't have is the usual cause. Name a step in `acceptChangedArguments` when you changed
  its arguments on purpose. The result has a new field, `notCompared`, with the steps whose
  arguments it couldn't compare. A test that compares the whole result has to expect it.
  Workers compare nothing unless you set `changedArguments` to `'warn'` or `'block'`
  ([.github#879](https://github.com/durable-workflow/.github/issues/879)).
- **`replay()` needs no `capabilities`.** Without them it called a workflow with a
  cancellation scope nondeterministic. It now assumes a Server that has every feature.
- **History holds what a call was given.** If a workflow changed the object that
  `ctx.sideEffect()` returned before the task ended, the changed value was recorded, and a
  worker that replayed the run changed it again. Arguments that changed after the call were
  sent with the change. The SDK now copies the value at the call
  ([#182](https://github.com/durable-workflow/sdk-typescript/issues/182)).
- **A worker finds its way to an emptied Server.** If the Server starts again with an
  empty database, a running worker registers again within seconds, also while it runs an
  activity. It stops that activity, because the Server no longer knows it.
- **Smaller things.** `ApplicationFailure` can be imported from the workflow and worker
  entry points too, and the package contains this changelog.
- **A schedule's history.** `client.scheduleHandle(id).history()` goes through the events of
  a schedule, such as its triggers and changes, also after it was deleted.
  `historyPage()` returns one page.

### Runs that started with 0.5.x

- **A run goes on after the upgrade if its workflow changes an argument after the call.**
  Its history holds the changed argument, so the comparison reports a difference although
  nobody changed the code. Before you set `changedArguments: 'block'`, let such runs
  finish, or use `'warn'` first and look at the warnings. In a replay test, name the step
  in `acceptChangedArguments`.
- **A run can stop with a nondeterminism error if its workflow changes the value of
  `ctx.sideEffect()`** and then decides by it. Its history holds the changed value, and
  the replay changes it once more. Every restart of a 0.5.x worker does the same. To let
  such a run go on, leave the change out for old runs, for example
  `if (await ctx.patched('count-once')) state.n += 1`. Then restart the worker and run
  `dw workflow:repair <workflow-id>`. Runs that start with 0.6.0 aren't affected.

## 0.5.8 - 2026-12-23

- **A correct workflow could stop with a nondeterminism error** if it left a
  `ctx.condition()` open, went on with other steps, and signals arrived in the meantime.
  This affects every release up to 0.5.7. It also happened with two open conditions, and
  when the workflow ended with a condition still open. Such a run doesn't go on by itself
  after the upgrade: send it any signal that the workflow declares, or run
  `dw workflow:repair <workflow-id>` until it goes on, about three times. If one condition
  was open while another one lost a race, the run may stay stuck: terminate it and start
  the workflow again.

## 0.5.7 - 2026-12-23

- **A workflow could wait forever for a signal that had already arrived.** This affects
  every release up to 0.5.6. It happened when the signal arrived shortly before an
  activity or another step ended, and the workflow then called `ctx.waitForSignal()`. The
  wait now gets that signal. A run that already waits is not freed by the upgrade alone:
  send it a signal. With one of another name, the wait gets the signal it missed. With one
  of the same name, the wait gets the new signal, and the next wait gets the missed one.
  With two waits for the same signal open at once, the second signal could be lost in the
  same way. Each wait now gets its signal.
- **`handle.history()` never returned for a run with more than 100 events**, and used up the
  memory of the process. This affects every release up to 0.5.6. It asked the Server for the
  first page again and again.
- **`ctx.race()` sees what has already happened.** A race with a signal that had arrived
  was refused or missed the signal, and one with a condition that such a signal makes true
  could miss it too. Now the member that is already decided wins at once and the race
  starts nothing, so a payment that races with a cancellation doesn't start if the
  cancellation is there. If both are decided, the first one wins. A race that an earlier
  release started goes on as recorded.
- **You can await the member that lost a race.** If it never started, it starts then. A
  `waitForSignal()` or `condition()` that lost waits anew; before, awaiting it never ended.
- **A stopping worker also reports results it could not store.** With `externalPayloads`, a
  worker that couldn't reach the Server to store a result lost it without an error, or
  waited longer than its shutdown time. It now rejects with an
  `ActivityOutcomesLostError` as for other results. An activity that the shutdown itself
  interrupted has no result, so it is only a warning.
- **`replay()` takes the export of a run that is still open**, and says what it lacks: it
  asks for `input` if the function has a parameter with a default value or a rest
  parameter, or if the input is stored outside the history. With `longs: 'bigint'`, pass
  `decodePayload: (payload) => fromEnvelope(payload, { longs: 'bigint' })`.

## 0.5.6 - 2026-12-22

- **`replay()` no longer reports unchanged code as nondeterministic.** That happened with a
  history from a Server unless you gave `decodePayload`, because the workflow got the
  recorded results undecoded. `replay(workflow, await handle.history())` now decodes them
  and takes the input from the history, and `replay()` also takes the file that
  `dw workflow:history-export` writes. Give `decodePayload` only for encrypted payloads. A
  payload that can't be decoded is an error that says so.
- **`replay()` takes the history of every race.** Without the Server's capabilities as an
  option, it reported a race as nondeterministic, unless it was between an activity and
  a timer.
- **A fetched history has its times.** The events of `handle.history()` came without
  `recorded_at`, so `replay()` measured the rest of a condition's timeout wrongly.
- **A stopping worker no longer hides that a finished activity's result was lost.** When
  the Server doesn't answer until the shutdown time is over, the worker names the
  activity, its workflow and the attempt, and says what follows. `worker.run()` then
  rejects with an `ActivityOutcomesLostError`, so the process ends with an error. Until
  now it ended with exit code 0.
- **A stopping worker keeps to its shutdown time.** An activity that finished late got the
  whole time again for its report, which could outlast the platform's limit. The report
  now ends with the shutdown time, but is tried for 5 seconds at least, and a request
  without an answer is sent again after 10 seconds. The worker also names an activity that
  still runs when the time is over.
- **A short README.** It is a quickstart with links; everything else is in the
  [TypeScript guide](https://durable-workflow.com/docs/polyglot/typescript/).

## 0.5.5 - 2026-12-22

- **The first example survives a worker that dies.** Its activity had no
  `retryPolicy`, so it had one attempt, and a killed worker failed the run. The
  README and the site now set `startToCloseTimeout` and `retryPolicy`.
- **A short fault of the Server no longer fails a running activity.** One
  `ctx.heartbeat()` without an answer (a lost connection, a timeout, a 5xx) threw in the
  activity, and with the default single attempt that failed the workflow. The heartbeat
  is now lost with a warning, and the activity goes on until its lease ends.
- **Waiting for a result survives a Server that is away for a while.** One read that got
  no answer, or a 502, 503 or 504, ended `handle.result()` with an error although the
  run went on. The client now warns once and asks again until the `timeoutMs` you gave
  is over, or without one for 5 minutes. The error then says how long the Server was
  away.
- **A cancelled run keeps its cleanup through a longer outage.** With
  `wait_cancellation_completed`, the run waits until the worker confirms that the
  activity has stopped. The worker repeated that only while its claim lasted (a minute
  at least), and not after every kind of 5xx. It now does so until the run's cleanup
  time is over.
- **`cancelLosers()` no longer leaves a run stuck.** The loser of a race can end before
  the worker's cancellation reaches the Server, for example a timer that fires while the
  worker is restarted. Every later task of the run then failed as changed workflow code.
  To free a run that is stuck, start a worker with this version and repair the run:
  `dw workflow:repair <workflow id>`.
- **A failed activity attempt says what follows.** The worker logs the attempt's
  number, the error's stack, and `next`, for example `attempt 2 of 5 follows in 1 s`
  or `no retry: it was the last of 5 attempts`.
- **The message about changed workflow code names the remedy:** `ctx.patched()`, and
  then repairing the run. The message about `setTimeout` or `fetch` in a workflow
  names `ctx.sleep()` and activities.
- Printing a `ServerError` no longer prints the Server's whole answer, about 600 lines
  for a refused token. `error.body` still has it.
- A request that gets no answer names the Server's address. A worker that is stopped
  while it still waits for the Server ends without an error.
- A worker that is stopped says how many activities it waits for. The lines it prints
  start with the time.
- **An activity may ignore its arguments.** `implementActivity(greet, () => 'hello')`
  didn't pass type checks when `greet` takes arguments. The same goes for signal,
  query and update handlers.
- The README's Server also starts Waterline, its web page.

## 0.5.4 - 2026-12-22

- **A client that waits for a run says when no worker can take its next task.** A
  mistyped workflow type, activity type or task queue looked like a slow run
  before. After 5 seconds, and once more after 30, the client warns, for example:
  `workflow "order-42" waits: no worker on the task queue "hello" runs the workflow type "greter" yet; its workers run "greeter"`.
  The new `logger` option of `Client` sends that elsewhere, and `logger: {}` turns
  it off ([.github#921](https://github.com/durable-workflow/.github/issues/921)).
- **`handle.result({ timeoutMs })`** stops waiting after that time with a
  `ResultTimeoutError`, whose message has the same text. The run goes on.
- **`handle.result()` returns sooner after a short run.** It reads the run after
  50 ms and then less often, up to every 500 ms. Before, it read every 250 ms. A
  workflow with two activities of 20 ms now takes 0.06 seconds for the caller, not
  0.26. `pollIntervalMs` is now the longest pause.

## 0.5.3 - 2026-12-22

- **A shielded step in a scope that is already cancelled now runs.** Before, a
  call such as `ctx.cancellationShield(() => scope.activity(refund, orderId))`
  in the `catch` of the cancelled scope ended with the scope's cancellation, and
  the refund was never made. Now it runs outside the cancelled scope. Calls
  through `ctx` and the compensations of `ctx.saga()` ran before and don't change
  ([.github#916](https://github.com/durable-workflow/.github/issues/916)).
- A workflow that catches a scope's cancellation and goes on in that scope in an
  endless loop no longer blocks the worker. After 2,000 calls that ended at once,
  the workflow task fails with `cancelled_scope_loop`.
- **The worker prints its events on standard error by default:** its registration,
  failed workflow tasks, failed activity attempts and requests it repeats. Before,
  a worker without a `logger` printed nothing, even when every workflow task
  failed. `logger: {}` turns this off.
- **A running worker no longer stops at the first 401 or 403.** It logs an error
  and keeps trying, and activity results wait until the token works again. It
  stops when one kind of request has been refused for 5 minutes. The new option
  `refusedTokenTimeout` sets the time in seconds, and 0 stops at the first
  refusal, as before. A worker that is refused when it starts still stops at once
  ([.github#911](https://github.com/durable-workflow/.github/issues/911)).
- **On shutdown, running activities have 25 seconds to finish**, not 10. After
  that, an activity that watches its signal fails, and its retry policy decides
  whether it runs again. `activityShutdownGraceMs` changes the time. Kubernetes
  kills a container after 30 seconds by default, so raise
  `terminationGracePeriodSeconds` too if you raise it.
- Clearer errors: a request that never reached the Server names the cause, such as
  `ECONNREFUSED`; a `401` says when no token was set; a start with a used workflow
  ID says so.
- A workflow task that the Server gave to another attempt, or whose run was closed,
  is logged as a warning, not as an error.
- The README has a complete quickstart with the steps of the documentation site, and
  CI follows it literally with the packed package.
- **When you upgrade:** finish or terminate open runs that use cancellation
  scopes first. A run in which such a shielded call ended without running can
  fail with `nondeterminism` on the new version, or make the call twice if the
  workflow also made it after the scope. Other runs replay as before. Replace all
  workers of a task queue together.

## 0.5.2 - 2026-12-22

- **You can open a cancellation scope right after `scope.cancel()`.** Before, the
  workflow task failed with `unsupported_operation` and the run stopped there,
  unless the code waited for something in between
  ([#152](https://github.com/durable-workflow/sdk-typescript/issues/152)).
  Two cases are still refused, because the Server has no way to continue them:
  - right after an awaited `ctx.localActivity()`
    ([server#2101](https://github.com/durable-workflow/server/issues/2101)). The
    run stops there until the code changes, and every new attempt runs the local
    activity again. Put an activity or a timer between the two, for example
    `await ctx.sleep(1)`. The error message now says so.
  - if the cancellation of the first scope was already requested, for example
    because the whole run is being cancelled
    ([server#2100](https://github.com/durable-workflow/server/issues/2100)).
- **A query no longer fails while the workflow is about to open a cancellation
  scope.** It could fail with `opening a cancellation scope needs workflow-task
  routes`. `replay()` threw the same error for changed code that opens a scope
  where history records another step; it now reports `nondeterminism`
  ([#153](https://github.com/durable-workflow/sdk-typescript/issues/153)).
- **Queries and updates with a validator work while a cancelled scope waits for
  its work to stop.** With the policy `wait_cancellation_completed`, they failed
  with `delivering a scope cancellation needs workflow-task routes` until the
  activity or child had stopped, and the update was refused.
- A lost connection while the worker opens a scope or saves the steps before it
  now costs 10 seconds, not 30. The cleanup of a cancelled scope has 30 seconds
  by default, so the longer wait could use up all of it.
- **When you upgrade,** a run that was stopped by the first error continues with
  its next workflow task. Replace all workers of a task queue: an older worker
  can't continue a run that opened a scope this way.

## 0.5.1 - 2026-12-22

- **`ctx.cancellationShield()` also protects a scope that you open inside it.**
  In 0.5.0, a run's cancellation still interrupted a wait in such a scope, for
  example `ctx.cancellationShield(() => ctx.cancellationScope(…))`. Now the scope
  finishes, and the run's cancellation arrives at the first step after the
  shield. `scope.cancel()` works as before. The same rule applies to all
  Durable Workflow SDKs
  ([#148](https://github.com/durable-workflow/sdk-typescript/issues/148)).
  - **If you stay on 0.5.0,** open the scope with `{ shieldParent: true }`.
  - The cancellation of a scope *around* the shield is still not held back. That
    needs a change in the Server first
    ([server#2054](https://github.com/durable-workflow/server/issues/2054)).
- **When you upgrade,** existing runs continue, and a scope that 0.5.0 or earlier
  opened inside a shield keeps its behaviour. Replace all workers of a task queue:
  an older worker can't replay a run in which 0.5.1 opened a scope inside a
  shield. That includes scopes opened by a compensation of `ctx.saga()`.

## 0.5.0 - 2026-12-22

- **`ctx.cancellationShield(body)`** holds the run's cancellation back while
  `body` runs, so that a cleanup can finish. A run that is cancelled while it
  waits in a cancellation scope sees two cancellations, and the second one used
  to interrupt a plain cleanup before it started. The README shows it under
  "Clean up after a cancellation". The PHP, Python and Rust SDKs have the same
  shield.
  - Existing code and existing runs behave as before.
  - **Adding a shield to a running workflow:** a run whose cancellation was
    already delivered inside the code you now shield can't be replayed with the
    new code. Use `ctx.patched()` if such runs can be open during the upgrade.
- **A run is no longer cancelled without its cleanup when the work it waits for
  ends first.** If no worker was free when a run was cancelled, the activity,
  timer or child could end before the workflow heard of the cancellation. The
  workflow then went on with the result, and the next step was cancelled. If
  there was no next step, the workflow finished as if nothing had happened: no
  `CancelledError`, no cleanup, and the run closed as cancelled. Now the workflow
  gets the `CancelledError` at the wait, as in the Python and Rust SDKs
  ([#145](https://github.com/durable-workflow/sdk-typescript/issues/145)).
  - **Are you affected?** If you cancel runs with `requestCancellation()` or use
    `timeoutCleanupSeconds`, and the last thing a workflow waits for can end
    while its workers are busy or down. We tested 0.1.1, 0.2.0 and 0.4.3 to
    0.4.9, and all of them have the fault.
  - **If you can't upgrade yet** and use 0.4.5 or later, give such a workflow one
    more step after its last wait, for example `ctx.sleep(1)`. It sees the
    cancellation there. `ctx.saga()` alone doesn't help, because nothing fails.
  - **What changes for your code:** a result that arrives after the request is
    no longer returned to the workflow. It is in the run's history.
  - A `ctx.all()` or `ctx.race()` with a child or a condition still returns its
    result, and the next step is cancelled
    ([server#2049](https://github.com/durable-workflow/server/issues/2049)).
- **A cancelled run no longer waits forever for an activity that didn't notice.**
  With `cancellationPolicy: 'wait_cancellation_completed'`, the Server tells the
  workflow about the cancellation once the activity has stopped. If the activity
  sent no heartbeat after the cancellation and just finished, the worker never
  reported that, and the run stayed open until its cleanup deadline or for good.
  Now it does, and it repeats the report if the network fails
  ([#144](https://github.com/durable-workflow/sdk-typescript/issues/144)).
  - **Are you affected?** Only with that policy. The same versions have the
    fault.
  - **If you can't upgrade yet,** let the activity send heartbeats, or use the
    policy `try_cancel`.
- **When you upgrade,** existing runs continue. Replace all workers of a task
  queue: 0.4.4 and earlier can't replay a run that 0.5.0 cancelled at such a
  wait. 0.4.5 and later can.

## 0.4.9 - 2026-12-22

- **A cleanup is no longer lost after a wait for work that has to stop first.**
  This is about activities and children with the policy
  `cancellationPolicy: 'wait_cancellation_completed'`. If the run was cancelled
  while the workflow waited for one, the worker took its end for the end of the
  wait, and the run's cancellation interrupted the next step instead. That step
  was usually the first step of the cleanup, so no cleanup ran, and the run still
  closed as cancelled. Now the workflow gets one `CancelledError`, at the wait
  ([#140](https://github.com/durable-workflow/sdk-typescript/issues/140)).
  - **Are you affected?** Only with that policy, if you cancel runs with
    `requestCancellation()` or use `timeoutCleanupSeconds`. For a child, all
    earlier versions; there the workflow got a `ChildWorkflowFailure`, so a check
    for `CancelledError` didn't match either. For an activity, alone or in a
    group, 0.4.5 to 0.4.8. A `ctx.race()` isn't affected.
  - **If you can't upgrade yet,** clean up with `ctx.saga()`. Its compensations
    ran in every case we tested with 0.4.3 to 0.4.8.
  - **When you upgrade,** existing runs continue. Replace all workers of a task
    queue: 0.4.8 and earlier can't replay a run that was cancelled this way
    under 0.4.9.
- **A completion that the network lost is sent again for as long as the task's
  lease really lasts.** The worker counted the lease from the moment it sent the
  poll, but a poll can wait up to a minute for its task. After a long poll, it
  sent a lost completion again for too short a time, or not at all
  ([#137](https://github.com/durable-workflow/sdk-typescript/issues/137)).
  - **What could happen:** an activity's result was lost, and the activity ran
    again when its lease ended. A workflow task came again after its lease, 10
    seconds later for a run that was being cancelled and 60 seconds otherwise.
  - **Are you affected?** With 0.4.4 to 0.4.8, if a worker waits for work for a
    while and the connection to the Server then fails just as it reports a
    result. Earlier versions lose more results in an outage.
- **A workflow task that a cancellation overtook isn't logged as an error** on
  Server 3.75.0 and later. That Server takes the task back itself and offers it
  again with the cancellation.

## 0.4.8 - 2026-12-22

- **Cancelling a run no longer loses its cleanup when one of its workflow tasks
  is running.** The same goes for a run that reaches its work deadline with
  `timeoutCleanupSeconds`. If such a task ended in a wait for a signal or a
  condition, a child workflow, a group or a `ctx.race()`, the Server refused its
  completion, as it should: the cancellation has to be delivered first. But the
  worker only logged the refusal and kept the task until its lease ended, 60
  seconds later. If the run had less time than that for its cleanup, it was
  closed and no cleanup step ran. All earlier versions do this. Now the worker
  reports the task as failed, and the cleanup starts within seconds
  ([#134](https://github.com/durable-workflow/sdk-typescript/issues/134)).
  - **Are you affected?** You are if a run can get 60 seconds or less for its
    cleanup: `cleanupTimeoutSeconds` on `requestCancellation()`, where the
    Server's default is 600, or `timeoutCleanupSeconds` on a start or a child.
    With 0.4.5 to 0.4.7 and a longer time, the cleanup ran, but up to 60 seconds
    late. With 0.4.4 and earlier, a longer time doesn't help.
  - **If you can't upgrade yet,** use 0.4.5 or later and set both times well
    above 60, for example to 300.
  - **To find runs that lost their cleanup,** look for closed runs with a
    `CooperativeCancellationRequested` event and no
    `CooperativeCancellationDelivered`. Do their cleanup by hand where it
    matters. A run that was cancelled in a scope and cleaned up with
    `ctx.saga()` has no such event either.
  - `cleanupTimeoutSeconds` counts from the request. Its description said from the
    delivery.
  - **Every other refused completion is reported too,** for example one with a
    command that the Server doesn't know. `/debug` shows the Server's reason, and
    the task comes back with a growing delay instead of once a minute.
- **A run cancelled while it waits in a cancellation scope no longer gets
  stuck.** The run's own cancellation never arrived, or not even the scope's, so
  no cleanup step ran before the cleanup time was over. Both now arrive in one
  task ([#136](https://github.com/durable-workflow/sdk-typescript/issues/136)).
  - **Are you affected?** With 0.4.5 to 0.4.7, you are whenever a run is
    cancelled while it waits in a scope, unless `ctx.saga()` does the cleanup.
    This is a regression in 0.4.5. In all versions up to 0.4.7, you also are if
    the request arrives while a workflow task runs that ends in a wait in the
    scope for a signal or a condition, a child workflow, a group or a
    `ctx.race()`; then `ctx.saga()` doesn't help. More cleanup time helps in
    neither case.
  - **The workflow sees two cancellations,** first the scope's and then, at its
    next step outside the scope, the run's own with `scopeId` `'root'`. A single
    cleanup call after the scope would therefore be interrupted before it starts.
    Clean up with `ctx.saga()`, which holds the second one back, or make the call
    again when it rejects with a `CancelledError` whose `scopeId` is `'root'`.
    The README shows both. With 0.4.4 and earlier, the first cleanup activity
    could still start.
  - **Runs that are stuck now** continue when they get any signal, once the
    worker is upgraded and while they have cleanup time left. `handle.repair()`
    doesn't help.
  - **Going back to an earlier version:** it can't replay a run in which 0.4.8
    delivered a scope's cancellation before the scope's wait was sent. It
    reports nondeterminism.
- **A scope's cancellation is no longer missed when a step in the scope
  finishes just before the worker delivers it.** If a child workflow completed,
  an activity in a group failed or a `ctx.race()` got its winner in that moment,
  the workflow went on to its next step. It didn't see the cancellation while
  that step was open, and never saw it if the workflow ended afterwards. All
  earlier versions do this. Now the cancellation arrives at the step that
  finished, because it was requested first
  ([#130](https://github.com/durable-workflow/sdk-typescript/issues/130)).
  - **Runs that are past this point and still open** are cancelled when their
    next step finishes, once the worker is upgraded. To cancel one at once, send
    it the signal or update that cancels the scope again. That works with
    earlier versions too. `handle.repair()` doesn't help.
  - **To find them,** look for a `CancellationScopeRequested` event without a
    later `CancellationScopeDeliveryPrepared` for the same `scope_id`.
  - **Runs that ended without seeing the cancellation** can't be changed. Their
    cleanup didn't run, so do it by hand where it matters.
- **A refused workflow task no longer blocks its run as nondeterministic.** If
  the task had opened a cancellation scope before the SDK refused it, for
  example because it cancelled that scope and opened another one inside it, the
  second attempt reported nondeterminism. Now each attempt gets the same
  refusal, and the run goes on by itself once the workflow is fixed
  ([#131](https://github.com/durable-workflow/sdk-typescript/issues/131)).
  - **Runs that are blocked already** need `handle.repair()` after the workflow
    is fixed.

## 0.4.7 - 2026-12-22

- **A promise that workflow or activity code leaves behind no longer stops the
  worker when it rejects.** Node.js ends the process if nothing handles a
  rejection. In a workflow it happened again on each worker that got the task.
  Now the workflow task fails and is offered again with a growing delay, or the
  activity attempt fails and its retry policy decides. The worker logs the
  workflow or activity, its IDs and the stack
  ([#125](https://github.com/durable-workflow/sdk-typescript/issues/125)).
  - Rejections in the rest of the process still go to Node.js.
  - A rejection from a workflow run that the worker no longer keeps is logged
    as an error and nothing else happens.
  - It costs CPU time: on Node.js 22 about 0.14 ms for each short workflow
    task, on 24 and 26 about 0.03 ms. The README has the measurements.
  - `unhandledRejections: 'process'` in the worker's options restores what
    earlier versions did, and removes the cost.

## 0.4.6 - 2026-12-22

- **A run no longer stops when somebody starts a workflow with its workflow
  id.** The Server refuses such a start (`instance_already_started`, the
  default) and records `StartRejected` in the history of the open run. No
  earlier version knew that event, so every further workflow task of the run
  failed. `duplicatePolicy: 'use-existing'` avoids it
  ([.github#896](https://github.com/durable-workflow/.github/issues/896)).
  - **Runs that stopped while they waited** go on after the upgrade.
  - **Runs whose workflow task was running when the start was refused** are
    blocked as nondeterministic. After the upgrade, call `handle.repair()` for
    each. `GET /api/workflows/{workflowId}/debug` shows them:
    `latest_workflow_task_failure` has `replay_blocked: true` and a message
    that names `StartRejected`.
  - A test now compares the event types this SDK handles with the Server's
    list, so a new one fails here first.
- **Replay passes over an event type it doesn't know, unless the event names a
  step, a scope or a wait of the workflow.** The worker logs each such type
  once. It still refuses the others, and the error says that a newer version of
  the SDK may support them.
- **A run no longer gets stuck when a request fails while it opens a
  cancellation scope.** If a step was started in the same workflow task, the
  worker sent it again with each attempt, and the Server refused it each time.
  A lost answer or a short outage was enough. Runs that are stuck this way go
  on after the upgrade
  ([#124](https://github.com/durable-workflow/sdk-typescript/issues/124)).
- **A lost answer no longer uses up the time a cancelled scope has.** The
  worker waits 10 seconds, not 30, for the answer to a request that delivers a
  cancellation. A scope has 30 seconds by default, and after that the Server
  refuses its delivery for good.
- **A cleanup step no longer runs twice when a group member finishes while the
  cancellation of its group is delivered.** The workflow saw such a member as
  cancelled, but history lists its result first. If workflow code looked at that
  member by itself, for example with `work.then(...)` beside
  `ctx.all([work, ...])`, the next cold replay took the other path. A cleanup
  step could run again and another one never, without an error. All earlier
  versions do this, for a run and for a scope. Now the workflow sees the
  member's result, and every replay does too
  ([#120](https://github.com/durable-workflow/sdk-typescript/issues/120)).
  - **Runs recorded by an earlier version** replay as they do in 0.4.5. History
    doesn't tell what the workflow saw, so the SDK can't repair them.
  - **To find them,** look for an outcome of a group member
    (`ActivityCompleted`, `ActivityFailed`, `TimerFired`) between the
    cancellation's request and its delivery
    (`CooperativeCancellationDelivered` or `CancellationScopeDeliveryPrepared`).
    Only workflows that look at a member by itself are affected. Check by hand
    whether their cleanup ran as it should.
  - The worker reads history once more after such a delivery, and only if
    workflow code looks at a member by itself.
- **Queries on a run that the Server closed are answered:** a run that was
  terminated, cancelled with `cancel()` or timed out. They used to fail with
  `history event TerminateRequested is not supported by this SDK` or a similar
  message. The answer is the state in which the Server closed the run
  ([#116](https://github.com/durable-workflow/sdk-typescript/issues/116)).

## 0.4.5 - 2026-12-22

- **A run that is cancelled before its next step now observes the
  cancellation.** `requestCancellation()` could arrive before the run's first
  workflow task, or between two steps. If the next step was then a child, a
  condition, a signal wait, a group or a race, the worker sent that step, the
  Server refused it with `cancellation_cleanup_command_not_available` or
  `development_selection_cancellation_unqualified`, and the task repeated. After
  the run's cleanup time, 10 minutes by default, the Server closed it as
  `cancelled` without running its `catch` and `finally` blocks. All earlier
  versions do this.
  - **Runs that are stuck now** go on by themselves after the upgrade, if their
    cleanup time isn't over.
  - **Runs that ended this way** have a `WorkflowCancelled` event with the
    `cancellation_cleanup` outcome `deadline_expired`. Do their cleanup by hand
    where it matters.
  - **An activity or a timer** as the next step isn't started any more. Before,
    an activity ran to its end although the run was already cancelled.
  - **Still open:** the Server refuses a version marker (`patched()`,
    `getVersion()`), a memo or search attribute upsert, a signal to another
    workflow and a cancellation scope until the cancellation is delivered. A run
    that needs one of them before its next wait still ends at its cleanup
    deadline ([server#2056](https://github.com/durable-workflow/server/issues/2056)).
- **A run no longer stops when a wait finishes while its cancellation is being
  delivered.** If an activity, a timer or a child finished in those few
  milliseconds, history lists its outcome before the delivery. The next cold
  replay then took the outcome, and the run stopped with
  `workflow_nondeterministic`. All earlier versions do this, for a cancelled run
  and for a cancelled scope. Since 0.4.0 it only shows after a restart, on
  another worker, or when the run has left the worker's cache.
  - **If a scope was cancelled,** upgrade and then repair the run with
    `client.handle(workflowId).repair()`.
  - **If the run was cancelled,** the Server refuses the repair. It closes the
    run at the end of its cleanup time, and the rest of the cleanup code doesn't
    run. Do that cleanup by hand where it matters.
  - **Still open:** a member of a group that finishes in those milliseconds
    while the group goes on. If workflow code reads that member by itself, a
    cold replay can run a cleanup step twice
    ([#120](https://github.com/durable-workflow/sdk-typescript/issues/120)).
- An idle worker no longer logs `poll failed` every 75 seconds when the
  Server's `DW_WORKER_POLL_TIMEOUT` is longer than that. This started in 0.4.4.
  No task was lost.
- A query on a run whose cancellation isn't delivered yet is answered. It used
  to fail.
- Replay accepts the history of a run that ended without observing its
  cancellation. It used to report a different result.

## 0.4.4 - 2026-12-22

**Check the runs that you cancelled.** In 0.1.1 to 0.4.3, a run or a scope
couldn't be cancelled at a `ctx.condition()` wait once a signal had arrived that
left the condition false. That includes the signal whose handler cancels the
scope. The worker logs `workflow task failed` for such a run, with
`cancellation_delivery_not_eligible`.

- **If a scope was cancelled,** the run stays open. The upgrade helps only
  within the scope's cleanup time, 30 seconds by default. After that, the Server
  refuses the cancellation for good, and the log shows
  `cancellation_scope_authority_expired`. Terminate the run with
  `client.handle(workflowId).terminate()` and start it again.
- **If you cancelled the whole run,** the upgrade helps within the run's cleanup
  time, 10 minutes by default. After that, the Server has closed the run as
  `cancelled`, but the workflow never saw the cancellation, so its `catch` and
  `finally` blocks and its compensations didn't run. The `WorkflowCancelled`
  event of such a run has the `cancellation_cleanup` outcome `deadline_expired`.
  Do that cleanup by hand where it matters.

Other fixes:

- **An activity that ends during an outage no longer loses its result.** The
  worker sent a result once. If the Server could not be reached at that moment,
  or answered 503, the result was lost, and the activity failed or ran again
  when its lease ended, up to 5 minutes later. The worker now sends the result
  again until the Server answers or the lease ends.
- **The same for workflow tasks, and for a failure instead of a result.** If
  only the Server's answer was lost, the outcome is still recorded once.
- **A task whose poll answer was lost starts at once.** It used to wait until
  its lease ended: 5 minutes for an activity, 1 minute for a workflow task.
- **Silent connections:** every request now has a time limit, so a connection
  that stops answering can't hold the worker for minutes.
- **Shutdown:** a stopping worker tries to deliver a result for
  `activityShutdownGraceMs`, or 5 seconds if that is longer, and then gives up.
- **Logs:** a warning says when a result or completion has to be sent again,
  and an error says when it was lost.
- **A group or race in a scope that was already cancelled no longer blocks the
  run.** `scope.all()` and `scope.race()` now reject with the `CancelledError`,
  as a single call there does. `scope.allSettled()` reports it for each member
  that did not start, and `scope.any()` rejects with an `AggregateError`.
- **Runs already blocked by such a group or race** continue after the upgrade
  once you repair them with `client.handle(workflowId).repair()`. The worker
  logged `unsupported_group_member` or `group_member_not_ready` for them, then
  `workflow_nondeterministic`, and the Server's `replay_blocked_runs` health
  check counts them. Other runs replay as before.

## 0.4.3 - 2026-12-22

**Check your workflows if you use `ctx.all()` or `ctx.allSettled()` with a
condition as the first member.** In 0.1.1 to 0.4.2, a group finished at once
when its first member was a condition that already held. The workflow carried
on without waiting for the other members and got one value instead of one per
member, with no error.

```ts
// 0.4.2 returned [true] at once. It now waits for the activity.
await ctx.all([ctx.condition('ready', () => ready), ctx.activity(charge, order)]);
```

- **The fix:** a group now waits for every member, wherever such a condition
  stands. Groups with the condition in another position were right, and so were
  `ctx.race()` and `ctx.any()`. Their runs replay as before.
- **Open runs that already carried on too early stop after the upgrade** if
  they recorded a further step, such as an activity or a timer. Their history
  has a step that the group should have held back, so replay reports
  `NondeterminismError` and the Server holds the run until you act. A run that
  recorded nothing after the group carries on correctly.
- **Find them before you upgrade:** replay the history of each open run of an
  affected workflow with `replay()` from 0.4.3 and look for the outcome
  `nondeterminism`.
- **Find them after you upgrade:** the worker logs `workflow task failed` with
  the run ID and `workflow_nondeterministic`, and the Server's health check
  `replay_blocked_runs` counts them.
- **Finish or replace them:** to let such a run finish on the path it took,
  run its worker on 0.4.2 and repair the run with
  `client.handle(workflowId).repair()`. Otherwise terminate it and start it
  again. Check first what it already did without waiting.
- **Cancellation:** a run or scope could not be cancelled while it waited for
  a group in which a condition had already held. The Server refused each
  attempt with `cancellation_delivery_shape_mismatch`. A cancelled run carries
  on after the upgrade. A cancelled scope does so only within its cleanup
  timeout of 30 seconds. After that, terminate the run.

## 0.4.2 - 2026-12-22

- **Activities now survive a longer outage.** After more than 30 seconds
  without contact, the Server lets another worker take over a workflow task
  this worker held, and the worker then has to register again. 0.4.1 did that
  while its activities were still running, so the Server started them a second
  time and refused the first result. The worker now takes no new work, lets
  its running activities finish and report, and only then registers. Any
  worker can be affected if another worker polls the same task queue.
- **A long activity delays that registration.** Until it ends, the worker
  takes no other work.
- **Two live workers on one `workerId`:** they no longer replace each other in
  a tight loop, which made about 2,000 registrations in 40 seconds and started
  the running activity again and again. A worker now waits before it registers
  again, for 1 second at first, doubling to 60. Only workers with a `workerId`
  you set are affected, for example in a rolling deploy where the new process
  starts before the old one stops.
- **Use one `workerId` per live process.** Two processes that share one still
  replace each other, only much less often, and each time the running
  activities start again. Leave `workerId` out, or make it unique per process.
- **Logs:** a worker that has to register again says so, with a short hash of
  the old and the new registration token. When the Server refuses an activity's
  result because the worker was replaced, the warning says that the outcome is
  lost and that the activity may run again.

## 0.4.1 - 2026-12-22

**Upgrade if you run a worker with 0.1.1 to 0.4.0.** With default settings,
those workers start an activity again if it is running when the worker sends
its heartbeat, every 10 seconds. The copies run at the same time, whatever the
retry policy says, and the Server refuses the result of an attempt that was
replaced. An activity that spans several heartbeats might never complete. Any
activity can be affected, including short ones, so check side effects such as
payments or emails for duplicates. Upgrading the worker fixes it, and no
Server upgrade is needed.

- **Cause:** the worker did not tell the Server which process it was, so its
  own heartbeat made the Server call its open polls stale. The worker then
  registered again, which puts its running activities back in the queue.
- **Process identity:** the worker now sends its process ID and start time
  with its registration and heartbeats.
- **Server outages:** a worker cut off from the Server for more than 30
  seconds also registered again and restarted its running activities. It now
  sends a heartbeat first and keeps its registration when the Server accepts
  it.
- **Proxy errors:** a 404 from something other than the Server, such as a
  proxy, no longer makes the worker register again.

## 0.4.0 - 2026-12-21

- **Worker sessions:** `ActivityOptions.workerSession` (`id`, `taskQueue`,
  `requirements`, `leaseSeconds`, `ttlSeconds`, `maxConcurrentActivities`,
  `mustExist`, `noReacquire`) schedules activities pinned to one worker via
  `schedule_activity.worker_session`. `WorkerOptions.workerSessions` registers
  `worker_sessions` (protocol 1.8+), session capabilities, and
  `max_concurrent_worker_sessions`; renews held session leases via
  `POST /api/worker/sessions/{id}/heartbeat`; reports
  `available_worker_session_slots` on fleet heartbeats; closes held sessions on
  shutdown (`DELETE /api/worker/sessions/{id}`); and exposes
  `ActivityContext.closeWorkerSession(reason?)` and
  `ActivityInfo.workerSessionId`. Added `client.workerSessions()` and
  `client.workerSession(id)` for session diagnostics.
- **Staged patches:** `WorkerOptions.supportedPatchIds` declares change ids
  whose `ctx.patched(id)` branch an operator turns on. Runs take the old
  branch until every live workflow worker on the task queue declares the id
  and an operator activates it, and each run keeps its first decision. Needs
  a Server with `DW_WORKFLOW_TURN_ENROLLMENT=true` (worker protocol 1.24).
  `replay()` takes `stagedPatchIds` and `turns`, and rejects with the new
  `UnsupportedWorkflowPatchError` for a recorded staged patch that is not
  listed.
- **Namespace administration:** `client.listNamespaces()`,
  `describeNamespace()`, `createNamespace()`, `updateNamespace()`,
  `deleteNamespace()` and `setNamespaceExternalStorage()`, with the names and
  semantics of the PHP and Python clients.
- **Sticky execution and history suffixes:** workers that run workflows with
  `stickyCacheSize > 0` now declare `sticky_execution` (and
  `sticky_history_suffix` when the Server advertises version 1), send
  `sticky_cache` claims on open completions (configured with
  `stickyCacheTtlSeconds`, 1 to 3600, default 300), merge sticky history
  suffixes onto cached runs, refetch full history from sequence 1 on a
  suffix miss or `forced_cold_replay`, and compare cached histories under the
  late `SignalReceived.payload.workflow_sequence` rule. The histories kept for
  warm runs are bounded at about 16 MiB per worker.
- **Fixed:** a worker whose poll the Server refused for good (for example a
  revoked token) rejected `run()` and deregistered while its other polls went
  on. All of its polls now stop, tasks it already took finish, and then
  `run()` rejects.
- **Fixed:** an activity, timer or child that finished while the task of a
  signal, an update or a condition input was running is recorded before that
  input. The run kept in memory had handled the input first, so its next task
  could take another branch than a replay of its history takes. Such a task
  now replays from history.
- **Fixed:** a workflow history that ends before the task's claim does, or a
  history page that repeats its cursor, now fails the workflow task before any
  workflow code runs.

## 0.3.0 - 2026-12-21

- **Retiring a patch:** `ctx.deprecatePatch(changeId)` replaces
  `ctx.patched(changeId)` once the old branch is deleted. A new run
  records the same version marker, and runs that recorded it still replay,
  as in the Go, Python and Rust SDKs.
- **Schedule origin:** `ctx.scheduleOrigin()` returns the schedule fire that
  started the run (`scheduleId`, `occurrenceTime`, `triggerNumber`), read
  from its recorded `ScheduleTriggered` event, or `null`.
- **History budget:** `ctx.historyBudget()` records the Server's event
  count, size, fan-out and continue-as-new pressure for the run as a side
  effect, with the value the Go, PHP, Python and Rust SDKs record, so a
  loop can continue as new on the Server's recommendation and decide the
  same way on replay.
- **Continue-as-new target build:** `ctx.continueAsNew(args, { targetBuild })`
  starts the next run on the inherited or the promoted build. Workers that
  run workflows negotiate `continue_as_new_target_build` (protocol 1.21) at
  registration. When the task queue has no promoted build, the worker fails
  the task with `promoted_build_unavailable`, and Native retries it later.
- **Timeout cleanup:** `timeoutCleanupSeconds` on `client.start`,
  `client.signalWithStart` and `ctx.child` reserves the end of the run's
  timeout for cleanup. At the work deadline the workflow receives a
  `CancelledError` with the new `cancellationCause: 'timeout'`, may run
  cleanup, and the run closes timed out. Letting that error escape records
  the cleanup as completed. Workers that run workflows advertise
  `timeout_cleanup`; a start with no such worker on its queue is a
  `TimeoutCleanupNotSupportedError`.
- **Message streams:** `handle.appendMessage(stream, messageId, ...args)`
  appends a message to a workflow's inbound stream, and returns a
  `MessageAppendReceipt` with the position Native assigned; a repeated
  message id returns its original position and delivers nothing. Workflow
  code reads the stream with `ctx.messageStream(stream).receive(maxItems)`
  or `.receiveOne()`, as in the PHP, Python and Rust SDKs: each message
  once, in position order, across replay, a replaced worker and
  continue-as-new. Workers that run workflows declare `message_streams`
  and report `message_stream_cursors` and `message_stream_waits` with each
  completion.
- **Digest fallback reads the answer capabilities:** when a worker answer
  names a capabilities digest the transport cannot resolve, it now puts
  `worker_protocol.answer_capabilities` from `GET /api/cluster/info` in its
  place, the object a digest names (Native 3.72.0 and later). It falls back
  to `worker_protocol.server_capabilities`, the full set, only on a Server
  that does not publish `answer_capabilities`. When
  `answer_capabilities_digest` equals the digest that could not be resolved,
  the transport holds that pair, so the next request sends that digest
  instead of `none`.
- **Child retries:** `ctx.child(workflow, { retryPolicy })` sends
  `retry_policy` on `start_child_workflow` (`maxAttempts`,
  `backoffSeconds`, `nonRetryableErrorTypes`, checked as an activity's
  retry policy is), and the Server starts a new child run after each
  retryable failure. The child's promise settles once, with the last run's
  result or failure. A new child with a policy needs the Server's top-level
  `child_workflow_retry_policy` capability, which the worker now reads from
  `GET /api/cluster/info` before it registers, and is refused before
  anything is sent without it. Histories with child retries replay on any
  worker.
- **Sagas:** `ctx.saga()` returns a `Saga`, with the contract of the Go,
  PHP, Python and Rust saga helpers. `addCompensation(activity, ...args)` or
  `addCompensation(name, fn)` registers a compensation; `run(forward)` or
  `compensate(failure)` runs them in reverse registration order, one at a
  time, and stops at the first that fails with a `SagaCompensationFailed`
  holding the initiating failure, the compensation's failure, its name,
  activity type and registration order. Compensations run in the root
  scope with the run's cancellation held back, so a cancelled run or scope
  still compensates.
- **Heartbeat resume:** a worker that runs activities declares
  `activity_heartbeat_resume` when the Server advertises it, and
  `ctx.lastHeartbeatCheckpoint()` returns the last heartbeat details an
  earlier attempt recorded (`details()`, `acknowledgedAt`,
  `contractVersion`), or `null` on a first attempt. It throws
  `ActivityHeartbeatResumeUnavailable` when the claim has no checkpoint
  fields, and in a local activity. A claim whose checkpoint fields do not
  hold together is refused before the activity runs.
- **Workflow revisions:** `defineWorkflow(name, run, { revision })` gives a
  definition a revision (1 to 128 ASCII letters, digits, dots, underscores
  or hyphens). The worker registers it in
  `workflow_definition_fingerprints` as `revision:v1:<revision>`, the
  fingerprint a Go worker registers for the same revision, and then also
  declares `workflow_entry_arguments_validation`, as the Go, PHP, Python and
  Rust workers do. Native records the fingerprint on each run it starts and
  compares it before a redrive. A definition without a revision registers no
  fingerprint, as before.
- **Redrive:** `handle.redrive({ requestId })` continues the handle's failed
  run in a new run through `POST /api/workflows/{id}/runs/{runId}/redrive`.
  The `RedriveReceipt` has `sourceRunId`, `runId`, `resumeStepSequence`,
  `taskId` and a `handle` on the new run; a run already redriven answers
  with its new run. The request id is checked before sending (non-blank, at
  most 191 characters), and refusals are `ServerError` with Native's reason,
  such as `workflow_definition_unavailable_or_changed`, `run_not_failed` or
  `unrecorded_failure_boundary`.
- **Redrivable failures:** an activity failure the workflow lets escape, as
  is or wrapped through `Error.cause`, now names its step on
  `fail_workflow` with `failed_step_sequence` and
  `failed_activity_execution_id`. Native records them on `WorkflowFailed`,
  which is what lets it redrive the run from that step.
- **Replaying redriven runs:** the engine replays a run Native redrove. The
  steps Native copied from the failed run carry `reused_from_run_id`; a
  copied `ActivityCompleted` without its `ActivityScheduled` records the
  activity's step and result at once, so workflow code takes the reused
  result and only the failed activity is sent again. An event copied from a
  run other than the one the run continues fails the task.
- **Repair:** `handle.repair()` posts to `/repair` for the current run, or
  `/runs/{runId}/repair` when the handle has a run id. The `RepairReceipt`
  has `runId`, `commandId`, `commandSequence`, `outcome`
  (`repair_dispatched` or `repair_not_needed`) and Native's
  `definitionRouting`.

## 0.2.1 - 2026-12-20

- **Smaller worker answers:** worker-plane requests now send
  `X-Durable-Workflow-Server-Capabilities-Digest`, as the Go, PHP, Python
  and Rust SDKs do. The Server then answers with a 71-byte digest in place
  of the 19 KB `server_capabilities` object it repeats in every worker
  answer, and the transport puts the object back before the worker reads
  it. On Native 3.70.1 an empty workflow poll drops from 19,320 to 157
  bytes, and one workflow with one activity from 121,951 to 6,973 bytes of
  worker answers. Each answer is resolved against the digest its request
  sent, so overlapping requests across a capabilities change each read the
  right object, and a changed digest takes effect from the answer that
  carries it. A Server that ignores the header answers in full, which reads
  as before. A digest the worker cannot resolve keeps the answer, reads the
  capabilities from `GET /api/cluster/info` and asks for a full copy next;
  no request is sent twice for it.

## 0.2.0 - 2026-12-20

- **Signals from workflow code:**
  `ctx.signalExternalWorkflow(target, signal, ...args)` sends
  `signal_external_workflow` to another workflow in the namespace, by id or
  `{ workflowId, runId }`. It resolves on the next workflow task with an
  `ExternalSignalResult`: `delivered`, `outcome`, `reason`, the target's
  ids, `requestId` and `retained`. A missing, closed or refusing target is
  a result, not an error. Replay returns the recorded result and never
  sends the signal again. A new signal needs the Server's
  `signal_external_workflow` capability. A signal in a cancellation scope,
  during cancellation cleanup or as a combinator member is refused before
  anything is sent.
- **Idempotent client signals:** `handle.signal()` now sends a random
  `request_id`, and `handle.signalWithOptions(ref, args, { requestId,
  signal })` sends your own. Resending the same key admits the signal once.
  `SignalReceipt` adds `requestId`, `retained` and `intentVerified`. With
  `avroJson: true`, signal inputs now convert to Avro JSON too. Request keys
  for signals, signal-with-start and updates are checked before sending:
  non-blank, at most 255 characters, and not one of the Server's reserved
  prefixes.
- **Workflow listing:** `client.listWorkflows({ query, workflowType,
  status, pageSize, nextPageToken })` reads one page of runs from
  `GET /api/workflows`, with the Server's visibility query over run fields
  and registered search attributes. It returns
  `{ workflows, nextPageToken }`, one `WorkflowSummary` per run.
  `client.workflows(options)` is an async iterator over every page. Both use
  only `fetch`, so they run on Edge runtimes and Cloudflare Workers too.
  Options are checked before sending, and an answer that doesn't hold
  together is a `ServerError` with reason `invalid_workflow_list`.
- **Workflow identity:** workflow code reads `ctx.workflowId` and
  `ctx.runId`. Both are the same on every replay. A run that continued as
  new keeps the workflow id and has its own run id. Query handlers and
  update validators read the same values.
- **Replay-aware logger:** `ctx.logger` (`debug`, `info`, `warn`, `error`)
  writes to the worker's `logger` only while the run executes code for the
  first time. Records made while the run replays history, and records from
  query tasks and update validation, are dropped. Each record carries
  `workflowId`, `runId` and `workflowType`. Offline, `replay()` and
  `WorkflowRun` take a `logger` option.
- The `duplicatePolicy` documentation now names the Server's default for
  `start` correctly: `fail`, which refuses a second start of an open
  workflow id with `instance_already_started`. `use-existing` is the default
  only for `signalWithStart`.

## 0.1.2 - 2026-12-19

- Request ids, default worker ids and the Avro JSON wire nonce always come
  from the Web Crypto API: `crypto.randomUUID()`, or a version 4 UUID built
  from `crypto.getRandomValues()` where only that exists. The SDK no longer
  falls back to `Math.random()` for them. It throws if the runtime has neither.
- A local activity's deadline wait always handles a rejection of the
  activity's promise, so it can't leave a rejection unhandled.

## 0.1.1 - 2026-12-19

The first release of `@durable-workflow/sdk` on npm. The `v0.1.0` tag exists,
but its release workflow stopped before publishing, so 0.1.0 is not on npm;
0.1.1 has the same code.

## 0.1.0 - 2026-12-19 (not published)

The first release of `@durable-workflow/sdk`, the TypeScript client and worker
SDK for Durable Workflow Server.

- **Workflows** are replayed `async` functions with explicit wire names. The
  SDK's own `all`, `allSettled`, `race` and `any` order concurrent steps
  deterministically. A native `Promise` combinator over durable work is
  refused rather than allowed to race.
- **Workflow API:** activities and local activities, timers, signals,
  conditions (timed), queries, updates with validators, child workflows, side
  effects, version markers, continue-as-new, cancellation scopes, memo and
  search attribute updates.
- **Worker:** worker protocol 1.20 with workflow and activity workers,
  heartbeats, cooperative cancellation and graceful shutdown.
- **Client:** start, signal-with-start, describe, result, signal, query,
  update, cancel, terminate, history, and schedules (create, describe, list,
  update, pause, resume, trigger, backfill and delete).
- **Payloads:** a zero-dependency Avro codec with decode limits, opt-in Avro
  JSON payloads, and payloads stored by reference (`external_payload`) with
  size and SHA-256 checks.
- **Packaging:** ESM with `.d.ts` types, and subpath exports for `client`,
  `worker`, `workflow` and `testing`. The client and workflow entry points
  import no Node.js built-ins, so the client runs on Cloudflare Workers and
  other Edge runtimes. Qualified on Node 22, 24 and 26, Bun, Deno,
  Cloudflare Workers (workerd), Next.js, Vite, Vitest, Jest and `node:test`.
- **Conformance:** passes the cross-SDK async-ordering, failures, parallel
  groups, payloads and lifecycle suites against Native Server 3.68.0. It also
  interoperates with Go, PHP, Python and Rust workers and clients.
- Published from GitHub Actions through npm trusted publishing, with
  provenance.
