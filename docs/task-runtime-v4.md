# TaskRuntime V4 contract

This document is the implementation contract for the greenfield zkcode runtime.
It deliberately defines no upgrade, backfill, dual-write, or legacy execution
path. A database without the exact `greenfieldFinal` identity is rejected at
startup and must be recreated.

## Authority and identity

SQLite is authoritative. In-memory maps, cancellation tokens, notifications,
WebSocket queues, and provider semaphores are disposable execution aids and may
never answer a lifecycle query on their own.

Cancellation reconciliation has one narrow diagnostic exception to durable
event delivery: after three seconds without confirmed persistence/cleanup, a
still-owned root may emit one memory-only `notification` keyed by its Run ID.
It cannot change lifecycle state, authorize replay, or replace a tool result,
artifact or terminal event. The owner retains its lease and resources until
reconciliation; age alone does not reap a live cancelled owner. Synchronous
Query transport may return a non-terminal 503 with the original request and
Run identities while that worker continues cleanup. An interrupt ACK does not
mean the Run is idle or finished.

All persisted identifiers are canonical lower-case UUID v4 strings. Public JSON
uses lowerCamelCase. Only root Sessions are listed as conversations; every child
transcript is a Session with `kind=internal` and an explicit parent Task.

```text
root Session
  └─ root Task ── current Run (attempt 1..n)
       ├─ attached dependency ── child Task ── child Run ── internal Session
       └─ attached dependency ── child Task ── child Run ── internal Session

Run ──< ToolInvocation ──< ExecutionResource
Run ──< LlmCall
Task ──< immutable TaskResult ──> content-addressed TaskResultBlob
parent Task ──< ResultReceipt >── child Task + resultVersion
Run ──< RunEventLog (transactional outbox / recovery cursor)
```

One Task has at most one active Run and at most one Run for each attempt. A
submission is idempotent by `(creatorRunId, creatorToolUseId, ordinal)`. A result
receipt is idempotent by `(consumerTaskId, producerTaskId, resultVersion)`.

## Orthogonal state

- Task: `queued | running | waitingDependencies | waitingInteraction |
  cancelling | needsAttention | succeeded | partial | failed | cancelled`
- Run: `queued | running | waitingDependencies | waitingInteraction |
  cancelling | completed | failed | cancelled | interrupted`
- Result: `complete | partial | error | cancelled`
- Cleanup: `notRequired | pending | confirmed | unconfirmed`
- Verification: `notRequested | pending | passed | failed | stale | blocked`
- Exit reason: `modelFinished | timeout | maxTurns | budgetExhausted |
  providerError | toolError | userCancelled | parentCancelled |
  serviceRestart | internalError`

`Run.completed` means the execution loop ended normally. It does not assert that
the user request was satisfied or verified. `Task.succeeded` requires an
immutable complete TaskResult whose content is bound to the final Assistant
message. Verification and cleanup remain independent dimensions. Terminal Run
states never transition; another attempt always receives a new Run row.

## Transaction boundaries

1. Submission commits Task, queued Run, internal Session, attached dependency,
   budget reservation, creation event, and the parent's
   `waitingDependencies` transition before returning IDs. Replaying a submit
   key must match the complete normalized request. A committed queued attempt
   with no local driver may be reattached once; a claimed or terminal attempt
   is observation-only.
2. Dispatcher admission claims Task and Run with one CAS transaction. Queued
   work consumes no execution permit.
3. A parent with attached work transitions to `waitingDependencies` and Agent,
   TaskOutput, TaskGet, TaskList, TaskStop, TaskUpdate, and SendMessage waits do
   not consume a leaf-tool permit.
4. Child termination commits the Run terminal state, Task terminal state,
   immutable TaskResult/blob reference, budget settlement, and outbox event in
   one transaction.
5. A tool terminal transition and its attributed `tool_result` message commit
   together. When Artifact, Research, or Evidence projection is required, that
   transaction also creates a durable post-processing obligation. Task
   termination and parent ingestion reject a pending obligation.
6. Parent ingestion is deferred until the creating tool invocation has a paired
   durable tool result and completed post-processing. The result message and
   receipt commit together. A terminal-mode child waits inline. A background
   child leaves its parent runnable. The next model boundary imports only new
   receipts, preserving the projected context and any queued user input.
   Before final delivery the parent waits for required results and rechecks
   receipt sequence numbers in the same transaction as closing team dispatch.
7. A cancelling or terminal parent retains late child results but never consumes
   them and is never reawakened.

TaskResult bodies of at most 64 KiB are inline. Larger results use a
content-addressed SQLite BLOB and cursor reads. Input beyond 16 MiB is persisted
as an explicit partial result with `RESULT_LIMIT_EXCEEDED`; silent truncation is
forbidden.

Pages use UTF-8 byte offsets. A nonempty `nextCursor` points into the same
immutable `resultVersion`. `truncated` indicates more pages and `partial`
indicates an incomplete task. A page always includes at least one complete
character if any remain. A cursor inside a multibyte character is invalid.

## Time and child capacity

Ordinary root runs have 90 minutes. Chat execution preferences and Query accept
an explicit `timeoutSeconds` under the host ceiling (six hours by default).
Child runs keep the earlier of their original deadline and their parent's
deadline. Built-in agents have up to 100 turns with the final turn for reporting.
Settled and outstanding child charges count against the pool. One fifth of the
original root budget remains reserved for final synthesis.

Use `Bash({command, is_background:true, temporary_service:true})` for a bounded
development server needed during the current run. It remains attached and
stops during root cleanup. A normal background job is required for delivery.
The existing shell timeout still applies. At most three temporary services can
hold slots simultaneously. Read-only tools and task controls remain available.
Workspace-mutating shell commands keep the exclusive workspace lease.
For a running server, pass its URL as `base_url` to VerifyJourney and omit
`start_command`. Browser actions keep their authorization checks and resource
tracking. A new local preview, WebBrowser screenshot file, or other project write
still needs the lease. Stop the service first for those operations.

## Model-call and resource ownership

Every physical model request, including summaries, retries, fallback routes,
root calls, and child calls, owns an `llm_calls` row before provider execution.
Actual routing, usage, and `costNanosUsd` are recorded. Missing provider usage or
unknown pricing marks the call, Run, Task, and aggregate projection incomplete;
it is never represented as zero.

Every physical process/resource is owned by `(taskId, runId, toolUseId)` before
it can execute. Cancellation retains a reaper and process-group cleanup duty.
The default sequence is TERM for 5 seconds, KILL confirmation for 2 seconds, and
pipe collection for 1 second. An unconfirmed stop produces
`cleanupStatus=unconfirmed`, never a false `cancelled` claim.

The application owns one process-wide `ExecutionSupervisor`. Its intake closes
before runtime cancellation; it retains every leaf and nested process
`JoinHandle`, including when the caller drops its receiver. Outbound MCP calls
register the transport's real JSON-RPC request ID as an execution resource.
Only a successful response proves release; cancellation, timeout, disconnect,
or an unacknowledged remote stop is `unconfirmed`.

Graceful shutdown is ordered as: close leaf intake, close TaskRuntime intake,
persist `serviceRestart`, signal cancellation trees, drain runtime owners,
drain leaf/process owners, reconcile active rows, then close MCP/Python
transports. A shutdown-intent storage failure does not skip process-local
cleanup; it is returned only after cancellation and bounded drain have run.
Normal service restart never creates an immutable business-failure result.

## V4 tools

- `Agent({prompt, description?, subagentType?, model?, waitMode?, isolation?, writePaths?})`
- `TaskCreate({description, prompt, taskType:"agent"})`
- `TaskGet({taskId})`
- `TaskList({status?})`
- `TaskOutput({taskId, waitMs?, resultVersion?, cursor?, maxBytes?})`
- `TaskStop({taskId})`
- `TaskUpdate({taskId, description?, plan?, reportedProgress?})`
- `SendMessage({taskId, message})`

The execution boundary rejects unknown fields and the retired
`run_in_background`, `block`, `timeout`, and `to` parameters. Queries validate
root ancestry. Wait expiry is a successful response with `waitExpired=true`.
Public successes expose the common Task fields at the top level; failures are
`{code,message,retryable,details}`.

V1 supports attached, non-recursive child Agents only. Child capability is the
intersection of the live tool-directory generation, parent authorization,
agent policy, and per-call restriction. Read-only children include Read, Grep,
Glob, ListDir, WebSearch, and WebFetch.

## WebSocket and restore

Protocol V4 events contain `eventId`, `protocolVersion`, `sessionId`, `taskId`,
`runId`, `sourceTaskId`, `sourceRunId`, `toolUseId`, `type`, `payload`, and `ts`.
`run_event_log.id` is the global durable cursor. The client deduplicates by that
cursor and partitions state by Task, Run, and tool invocation. Bind restore reads
messages, the Task tree, recursive Run tree, active tools, usage/cost,
interactions, and the event high-water mark in one SQLite read transaction. An
empty projection is authoritative and clears stale client state. A root Run in
`waitingDependencies` may still restore active tool cards owned by child Runs.

Tool UI state is `preparing` while arguments are assembled. `running` is emitted
only after complete arguments are durable, admission succeeded, and capability
generations were rechecked. Every running event has one terminal counterpart.

## Limits and release gates

The runtime limits active Agents to 8 globally and 4 per root Task, leaf tools to
16, verified providers to 4, and unknown providers to 2. The root always owns a
deadline and durable usage account. Token and cost ceilings are optional; when
configured, the root retains 20% and each direct child can reserve at most 20%
subject to unreserved balance. Without a spend ceiling, child reservation rows
remain auditable but do not stop execution. Missing usage still fails closed.

The production defaults keep recursive delegation, Swarm, shared-workspace
writes, automatic recovery, automatic worktree merge, and Cron dispatch off.
These capabilities may only be enabled after their own production wiring and
fault-injection gates. A restart interrupts old Runs. The report recovery
described below can create a new attempt. Unknown side effects always leave
the Task in `needsAttention`.

Evidence bundles and items are observations and are insert-only. An identical
retry is idempotent; reusing an ID with different content fails closed. Human
reviews and artifact-integrity invalidation append versioned verdict events
rather than rewriting evidence. Machine `passed`/`failed` projection requires a
succeeded producer invocation and updates the owning Run/Task transactionally;
a later passing check cannot erase an earlier unresolved failure.

Shared-workspace execution is controlled independently by
`ZK_SHARED_WORKSPACE_ENABLED=false`. It becomes executable only when Agent,
child-write admission, this independent switch, and the process-wide production
workspace lease are all active. `ZK_AGENT_WRITE_ENABLED` alone never enables
shared-workspace isolation.

The default isolation is `readOnly`. A shared child needs an explicit list of
1–32 distinct workspace-relative files to modify anything. For example,
`{"prompt":"Update the parser","isolation":"sharedWorkspace","writePaths":["src/parser.rs"]}`
can delegate Edit or Write only when the parent task and child role allow it.
The original session's permission policy still applies to each file operation.
Existing files require a complete Read first. Separate children can work on
different files concurrently. Stale writes fail the existing version check.
Directories, globs, symbolic links and traversal are rejected, as are hard links
on Unix. This mode exposes no shell or notebook editor.

The terminal Agent receipt and the first `TaskOutput` page for a shared writer
include `workspaceChanges`. A background launch returns a handle. Its result
also carries the changes to the parent's next model boundary. Each entry lists
the workspace-relative path, last registered operation, artifact ID and producing
invocation ID in that result's Run manifest. Multiple writes to one path share
one entry. An empty list means no matching writes were registered. Inspect the
file or its diff for the current content. The projection includes no file bodies
and leaves the original result digest and pagination intact.

## Read-only report recovery

`ZK_AUTO_RESUME_SAFE_TASKS` defaults to `false`. Enable it in both the original
process and its immediate successor to allow one billable final response. The
original request must use an explicit allowlist, have at least two turns,
and have finite token and cost budgets plus a live deadline. Configure
`ZK_ROOT_TASK_TOKEN_BUDGET` and `ZK_ROOT_TASK_COST_BUDGET_USD` to bound spend.

Two checkpoints can qualify a persistent root before its final physical call.

- `reportReady` covers a standalone root explicitly restricted to `Read` with
  successful reads.
- `familyReady` covers a root allowing `Agent` and optionally `Read`. Its last
  tool batch must consist entirely of background Agent launches. All children
  must be directly attached, read-only, and complete, with settled charges,
  confirmed cleanup, and the same model endpoint. Agent must remain enabled.
  Any child still in flight, cancelled, failed, or missing evidence blocks
  takeover of the entire batch.

The successor rechecks the session head, checkpoint, cancellation, cleanup,
workspace, hooks, model route and budget. It verifies every launch against its
original transcript, validates child results against the final answers and
digests, then preserves existing receipt order and adds missing results in
creation order. One SQLite transaction copies the checkpoint, appends missing
messages and receipts, advances dependency versions, carries forward charges
and claims the new parent Run. Existing receipts and the children's creator
Run remain unchanged. The initial checkpoint of the successor records the
handoff so restart reconciliation can reconstruct the consumption links.

The provider call runs after commit, without tools, fallback or retries.
Consumption means durable inclusion in the parent context. A receipt cannot
prove that a remote model read or acted on an input. A second crash leaves
the task for review. An abort before commit exposes no partial takeover.
After commit, durable receipts survive even if model usage is unknown.
An eligible child cannot start under a quarantined parent.
