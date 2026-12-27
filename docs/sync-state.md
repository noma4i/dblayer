# Sync state of a record

## Numbered writes in the 7.0 design

This section describes requirements for 7.0. The development build lacks the blocked state and explicit resume described here.
Host tests [undercounted document sends](recovery-7.md#document-fallback) and [observed another send after 40 losses](recovery-7.md#discard-after-a-lost-reply).
For numbered writes, including updates and deletes, these requirements replace the existing rules below for attempts, delays, exhaustion and retry.
They also replace the state list, state priority, filter values and dependency reporting for those writes.

The queue shows the number of sends charged to the current allowance for the step.
Sending a hash and then its full document costs 2 sends. Selecting a document costs nothing.
If the library proves that transport never started, it refunds that reservation once.
An offline restart alone gives no refund.

The retry delay uses the count of retryable send failures in this allowance.
A document miss, clock correction or sequence replacement does not increase that count.
Each resulting transmission still costs one send.
For a queued mutation, start at 1 second and double the delay after each failure, up to 30 seconds.
Multiply by a random factor uniformly distributed from 0.8 to 1. Respect the server's minimum delay.
For example, losing the document reply after a hash miss gives 2 attempts and 1 failure.
Reopening preserves the failure count and due time. A new allowance resets the count and respects the server's minimum delay.

At 40 sends, a disputed request or a required next request enters `BudgetBlocked`.
For example, a document miss on send 40 leaves the full document waiting for explicit resume.
The receipt wait reports `BudgetExhausted` for the same occurrence.
An ordinary retry cannot renew it. A matching resume starts at 0 and preserves the cumulative count.
After two exhausted allowances and one send on the third, the queue shows 1. The saved cumulative count is 81.
A definitive answer settles normally. At exhaustion, a conclusive retryable failure without a dispute or required successor follows the action's failure policy.

The record state and the `sync` filter use `budgetBlocked`. The block alone sets no `sync.error`.
When several actions affect a row, choose the first state present in this order.
Use `unconfirmed`, `budgetBlocked`, `failed`, `sending`, then `pending`. With no open action, use `synced`.
For a tie, the earliest queued action supplies the state, error and attempts together.
Each dependent write stays pending with its own count. On the same row, `blockedBy` identifies the earliest blocking write.
Across rows, the queue identifies the blocking occurrence on the shared credential. Resume clears only the matching block.
Recompute state, dependencies and attempts together. Keep any independent blocker visible.

## Existing record behavior

Every record knows whether the server has seen it. The state is live like everything else, so you can build UI and logic on it: show a spinner on a moment that is still being sent, a retry button on a message that failed, a badge on a record that has unsaved edits.

For CloudKit and Drive, see [cloud synchronization settings and status](cloud-sync.md#status).

## What a record exposes

| Property | Meaning |
| -------- | ------- |
| `sync.state` | `synced`, `pending`, `sending`, `failed` or `unconfirmed` |
| `sync.actions` | actions waiting for the server, in order (`create`, `update`, `destroy`, custom actions) |
| `sync.dirtyFields` | fields changed locally and not yet confirmed |
| `sync.error` | the last error (`kind`, `message` and optional GraphQL `extensions`) when the state is `failed` |
| `sync.attempts` | how many times sending was tried since the last `retry(action)` |
| `sync.since` | when the record entered this state |
| `uploads` | one entry per declared upload action with its status, stage, bytes and error, empty when nothing is uploading |
| `errorMessage` | `sync.error?.message` |

| State | When |
| ----- | ---- |
| `synced` | nothing is waiting for the server |
| `pending` | a change is queued and sending has not started or it waits in the queue again (offline, busy slot), or an upload of the record has not started (`uploads[action].status` is `waiting` or `queued`) |
| `sending` | an attempt was written and no answer has arrived: the same word as the `status` of the write in the queue of operations |
| `failed` | the server refused the change and the record is kept for you to decide |
| `unconfirmed` | the server cannot say whether it ran the write: the local change stays, and the library does not retry it automatically |

A record with several open writes shows one state, in this order: `unconfirmed`, `failed`, `sending`, `pending`. Later writes of the same record wait behind an `unconfirmed` write. Other records are not blocked.

When the server ran a queued write and gives no result, the write leaves the queue and is not sent again. Reading its receipt throws `CompletedWithoutData` with the row ids you may see, possibly none, on every read. The local change is not rolled back, and no result row is made up.

The error `kind` is `network`, `server`, `rejected`, `unrecognized` or `session:<CODE>`. A sealed session refusal of the encrypted session gives the wire name of its code, for example `session:UNAUTHENTICATED`, and `message` holds the detail text.

GraphQL `extensions.code` and `extensions.transactionDisposition` use the same types as [operation errors](models.md#graphql-errors) on Swift and Kotlin.
They persist for queued operations, record sync state and upload failures. Retrying clears them with the previous failure.

## Example: a moment that is still being sent

```swift
struct MomentRow: View {
  let moment: Moment

  var body: some View {
    HStack {
      Text(moment.text)
      if moment.sync.state == .pending || moment.sync.state == .sending { ProgressView() }
      if moment.sync.state == .failed {
        Button("Retry") { Task { try await moment.retry(action: nil) } }
      }
    }
  }
}
```

```kotlin
@Composable
fun MomentRow(moment: Moment) {
  Row {
    Text(moment.text)
    if (moment.sync.state == SyncState.Pending || moment.sync.state == SyncState.Sending) CircularProgressIndicator()
    if (moment.sync.state == SyncState.Failed) {
      Button(onClick = { scope.launch { moment.retry(null) } }) { Text("Retry") }
    }
  }
}
```

State changes arrive like any other change: the row is delivered again with its new state, as a `rewrite` edit of the stream.

## Queries by state

A query can filter on the sync state of the rows with the field name `sync`, whose values are `pending`, `sending`, `failed`, `unconfirmed` and `synced`:

```swift
let failed = Query<Moment>().where(.equal("sync", .string("failed")))
let unsent = Query<Moment>().where(.inList("sync", [.string("pending"), .string("sending")]))
```

```kotlin
val failed = Query("Moment", Moment).where(Condition.equal("sync", JsonPrimitive("failed")))
val unsent = Query("Moment", Moment).where(Condition.inList("sync", listOf(JsonPrimitive("pending"), JsonPrimitive("sending"))))
```

Use them for an "unsent" banner, a retry-all button or a badge with the number of pending changes. `sync` is a reserved name: a model cannot have a field called `sync`.

`retry(action)` resets the one failed operation and returns a new receipt; read its `confirmed()` for the result of the retry. It throws errors to the caller.

## The queue of operations

`operations()` (an `OperationQueueStream` in Swift) streams every write that has not ended, oldest first: the whole list when you open it and again after each change, then one `ended` item with the cause of the core (`OperationQueueItem.Ended` in Kotlin). A write enters the list before its receipt returns and leaves it when the server confirmed it or it rolled back.

Each item of the list is an `OperationInfo`:

| Field | Meaning |
| ----- | ------- |
| `seq` | the order of the write |
| `key` | an opaque string: the stored identity of the write, the same before and after reopen; an entry of a file transfer without a queued write has its own `transfer:` identity |
| `model`, `rowId`, `action` | the write; the same three arguments address `retry` and `discard` |
| `status` | `pending` (queued, not sent, or back in the queue after the network was lost), `sending` (an attempt was written and not answered), `failed` (refused and kept, `on_failure: keep`) or `unconfirmed` (the server cannot say whether it ran the write, no automatic retry); `sync.state` of the record shows the same word |
| `attempts` | how many attempts were written: 1 once the first request has left |
| `error` | the failure of a `failed` write |
| `createdAt` | when the write was queued |
| `blockedBy` | the `seq` of the failed or unconfirmed write of the same row that this write waits behind |
| `upload` | the value of `uploads[action]` of an active file transfer, as the row shows it; `uploadInfo` gives it as `UploadInfo` (nil/null for a write that is no transfer) |
| `arguments` | the declared parameters that an `unconfirmed` write holds, empty for every other entry; see [parameters of an unconfirmed operation](models.md#parameters-of-an-unconfirmed-operation) |
| `repeatRowIds` | the ids of the rows that one consent to `sendAgain` covers, empty when the entry cannot take consent; see [repeating an unconfirmed write](#repeating-an-unconfirmed-write) |

An active file transfer is in the list from its acceptance until it ends, also when its row does not exist, and after a restart. An entry that has an operation shows once and carries `upload`.

```swift
let scope = try DB.account()
for await item in scope.operations() {
  guard case let .queue(_, queue) = item else { break }
  badge = queue.filter { $0.status == .failed }.count
  if let refused = queue.first(where: { $0.status == .failed }) {
    try await scope.retry(model: refused.model, id: refused.rowId, action: refused.action)
  }
}
```

```kotlin
val scope = AccountScope.current()
scope.operations().collect { item ->
  val queue = (item as? OperationQueueItem.Queue)?.items ?: return@collect
  badge = queue.count { it.status == OperationQueueStatus.FAILED }
  queue.firstOrNull { it.status == OperationQueueStatus.FAILED }?.let { scope.retry(it.model, it.rowId, it.action) }
}
```

`retry` sends a failed write again and throws `NotFound` when the write is gone. `discard` drops a write that is not on its way and rolls back its optimistic change; it throws `InFlight` for a write that is on its way. A write queued behind a failed write of the same row waits and shows `blockedBy`.

### Repeating an unconfirmed write

The library never repeats an `unconfirmed` write by itself. Ask the user first, and warn them before any request: the server may already have run this write, so repeating it can deliver it twice, for example as a second message.

`sendAgain` is that consent. The first repeat sends the same `key` and the saved input. Only if the server answers that repeat with another authenticated unknown, the library gives the same row 1 new `key` and sends it once more, without asking again. The server cannot match a new `key` to the earlier write. A lost network never creates a new `key`. If the server answers unknown again, the write stops as `unconfirmed` and needs a new confirmation.

`sendAgain` returns a `RepeatReceipt` once the write is queued again. Call `confirmed()` on it to wait for the final outcome, including the rollback after an authorized key change. It returns without a value on final success. A refusal throws `Rejected` with the server failure. An unknown result throws `Unconfirmed`. Completion without a result throws `CompletedWithoutData`. An empty queue alone does not prove success. `operations()` shows the queue state meanwhile. `sendAgain` throws and queues nothing when the app is offline, the write is not `unconfirmed` any more, a repeat is already accepted, or `repeatRowIds` of the entry is empty.

An entry takes consent only when its `repeatRowIds` is not empty:

| Unconfirmed write | `repeatRowIds` |
| ----------------- | -------------- |
| An action without a new row | the receiver |
| The final write of one upload | the uploaded row |
| The joint final write of an upload batch | the member rows that are still there |
| An upload step, or a member that waits for the joint write | empty |

For an upload, the repeat sends only the saved final mutation. The library keeps the completed files and their signed references, and makes no new `PUT`.

To find the entry for a record, match `model` and look for the record id in `repeatRowIds`. Do not match by time or by order in the queue. Show 1 warning for a joint write, not 1 for each member.

Call this from the confirm button of your warning, with the entry the user selected:

```swift
func repeatConfirmed(_ selected: OperationInfo, in scope: AccountScope) async throws {
  for await item in scope.operations() {
    guard case let .queue(_, queue) = item else { return }
    if let current = queue.first(where: { $0.seq == selected.seq && $0.key == selected.key && $0.status == .unconfirmed && !$0.repeatRowIds.isEmpty }) {
      let receipt = try await scope.sendAgain(current)
      try await receipt.confirmed()
    }
    return
  }
}
```

```kotlin
suspend fun repeatConfirmed(selected: OperationInfo, scope: AccountScope) {
  val item = scope.operations().first() as? OperationQueueItem.Queue ?: return
  val current = item.items.find {
    it.seq == selected.seq && it.key == selected.key && it.status == OperationQueueStatus.UNCONFIRMED && it.repeatRowIds.isNotEmpty()
  } ?: return
  val receipt = scope.sendAgain(current)
  receipt.confirmed()
}
```

A saved write or upload whose operation the app does not declare any more (an app update with an older generated set) ends `failed` with a `refused` error once the registration of the app is complete. The text is "the operation <model>.<action> is not declared", and "the upload operation <model>.<action> is not declared" for an upload. `retry` throws `Invalid` with the same text until a registration declares the operation, then it sends the write again.

## How a mutation is sent

The network decides what happens to a mutation that did not get an answer:

- A send that fails without an answer (no connection, connection refused, a dropped request): the library sends the same request again. The record stays `sending` while it waits between tries, `sync.attempts` counts the tries, and the next try comes after a growing pause with random spread. After 40 tries the change is `failed` for retry or discard. To send one such record again, call `retry(action)`.

Later changes to the same record wait behind it.
- Offline (the platform reports no network): the change waits and spends no attempts. When the network returns, waiting changes are sent by themselves.
- A plain transfer started without a confirmed answer, or the app stopped while sending: the library sends the same saved request again with the same request id, and the record stays `sending` until the server answers or the retries end in `failed`.
- Encrypted requests with saved Pending repeat temporary failures using the saved identity. See [Retries](server-sync.md#retries).

The pause uses Clock and the stored attempt count, so restarting preserves the count.
See [Retries](server-sync.md#retries) for all budgets and the distinction between plain HTTP and encrypted Pending.
Temporary GraphQL codes keep optimistic changes pending on both transports.

| How the send ends | State | What happens to the record |
| ----------------- | ----- | -------------------------- |
| The server confirms | `synced` | the server row replaces the local one, a temporary id is swapped for the real one, references to it are rewritten |
| The server permanently refuses | `failed` with `on_failure: :keep`, otherwise gone | with `:rollback` the change is rolled back in one commit and the error is reported |
| A temporary GraphQL code, HTTP 408 or HTTP 429 | `pending` until the outbox budget is exhausted | the optimistic edit remains and sending resumes after a pause |
| No network or a busy send slot | `pending` | the change waits in the queue and goes when the network or the slot is free |
| A send fails without an answer | `sending` while the library waits between attempts, then `failed` after 40 attempts | retains the edit and encrypted Pending owner for retry or discard |
| The action names a mutation that is not registered in `open(operations:)` | the call throws `Invalid` | nothing is written and nothing is sent |
| No answer after a plain transfer started, including HTTP 5xx | `sending` | the library repeats the saved request, the server answers it once |
| Temporary encrypted HTTP failure with saved Pending | `pending` until the outbox budget is exhausted | the next attempt uses the saved request identity |

## What happens when the server refuses

You choose per action, in the model file:

`on_failure: :rollback` applies only to confirmed server refusals, while 40 undelivered attempts always retain `failed` and the edit.

| Setting | Result |
| ------- | ------ |
| `on_failure: :rollback` (default) | the local change is rolled back in one commit and the error is reported: a created record disappears, an edit gives back only the fields it still owns |
| `on_failure: :keep` | the record stays with `state = failed` and its error, and waits for your decision |

```ruby
operation :create do
  mutation "CreateNote"
  on_failure :keep
end
operation :like do
  mutation "LikeMoment"
  optimistic likedByMe: true
  on_failure :keep
end
```

`destroy` has no `on_failure`: the record is hidden at once. A refusal of the server rolls the destroy back: the record comes back with its files and list positions, without a `failed` state, and `confirmed` throws `Rejected` with `kept: false`. After 40 unreached attempts the destroy is `failed` with the error, attempts and time in `sync`: `retry(action)` sends it again, `discard(action)` keeps the record and drops the destroy. Declaring `on_failure` on `destroy` is an error.

A record in `failed` has two gestures:

```swift
try await message.retry(action: nil)     // back to pending, attempts reset, sent again
try await message.discard(action: nil)   // roll back the local change and drop it from the queue
```

```kotlin
message.retry(null)     // back to pending, attempts reset, sent again
message.discard(null)   // roll back the local change and drop it from the queue
```

Later changes to the same record wait behind a `failed` change and are sent after `retry(action)`. Other records are not blocked. `discard(action)` of a created record also drops the changes queued on it.

## Online and offline

Opening starts network monitoring on both platforms. Kotlin requires an Android `Context` as the first argument. The bindings hand one observer object of the platform to the core: it starts with the database and the core stops it before `close` returns. Each OS value (network path, app foreground, power saving mode) goes to the core as one input. An app calls nothing for them.
Mutations, uploads and loads read the same core flag. While the network is away, changes and uploads wait, and a load or refresh fails with `Offline`. Before the first network value of the system they wait for it. When the network returns, waiting changes and uploads are sent by themselves and open lists that failed on the network read again once.

### Network status

`NetworkStatus` shows the network of the phone as the platform reports it. It is the last path the OS observer gave the core, and it is `nil`/`null` before the first. The first of `NetworkStatus`, `serverConfig` and `open` starts the one network observer of the platform for the process, and it lives to the end of the process. The database and `serverConfig` read its value and start no network observer of their own. The value does not depend on the server, the cable, retries, the session, `open` or `close`. The app keeps no network observer of its own. Kotlin requires an Android `Context`: `NetworkStatus(context)`.
`path` is the current `NetworkPath`: `online`, `kind` (`wifi`, `cellular`, `other`, `none`, where `none` appears only while the phone is offline) and `network`. The `network` number grows each time the default network of the phone changes, and the core does not read it. A change of the default network while online gives two neighbouring elements with `online` true and different `network`, so an app sees the move from wifi to cellular or to another network of the same kind. `isOnline` is `path.online`, and it is `nil`/`null` before the first path. `changes` in Swift (an `AsyncSequence` of `NetworkPath`) and `flow` in Kotlin (a `Flow<NetworkPath>`) deliver the current path first, then each change. A path equal to the current one wakes no reader. A slow reader gets the newest path. Cancelling a read ends only that reader. All `NetworkStatus` instances read the same process-wide source.

On Android, `online` is the validated physical path. A restriction of the app UID alone leaves `online` true and wakes no reader. Ordinary requests wait until the current validated default network is reported unblocked, and a report for an earlier network does not unblock the current one. When Android unblocks it, waiting ordinary work resumes once. A user-initiated transfer keeps the network assigned to its job during the restriction, and its upload steps and final mutation go out under it. The queue sends them from the same reading as the session, so a restriction alone neither stops nor repeats them.

```swift
let network = NetworkStatus()
let now: NetworkPath? = network.path
for await path in network.changes {
  print(path.online, path.kind, path.network)
}
```

```kotlin
val network = NetworkStatus(context)
val now: NetworkPath? = network.path
network.flow.collect { path -> println("${path.online} ${path.kind} ${path.network}") }
```

## Refreshing

A whole list refreshes with `refresh()`. The load state of the relation (`phase`: `idle`, `loading`, `loaded`, `failed`, with `error`, `settled` and `hasMore`) is part of every list delivery, see [live data](live-data.md#state-of-a-stream).

Stored window read failures appear in the load snapshot, including its first delivery.
With rows, the phase is `loaded` with an error. Without rows, it is `failed`.
When a mutation reloads watched lists, its result reports all failed reloads and freshness reads.

## Guarantees

- The whole `sync` value is part of every delivery: a change of `state`, `actions`, `dirtyFields` or `error` without a data change still reaches observers, in order. The parent of an included row is delivered when the sync of that row changes.
- The state is written in the same commit that changes the queue, so a reader never sees a queued change without its state.
- Every queued change is durable: a record created offline stays `pending` across restarts and is sent when the queue next runs, for example after a reconnect. A change that was `sending` when the app stopped is sent again with the same request id after the restart.
- When the server answers, the temporary id is replaced by the real one in one commit and the state becomes `synced`. Readers see the swap as a `rewrite` edit with the `temporary` id.
- Rows and queued changes of other models that point at the temporary id through a declared association are updated in the same commit.
- A rollback restores the state saved in the change itself and only the parts the change still owns, see [writing data](writing-data.md#rolling-back).

## Uploads

A file upload is a pending operation of its record. While it runs, `record.sync.state` is `pending` or `sending`, and `record.uploads[action]` adds the stage, the sent bytes and the fraction. `retry(action)` and `discard(action)` work the same way. See [Files](files.md#uploads).

When the server cannot say whether it ran the final write of an upload, `record.sync.state` and `record.uploads[action].status` are `unconfirmed`. The file and the queued write stay, the upload carries no failure, and nothing is sent again. `retry(action)` and `discard(action)` throw `InFlight`. Reading the receipt throws `Unconfirmed`.

When the server ran the final write and gives no result, the upload ends and releases its file. Reading the receipt throws `CompletedWithoutData`, for one file and for a batch.
