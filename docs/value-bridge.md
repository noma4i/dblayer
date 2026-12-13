# Value bridge

A stream gives your screen values, not live objects.
The core sends a snapshot, then deltas keyed by row id.
Your screen keeps its own projection of those values.
Swift uses Observation. Kotlin uses a `StateFlow`.

## Account scope

Make one `AccountScope` after the sign-in.
It holds the session epoch. Every stream and command of the account carries it.
A sign-out or an account switch changes the epoch.
The streams of the old epoch end with one outcome.
The root of the app builds its screens again for the new scope.
An object of the old account does not live on in the new one.

```swift
let scope = try DB.account()
let user = Projected<CurrentUser>(try scope.singleton(CurrentUser.self))
let thread = Projected<Message>(try scope.stream(Message.thread(containerId: id)))
```

```kotlin
val scope = AccountScope.current()
val user = Projected(scope.stream(CurrentUser.current), CurrentUser, screenScope)
val thread = Projected(scope.stream(Message.thread(id)), Message, screenScope)
```

## Values

| Value | Meaning |
| --- | --- |
| `snapshot` | The whole result at a revision. It is the first value. |
| `delta` | The steps from the rows the reader holds to the rows after `base`: insert, rewrite, remove, move. |
| `count` | The number of matching rows at a revision. |
| `operations` | The queue of operations at a revision. |
| `state` | The load state changed and the rows did not. |
| `ready` | The event source is ready. |
| `changes` | The rows changed at a revision. |
| `event` | One event of a model. |
| `cableClose` | One socket close and its position. |
| `lost` | The events at the positions `first` to `last` are gone: the reader was slow or the event could not be read. |
| `gap` | The subscription missed an unknown number of events. |
| `status` | The state of a file upload. |
| `ended` | The stream ended by itself: session ended, database closed, query invalid. |

The core keeps the values of a stream in one journal of at most 256 values. The reader takes them one by one: `for await` over a `ValueStream` in Swift, `ValueStream.values` in Kotlin. Swift and Kotlin keep no buffer of their own.
A stream has one reader. The first iterator or collector claims it, a second one gets one `ended` value with the cause `invalid`, and a reader that leaves ends the stream in the core.
Every value names its stream, its epoch and its position in the journal. A `lost` value takes the place of the positions it names.
A full journal of a list drops the values that a new snapshot replaces and sends that snapshot. A full journal of events keeps the newest events and one `lost` range for the oldest ones.
The end of a stream is kept apart from the journal and comes once, after every other value. When the session ends or the database closes, the values of the old account that were not read are dropped and only the end follows.
Each state says whether the first load `settled` and up to which `revision` of the database its rows are read.
A projection ignores a value of another epoch.
A projection applies each delivery as it arrives and decides nothing. A row that cannot be decoded makes the projection ask the core for one new snapshot.

## Cell types

The core sends each cell of a row in the form its field declares. Swift and Kotlin read a cell as that type and nothing else: a cell of another type throws, and the projection asks the core for a new snapshot.

| Declared type | Cell |
| --- | --- |
| `id` | text, also when the server sent an integer |
| `string`, `date`, enum | text |
| `int` | integer |
| `num` | real, also when the server sent a whole number |
| `bool` | bool |
| list of a scalar | sequence of cells of the element type |
| nested object | sequence of its members in declaration order |
| nested array | sequence of such sequences |
| union | sequence of the member name and the members |
| `json` | the JSON tree: null, bool, integer, real, text, sequence or keyed cells with unique keys |
| `file` | sequence of `id`, `size`, `name`, `mime` and `sha256`, null when the row has no file |

`attach` and `file` return the same description as a record, not as text.

## Reading a projection on screen

The first delivery of a stream is a snapshot. It carries its own edits: the steps from the rows the reader holds (none at first, so every row is an insert) to the rows of the snapshot.
A delta carries the steps from the rows before to the rows after.
`edits` holds the steps of the last delivery only: the core merges the deliveries a reader did not take.

On iOS 17 a SwiftUI view reads `Projected` through `@Observable`: it tracks the properties it reads, and `withObservationTracking` reports the next change.
`Observations { }` needs iOS 26. Code that targets iOS 17 does not use it.
On Android the screen collects the `StateFlow` of the projection.

## Offline and reconnect

Every write waits for the network in the queue: `create`, `update`, `act`, `destroy`, a send and a media upload. The queue sends one request at a time, oldest first.
A write whose attempt failed on the network goes out at once when the network returns, without a wait for its backoff.
While the network is away `refresh`, `loadMore` and a one-off load fail at once with the network error, and the stream state shows it.
A list stream opened with `refreshOnConnect` loads again once each time the network returns. The app writes no refresh for that moment.

An action that has a mutation and no `optimistic` line returns after the server answered.
It returns the row at the root of the answer. When that row has another id than the receiver, the receiver row stays unchanged and the answer row appears in its own chat.
An action with an `optimistic` line shows its change at once as unsent and ends as synced after the answer.

## Claiming a reader

Apps read a `ValueStream`. A direct user of the bridge calls `claimReader()` on a read stream once. It returns `Claimed` with the reader number for `pull`, or `Ended` with the cause `invalid` when another reader already holds the stream. A stream that ended by itself still returns `Claimed`: `pull` then returns the `ended` value. After release, each later claim returns `Ended` with the cause `closed` and no reader number. Each new iterator or collector receives `closed` once and finishes. `pull` with the released number still returns `ended` with the cause `closed`.

The last lease of a live entity releases its source, even while a reader holds the stream. A waiting `pull` then returns `ended` with the cause `closed`. A later first `pull` returns `ended` with the cause `cancelled`. The reader gets that one value, and every next `pull` returns nothing. A refused `pull` (another reader, or a second waiting `pull`) gets `ended` with the cause `invalid` for that call alone.

```swift
switch await reader.claimReader() {
case let .claimed(reader: number): value = await reader.pull(reader: number)
case let .ended(cause: cause): log(cause)
}
```

```kotlin
when (val claim = reader.claimReader()) {
    is ReadClaim.Claimed -> value = reader.pull(claim.reader)
    is ReadClaim.Ended -> log(claim.cause)
}
```

## Reading and stopping

A stream lives while its reader lives.
Release the `Projected` model, cancel its task or close its scope.
The core then drops the subscription. Nothing is delivered after that.

The first value comes from the cache of the core when it holds the query.
The call that opens a stream never reads the database on your thread.

## Every path is a stream

Queries, counts, a row by id, model events, row changes, the queue of operations and upload status use the same values. See [live data](live-data.md).
One owner in the core serves each stream. The Swift and Kotlin bindings keep no registry, no lock and no cache for it.

## Calls on a stream

| Call | Result |
| --- | --- |
| `refresh()` | Loads the relation again. |
| `loadMore()` | Loads the next page. |

A stream knows its own relation. A stream without a relation fails both calls with `Invalid`.

A call that outlives its epoch ends with `NoSession`.
Server work without a session or transport fails with `NoSession`.
Its late answer changes nothing, and a request of the stream does not start in the next epoch.
A delivery that was prepared and not yet handed over is withdrawn by the cancel of the reader and by the end of the epoch.
A stream whose source cannot be connected ends once with the `invalid` outcome.

## Sending a message

`scope.send` writes the row at once and queues it for the server.
It works without a network and after the app closed.
The row shows in the stream with its sync state.
The server confirms it and the temporary id becomes the real id at the same position.
The receipt carries the optimistic row and the revision of the local commit.
`confirmed()` waits for the one result of that operation: the value, `Rejected`, or the error of the end of the wait.

```swift
let sent = try await scope.send(Message.self, values: ["text": .string("hi")])
let confirmed = try await sent.confirmed()
```

```kotlin
val sent = scope.send(Message, buildJsonObject { put("text", "hi") })
val confirmed = sent.confirmed()
```

A command for an epoch that has gone is refused.
A send needs a signed-in session.
Pending commands of an ended account end with it. They do not go to the next account.
Every write survives the network and the app: it waits in the queue and goes out when the network returns.
An operation that declares `expires_after:` is rolled back with the outcome `rejected` (kind `expired`) when its time is over before it is sent.

## Commands of an account

Every command, one-off read and blob call carries the epoch of an account.
Pass the scope of the account: a call of an account that left ends with `NoSession` and changes nothing for the next account.
Without the argument the call belongs to the account that is signed in when it is called.
A create that the server answers, such as a new group, returns a receipt with the optimistic row. Its `confirmed()` carries the confirmed row.

```swift
let group = try await Chat.create(title: "Friends", serverRevision: 1, lists: ["main"], in: scope).confirmed().value
let rows = try await Chat.list("main").read(in: scope)
```

```kotlin
val group = Chat.create(title = "Friends", serverRevision = 1, lists = listOf("main"), account = scope).confirmed().value
val rows = Chat.list("main").read(scope)
```

## What the work costs

An idle stream sends no request and wakes nothing.
A stream that ended leaves no observer: a write after its last reader left reads nothing. `retainedObservers` counts only the observers of an explicit read that keeps them.
A reader that falls behind finds at most 256 values in the journal. A list reader then gets one new snapshot, an events reader gets one `lost` range before the events that were kept.
A change of one row sends one row and decodes one row.
The number of subscriptions is the number of readers.
