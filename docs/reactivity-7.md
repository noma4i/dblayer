# Reactive selections in DBLayer 7

This guide describes the 7.0 design. A selection describes the values a screen needs. Rust follows changes to those values. Swift and Kotlin subscribe, display the result and release the subscription.

See the [acceptance checkpoint](../PLAN-7.md#acceptance-checkpoint) before relying on ordered subscriptions, cancellation or overflow handling.

## Local observation and network use

In the 7.0 design, a passive reader follows committed data. It has no permission to fetch a row, open a channel or retry a failed request. An explicit read or another eligible subscription can update the same row. The passive reader receives that change. If a notification only marks the row stale, the next eligible read can repair it.

The development branch still violates this rule. In a Rust host check, six passive readers received local updates on both sides of a network change. After connectivity returned, the transport received nine node requests for those six keys. The count includes transport attempts. It does not measure server executions.

### Moving from 6.0

The 6.0 tests expected a node reread after reconnect for a watched row with `Never`. In the 7.0 design, `Never` keeps the row visible without requesting network access. Audit screens that relied on the old reread. If a screen needs to refresh expired data, give it a `Stale` observation while visible. A fresh row needs an explicit reconnect reload if the screen requires a request on that edge.

Channel ownership is a separate check. A signed host test kept one unrelated channel open. A passive entity reader raised the count to two. Adding and releasing an active reader left both channels in the count. The passive reader still received a local edit. A plain list and a separate count also acquired a channel on a model with a declared subscription. Both kept it after a membership change. These host checks measure retained interest. They do not establish what a live server received.

### Shared changes

Suppose a screen watches tag events while two notes remain cached. The shared feed reports a change to one note without sending its fields. Keep the cached text visible. Mark that note stale even when no screen watches it. A tag with the same ID cannot invalidate the note. Leave the other note fresh.

The next eligible read can refresh the changed note. Closing the tag screen releases its channel interest and preserves the invalidation. A passive note reader grants no permission to fetch. If one frame changes both models, the tag event must expose the committed changes to both.

An unused subscription can declare a delay for its own updates. That delay cannot split a shared frame or postpone one of its rows.

If a frame changes a note from 7 to 90 and then to 91, a live event reader receives both transitions.
The first event carries 7 and 90. The second carries 90 and 91. The next change starts from 91.
Only the final value becomes visible in storage. A failed transaction publishes no changes.
Use event positions for delivery order. Event rows have no revision information. Compare stored row revisions to check a shared commit.

Rust host checks expose gaps on the development branch. With no note reader, a lookup returned the previous value in both record orders. With a passive reader, the request log attributed a refresh to the event. That label alone cannot establish whether the send preceded the lookup.

## When an ordered subscription starts

Rust reserves the call order before scheduling work. Keeping a used call handle cannot delay the next operation. Releasing it cannot detach the subscription.

A Rust value clone of the root database shares the same open database. It sees changes made through the original after cloning. When the caller drops the opener and original handle, the surviving clone can still open a list subscription. The same reader receives the initial snapshot and subsequent edits.

For a change stream, Rust records a position among Store writes. The stream excludes earlier commits even if their notifications arrive late. It includes later commits even before the first reader asks for a value. For example, if A committed before registration and B committed before the first claim, the reader receives Ready followed by B.

Cancelling a pending subscription withdraws it without waiting for an unused earlier handle. A close that won first leaves Closed. A declaration already refused at admission keeps Invalid. The first valid reader can consume that result once.

A pending reader claim reserves the subscription. A second claim fails with Invalid. If the first caller leaves before receiving a reader number, a new caller can claim the subscription. The claim completes only after admission or termination. Closing the database releases the waiting caller even when an earlier ordered handle remains unused.

If you request an account list during reset using the ending session, the first read returns SessionEnded. This also applies when you wait until the next sign-in before reading. The next read returns no item. Create a new subscription for the new session.

## When a reader falls behind

A change stream starts at registration. A later reader receives no earlier changes. Each nonempty batch gets one position, even when it contains several rows.

A reader can retain 256 event deliveries. With 257 unread batches and no reserved item, the first delivery reports loss of positions 1 and 2. Batches 3 through 257 follow in order. A reader that consumed each batch loses nothing. A reserved head keeps its place until acceptance. Dropping a pending wait cannot consume that item.

Ending the stream discards unaccepted data. The first terminal cause remains available once. Later pulls by the same reader return no item. A foreign reader number always fails without consuming that cause.

## How Rust tracks changes

DBLayer 7 uses its own dependency graph in Rust. The model generator identifies fields that affect each selection. Rust adds the specific keys a screen currently follows. Two screens can share a calculation while each keeps its own subscription.

For example, changing a preview author's name updates the affected cards. If the list sorts by message time, the name change leaves the order untouched. If the list sorts by author name, Rust also updates the affected positions. Neither screen needs to compare lists or run a second query.

## Which libraries do what

| Component | Job in the 7.0 design |
| --- | --- |
| DBLayer's Rust graph | Match committed changes to active selections. Share calculations while keeping a separate cursor for each screen. |
| SQLite through rusqlite | Store rows and indexes. Read related values from one consistent snapshot. |
| [Tokio watch](https://docs.rs/tokio/1.53.2/tokio/sync/watch/) | Signal that a newer value is available. Rust keeps the value and checks access when the screen claims it. |
| Swift Observation and Kotlin StateFlow | Notify the UI and expose the current Rust value. The app owns view state such as scroll position. |

Current state and ordered events have different delivery rules. A badge can jump straight from 2 to 5. An event consumer needs the intervening occurrences. Rust keeps those in a bounded journal and reports a gap if history expires.

The design borrows lazy evaluation from reactive_graph and batched list edits from eyeball-im. Neither runs a second graph. The choice of collection remains open. We will compare imbl's persistent vector with a contiguous vector on edits, moves and retained snapshots. The comparison includes memory after a slow screen releases its old value.

## How two screens share a selection

Rust runs two state machines inside Delivery. The first tracks a calculation shared by matching subscriptions. The second tracks what each screen has accepted. The app has no state machine to drive.

| Event | Shared calculation | Each screen |
| --- | --- | --- |
| First subscription | Register interest before reading the database. | Wait for a complete value covering registration. |
| Edit during a read | Check intervening changes against the dependencies the read discovered. Schedule another pass if needed. | Keep the last accepted value until the next one arrives. |
| One screen falls behind | Continue serving the other screen. | Apply edits only from the accepted version. Request a complete value if history no longer covers it. |
| One screen closes | Keep the calculation while another screen needs it. | Retire the closed subscription. A delayed notification cannot reopen it. |
| Last screen closes | Retire the calculation and release its dependencies. | A later subscription starts with a new identity. |

For example, an inbox and a detail screen can both follow the same author. Closing the detail screen leaves the inbox subscribed. If the inbox misses too many changes, Rust replaces its value without restarting the other subscriptions.

### What counts as received

A screen that observes current state can skip intermediate values. A notification gives it access to the latest authorized value when Rust processes the claim. Even if a second edit arrives while the notification is on its way, the screen needs no third edit to catch up.

A state iterator accepts a value when the language delivers it to the iterator. If cancellation prevents that handoff, the next request gets the complete current value. Cancelling one request leaves the subscription available. Disposing of the iterator releases it. An ordered event iterator instead preserves the unaccepted event unless its history expires.

The first operation that ends a stream determines the result for its reader. Suppose a screen closes before the iterator reads that result.

| What happens before the next read | First result on the original iterator |
| --- | --- |
| The stream is cancelled, then the reader is released. | Cancelled |
| The reader is released, then the stream is cancelled. | Closed |
| The reader is released before reset ends its account session. | Closed |
| Reset ends the account session before the reader is released. | SessionEnded |

The session ends when Rust revokes access to the account. Clearing credentials can still be in progress.
Each reader keeps its own result, even when the application reads the results in reverse order.

After the iterator consumes that result, cleanup cannot produce a second ending. A later request on the same iterator returns end of iteration.

Each reader belongs to one subscription. Using another subscription's reader returns the same generic Invalid error before cancellation, while the final result is pending and after it has been read. Closing the database preserves this rule. Only the original reader can consume its final result.

If you subscribe through a retained database handle while the platform observer is stopping, the first read returns Closed. It does not wait for the observer or return cached rows. The next read returns no item. The database still waits for the observer to stop before completing close.

### Opening the same database again

Closing the database ends each live iterator with Closed. If cancellation already won, the original iterator keeps Cancelled until its first successful read of that result. You can consume the result even after reopening the same file.

Subscribe again to read the reopened database. The old iterator cannot read the new rows or consume an update intended for the new subscription. You never need to drain an old iterator before opening the file again.

### Joining during a write

Suppose a write finishes before a second screen subscribes, but the first screen still displays the previous title. Rust checks the committed database revision before sharing the result. The second screen waits for a snapshot covering the completed write. An error reading an earlier snapshot cannot end that new subscription.

The two screens can show identical rows at different revisions. For example, screen A receives a list at revision 10. An unrelated settings change commits at revision 11. Screen B joins the list and receives a snapshot covering revision 11. Screen A keeps its original revision. If the next edit arrives as a delta, Rust uses each screen's own accepted version as its base.

The same rule keeps upload progress consistent with the displayed row. If the latest progress needs a newer row, Rust keeps the compatible value and schedules another read. A screen can skip intermediate progress updates without moving back to an earlier displayed value for the same attempt.

## Following a reference

Consider an inbox card displaying a preview and its author. The model declaration identifies the fields the card reads. Rust binds them to specific keys when the screen subscribes.

1. Two screens show the same card. They share the calculation and accept values independently.
2. A new preview points to an author missing locally. Rust publishes the preview with an absent author and tracks the missing key.
3. The author arrives. The card gains the name without another write to the card. The previous author's name no longer affects it.
4. One screen falls behind. If Rust cannot apply the next edits to that screen's accepted value, it supplies a complete current value. The other screen keeps receiving changes.
5. The last screen releases the card. Rust removes dependencies that no remaining selection needs.

## Checking the cost of an edit

A screen can receive one changed item even when the database reads every key. The 7.0 design lets you check both the visible result and the cost of producing it.

1. Subscribe to read diagnostics and wait for Ready. Open a fresh local list ordered by a unique indexed integer rank.
2. Select the key, rank and a 32-byte title. Wait for the screen to accept the initial list. Check that the initial read counted its keys and decoded titles.
3. Replace the first title with another 32-byte value. Keep all ranks unchanged.
4. Follow the operation token to its committed revision and calculation. Match the screen's observation, revision and publication ordinal to the accepted value.
5. Check that the only offer went to this screen. Collect WorkComplete for its cause and Settled for the operation. Include discarded attempts. Count each physical work token once.
6. Measure one indexed read of the edited item separately. Then verify the new title and the complete key order outside that measurement.
7. Repeat independently for the middle and last items. Compare lists of 1,000, 10,000 and 100,000 rows.

| Observation | Interpretation |
| --- | --- |
| One item changed, but all keys came back from SQLite | The database enumerated the list. |
| SQLite returned one key, but Rust compared every item | The list scan moved into memory. |
| Reading the last card visits every preceding key | Indexed access still scales with list length. |
| Two screens accepted the same calculation | Count the calculation once. Check each screen's acceptance separately. |
| The diagnostic stream lost records | The visible result can still be correct. The cost remains unknown. |

The calculation can finish before a slow screen accepts its value. An accepted value can also arrive before the last work record. Require both signals. Missing links or unverified counters leave the cost unknown. Releasing a screen never requires draining diagnostics.

## An inbox with 70 conversations

Subscribe to conversation keys ordered by message time. For each visible card, select the title, preview, preview author and activity. Select the unread total separately for the badge. The total covers the declared set, including conversations outside the visible page.

| Change | What the screen receives |
| --- | --- |
| An author changes their display name | Updated previews for that author. List order stays the same. |
| A message becomes the latest preview | One card value containing the new message and its author. A missing author appears absent. |
| The previous author changes later | No change to this card unless another selected field still references that author. |
| A conversation moves into the visible range | Updated order with the entering conversation and the displaced key removed from the range. |
| A typing signal expires | Activity disappears without an application timer. |
| An upload advances | Only selections requesting progress receive the change. |

A search result can supply a specific preview message. Without that argument the card follows the latest message. The selection follows the chosen message even when the list of conversation keys stays unchanged.

Put fields that must agree in the same selection. Separate subscriptions can reach the UI at different times. Keep view concerns such as swipe position, focus and animations in the app.

## Optimistic changes

Suppose a person pins a conversation offline, then changes its mute setting. The list reflects the pin once Rust commits the intent locally. If the server rejects the pin, Rust restores the correct position using the latest confirmed data. The mute change remains. The screen never saves an old copy for rollback.

An accepted send can replace a temporary message ID with a server ID. The same item stays selected. Observing the receipt distinguishes a pending send from a confirmed one even when the message body stays identical.

## Subscription lifetime

Use Swift Observation or Kotlin StateFlow for current state. A stalled screen can skip intermediate states and receive a complete current value. Use the ordered event stream for individual occurrences. If the event history overflows, the reader receives the missing interval.

Two screens can share a calculation. Leaving one screen releases its interest without cancelling the other. A retained value does not keep a subscription alive. Ending an account invalidates its readers, including queued updates. Device observations remain available.

Choose [read demand](design-7.md) separately. A local observation receives committed changes without requesting the network. Keeping 70 keys in memory does not start 70 requests.

### Local account lists

An account list requires a verified active account, even when all rows are local.
Without access, a direct query must return `NoSession`. A subscription must deliver `SessionEnded` once and then return no item.
An authorized empty list delivers a snapshot with zero rows.

In the 7.0 design, Rust checks access when you request the list and again before admitting it.
If access ends while the first snapshot is loading, the reader receives `SessionEnded` and then no further items.
Signing in again with the same account requires a new subscription.
Switching delegated subjects also ends readers tied to the previous subject, even if you switch back.
A device-only list survives account changes. Resetting its own source ends it with `Closed`.

The development API cannot yet [switch delegated profiles](data-sources.md). Signing out and back in changes the account session and cannot verify this behavior.

**Development build warning.** In Rust host checks, a signed-out subscription returned an empty snapshot with or without session ports.
After reopening a populated file without verification ports, the first snapshot contained the saved account row.
Reopening with the original ports restored the same account, row ID, revision and values.
These checks used synthetic data in one process. Keep this build away from real account data.

### Local data during account reset

A local model belongs to the device unless you declare another scope.
Reset must preserve a device list and its existing subscription, even when no account was signed in.
For example, adding a second note after reset must deliver both notes to the original reader.
The [device reader check](../PLAN-7.md#session-reset-evidence) remains red. Closing the database ends the subscription.
For an account list, subscribe again after verified login.

### Cancelling a stream with a pending read

A wake tells a Rust iterator to poll again. Only a poll that returns the item accepts it.
If you cancel the live stream before that poll, the iterator owes you one Cancelled result.
If you keep the pending read, it returns that result. If you drop the read after the wake, request another item on the same iterator.
That request returns Cancelled. Once you receive Cancelled, further reads return no item.
A second simultaneous read on that iterator returns Invalid and leaves the first read in place.
Other subscriptions to the same selection continue receiving changes.

### Dropping a read while the stream stays active

Suppose a screen has revision 1. A write produces revision 2 and wakes the pending read.
If the screen drops that read before accepting the rows, its next read receives a complete current snapshot.
It needs no further write. Rust cannot send edits based on revision 2 until the screen has accepted that revision.
Another screen accepting revision 2 advances only its own position.

### Reading ordered changes

Use a separate subscription for each independent reader. A reader number belongs to one subscription, even after the database closes.
Releasing an unrelated number leaves the current read in place. A competing claim cannot replace an earlier pending claim.

Suppose a write wakes your pending read and another write commits before you resume it.
Dropping that read keeps the first change at the front of the queue. The next two reads return both changes in commit order.
This differs from a state selection, where one complete snapshot can describe both writes.
