# DBLayer 7 design

This guide describes the 7.0 target. Use the 6.x guide for installed releases.

Read the [acceptance checkpoint](../PLAN-7.md#acceptance-checkpoint) for verified behavior and open decisions. A design example does not establish package availability or upgrade safety.

## Choose the work a screen needs

Use [reactive selections](reactivity-7.md) to observe a list, a single item or a related group of fields together.

[Data sources](data-sources.md) explains storage, GraphQL, REST, custom adapters and batching. Rust owns the database, request order, retries and delivery. Swift and Kotlin translate values and connect OS events. Keep screen state in the view. Avoid a second queue or cache in the app.

Open once. Wait for restoration before using the database. On the same opener, a second open returns `Invalid` during startup or normal use. Once shutdown stops admission, another open returns `Closed` until release. Wait for close to finish before reopening.

Calls enter in start order on one calling path. Simultaneous callers across threads have no implied order. Use a committed result when a later action depends on it.

A local observation starts with a committed snapshot. Rows, revision, load state and error describe the same point in time. A failed refresh with usable rows keeps them visible with the error. Show a failed empty view only when there are no usable rows and loading fails.

| Read policy | When the observation requests data |
| --- | --- |
| Never | No network work. Observe local changes from any writer. |
| IfMissing | Only while the value is missing and no authoritative absence covers it. |
| Stale | When missing, expired, failed or invalidated and execution is permitted. |

A fresh successful Stale observation skips reconnect unless you explicitly request reconnect reload. The Never policy rejects that option. A cached row counts even if it arrived through a list. Keep generated projections local by default. Collect a remote observation only for the duration of demand. End that collection when leaving the screen. Retaining a model does not grant permission to fetch.

Consider a list of 70 cached items. Bind their labels locally. After five minutes offline, reconnecting starts zero reads for those labels. A committed rename still reaches the label. If an editor also requests one stale item, it can fetch that item. Closing the editor withdraws its queued read even while the label remains.

If the list must refresh all labels, observe the member fields with Stale on the collection. Observing IDs alone cannot refresh those fields. Even with unchanged IDs, 70 expired items can receive new values in one compatible bulk request. No later socket event is required.

## Pages and events

Queries share work only within the same source, account and normalized selection. A refresh replaces the page chain. An earlier continuation cannot append after replacement. An invalid cursor restarts once. A repeating cursor stops pagination. Preserve the last committed rows and cursor on failure.

A newer edit survives a delayed page. Events with sufficient evidence update local readers. A gap marks affected data stale. Repair waits for eligible remote demand. A passive reader cannot open a socket or keep a retry alive.

## End work safely

Ending an account ends its streams. Create new observations for the next account. Close captures the current database generation. Concurrent closes share cleanup. A late callback cannot publish into a new database. Wait for release before reopening.

Keep the database open while reading a subscription. You can release the temporary handle used to order the subscription call. The reader still receives the initial rows and later edits.

Only one reader can claim a stream. Dropping an unfinished claim frees its place. Dropping one pending read keeps the subscription active. Cancelling the stream ends it. The first reason for termination remains available once, even if the database closes before the first read. Later reads return no item.

## Verify what happened

Subscribe to scheduling decisions before changing connectivity. Match the observation token, database generation and event ordinal. Wait for scheduling completion across reads and sockets. Follow linked decisions through withdrawal and permit return. Check which keys stayed local, joined work or acquired pending or dispatched work. Compare against actual transport requests and subsequent local delivery. A missing ordinal makes the observation inconclusive. An empty request log alone proves nothing.

Compare local latency separately on Apple and Android hardware. Freeze the three slowest baseline scenarios at 10,000 rows per platform. Require half their p95 and no reproducible regressions elsewhere. Include cold and warm runs, memory, work and wakeups. Lost results invalidate a run. At settled idle, expect no polling.

### Ordered GraphQL results

For an ordered nodes query, expect one position per ID sent. A null occupies a position. A missing or extra position invalidates the entire answer. Each returned ID must match its request position. If two objects trade places, every position in that exchange reports Invalid. Other exchanges keep their results. The database keeps the previous rows, including unchanged neighbors, and inserts nothing from that answer. A later valid read can update the same IDs.

### When one field fails

An indexed resolver error can affect one item in an otherwise valid answer. For example, if a required field fails and its list item becomes null, DBLayer keeps the previous row for that item. It saves the healthy neighbors. The failed field does not establish deletion. A later successful read can replace the retained row.

If the server returns a null item without an error, keep the previous row and its revision. The target bulk result reports MissingValue for that position. Only a declared deletion guarantee and a matching authoritative response can remove the row. An ordinary null never signals deletion. This also applies to a forced single lookup. A NOT_FOUND error alone cannot authorize deletion.

A failed refresh does not extend the freshness period. A new request alone cannot tell you when the last successful read committed. Failed reads also qualify for repair.

A field error without a declared transient classification does not trigger an automatic retry. A bulk lookup reports the failure in its original position, including repeated occurrences. A retained row cannot stand in for a successful result.

### Bulk reads and retries

Ask for the same ID twice and receive its outcome twice in the requested order. Rust sends each distinct ID once per round. Only members whose errors are all transient can retry within budget. The call waits for their final outcomes. Cancellation withdraws your interest. Other callers keep their own deadlines. At your deadline unfinished positions report Timeout.

For each compatible ID, an explicit request within one second reuses even a terminal exchange failure unless invalidated. Reuse does not restart the second. An idle observation cannot repeat a permanent failure whenever a permit becomes free. A new eligible demand, such as a reconnect with a live Stale observation, can request repair.

### Shared work and caller errors

An explicit bulk call forces a read. A Stale observation does not. The two wait their turn for the same key. A background repair cannot satisfy a forced request by itself. Rust first joins compatible active work. Only an explicit exchange starts the one-second interval. One caller timing out does not cache a timeout for another caller.

A position can carry its own earlier field errors alongside a shared refusal of the final exchange. For example, two entries for the same ID report the same failure. Another ID keeps its own error history. If authentication fails without revocation, the affected exchange reports Unauthorized. The session remains active.

Reuse applies per ID. Read 1, 2 and 3 together. After 999 ms, asking for 3, 4 and 2 fetches only 4. One millisecond later the same request fetches 3 and 2 if they settled together initially. Reading them again did not renew their age. A newer edit or deletion invalidates the corresponding cached answer.

A retry round covers all unresolved eligible IDs for one caller, even across multiple requests. A separate caller cannot spend your round. Losing permission to run ends pending explicit reads visibly. Observations can retain repair work. If the account scope ends before delivery, the entire account call fails without returning private rows.

Declare retryable HTTP statuses and server error codes on the operation. A connection reset qualifies by default. Message text cannot make a failure retryable. An access refusal takes precedence over any retry setting.

Explicit requests require execution permission even when all IDs have recent results. Local observation remains available. If the last caller waiting to retry cancels, the intermediate failure stays out of the cache. Reusing a final failure gives you only that exchange's errors. If an explicit bulk lookup takes a pending repair for an ID and fails, the eligible observer retains one repair.

### When the one-second interval starts

Measure from the time Rust settles each ID. Time spent waiting for the server does not consume the interval. If a request starts at 0 ms and its rows commit and settle at 500 ms, a compatible request at 1200 ms can reuse them. At 1500 ms they need a new read.

A terminal GraphQL refusal also has an expiry. Suppose a lookup fails at 0 ms and the server recovers at 200 ms. An identical request at 999 ms still reports the original failure. At 1000 ms a new request can reach the recovered server. This rule applies while the caller retains access and the selection remains valid.

No subscription is required between these calls. Closing and reopening the database starts a new interval history. A stored row by itself does not establish a recent explicit lookup.

For example, an ID changes at 100 ms while all network slots are busy. At 200 ms a slot opens and an explicit lookup takes the pending repair. A reusable refusal at 300 ms delays repair until 1300 ms. If the ID changed again at 250 ms, the refusal cannot be reused. With no earlier deadline, repair can start at 300 ms. Releasing the observer removes its demand. A failed repair cannot trigger another repair by itself.
