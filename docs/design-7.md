# DBLayer 7 design

This guide describes the 7.0 target. Use the 6.x guide for installed releases.

## Choose the work a screen needs

Use [reactive selections](reactivity-7.md) to observe a list, a single item or a related group of fields together.

[Data sources](data-sources.md) explains storage, GraphQL, REST, custom adapters and batching. Rust owns the database, request order, retries and delivery. Swift and Kotlin translate values and connect OS events. Keep screen state in the view. Avoid a second queue or cache in the app.

Open once. Concurrent opens fail with Invalid. Wait for restoration before using the database. Calls enter in start order on one calling path. Simultaneous callers across threads have no implied order. Use a committed result when a later action depends on it.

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

## Verify what happened

Subscribe to scheduling decisions before changing connectivity. Match the observation token, database generation and event ordinal. Wait for scheduling completion across reads and sockets. Follow linked decisions through withdrawal and permit return. Check which keys stayed local, joined work or acquired pending or dispatched work. Compare against actual transport requests and subsequent local delivery. A missing ordinal makes the observation inconclusive. An empty request log alone proves nothing.

Compare local latency separately on Apple and Android hardware. Freeze the three slowest baseline scenarios at 10,000 rows per platform. Require half their p95 and no reproducible regressions elsewhere. Include cold and warm runs, memory, work and wakeups. Lost results invalidate a run. At settled idle, expect no polling.

### Ordered GraphQL results

For an ordered nodes query, each returned ID must match its request position. If two objects trade places, the read returns Invalid. The database keeps the previous rows, including unchanged neighbors, and inserts nothing from that answer. A later valid read can update the same IDs.

### When one field fails

An indexed resolver error can affect one item in an otherwise valid answer. For example, if a required field fails and its list item becomes null, DBLayer keeps the previous row for that item. It saves the healthy neighbors. The failed field does not establish deletion. A later successful read can replace the retained row.

A failed refresh does not extend the freshness period. A new request alone cannot tell you when the last successful read committed. Failed reads also qualify for repair.

A field error without a declared transient classification does not trigger an automatic retry. A bulk lookup reports the failure in its original position, including repeated occurrences. A retained row cannot stand in for a successful result.
