# Changelog

## Unreleased

### Added

- Validate unused GraphQL and REST source declarations across files.

### Fixed

- Preserve queued creates through HTTP executor loss and replay after reopening.
- Refuse direct writes to restricted local models without session verification ports.
- Refuse restricted local attachment reads without session verification ports.
- Reject positional arrays in the compiled model list when opening a database.
- Honor WebSocket 4429 delays before the first challenge and across reader replacement.
- Ignore late cable updates addressed to a released subscription on the same socket.
- Return Closed when the same opener tries to open during shutdown.
- Preserve numbered request IDs and response keys when GraphQL requests the full document.
- Withhold the saved account identity when opening without session ports.
- Refuse direct local account and subject reads without session ports, including cached misses.
- Reject invalid or repeated partition values when opening a database.
- End new subscriptions during observer shutdown without waiting for the observer to return.
- Prevent account lists requested during reset from returning the next session's rows.

## 6.63.0 - 2026-12-23

### Added

- Open local databases and streams on Android 6 (API 23) and later.
- Drop unreadable object list elements with `on_invalid: :drop`.
- Report dropped elements to an optional `decodeIssues` sink at open.

### Changed

- Refuse uploads below Android 13 (API 33) with a scheduler error.

### Fixed

- Release SQLite file handles before an awaited close returns.
- Forward Swift task cancellation to direct calls and interrupted session recovery.
- Delay standalone queries until overlapping pending direct mutations settle.

## 6.62.0 - 2026-12-23

### Added

- Support tvOS 26 on arm64 devices and arm64 simulators.
- Keep committed tvOS rows in a local Caches file until the system evicts it.

## 6.61.0 - 2026-12-22

### Added

- Send write receipts with upload GraphQL steps.
- Send write receipts with direct mutations when the server config announces them.
- Resend an unrun receipted mutation under a new number after a sequence conflict.
- Omit receipts for mutation fields the server excludes.
- Send write receipts with queued mutations, using their stored operation keys.
- Report settled receipted writes as `Unconfirmed` or `CompletedWithoutData` errors.
- Expose the stored write key in OperationInfo.
- Add `OperationInfo.arguments` with the parameters of an unconfirmed write.
- Add the `unconfirmed` sync state and queue status.
- Add the `unconfirmed` upload status.
- End settled queued writes and uploads with `CompletedWithoutData`, without resending.
- Add `sendAgain` to repeat an unconfirmed write on user consent.
- Read string and ID arguments of unconfirmed writes through generated models.
- Add `OperationInfo.repeatRowIds` with the rows of one unconfirmed write.
- Return a `RepeatReceipt` from `sendAgain` whose `confirmed()` reports the final outcome.
- Confirm a nonoptimistic write from a matching server row with `confirm_by` on `upsert`.
- Add `upload_cancelled` discard reason for receipts of uploads cancelled by `cancelUpload`.
- Add `writeReceipts` to `openSignedClocked` for testing unconfirmed writes.

### Changed

- Ship the `DBlayer` Swift module as a binary XCFramework that SwiftPM downloads.

### Fixed

- Keep background rounds covering uploads while their final mutation retries.
- Return `NotFound` for late source calls during upload cancellation.
- Replay the saved upload request before later writes when group rules are unreadable.
- Reject a retry of a held session write that carries an ended session epoch.
- Keep an explicitly repeated write from expiring after a key change or restart.
- Keep a write with an unknown receipt instead of rolling it back.
- Keep an active unconfirmed upload outcome past the seven-day cleanup.
- Count sent bytes of an unconfirmed upload from confirmed parts.
- Keep each batch member's own operation in the queue.
- Reread visible rows named by a done receipt across declared models.
- Cancel a single upload with an unsent final mutation, also during rate limits.
- Keep new batch positions when a member leaves during another file's copy.
- Repeat an unconfirmed upload's final mutation with `sendAgain`.
- Withdraw direct session calls cancelled while a rate limit delays them.
- Keep each cloud send result when another record in the batch fails.
- Keep pending requests through power loss, so sequence numbers are not reused.
- End uploads with `CompletedWithoutData` when a file step returns no data.
- Keep the Android upload job running between batch uploads and their mutations.
- Send batch singles in order, one at a time, while each intent is saved.
- Keep later mutation fields when an earlier query returns.
- Compare server revisions before protecting mutation fields from earlier queries.
- Drop server rows that omit a declared server revision.
- Finish close when a local write is answered after its session ends.

### Removed

- Remove the generated Swift binding from release tags and downloads.
- Remove the public C module import from the Apple binary.
- Remove public Swift converter functions that take or return RustBuffer.

## 6.60.0 - 2026-12-21

### Added

- Cancel an upload by row id and action on the model type.

### Fixed

- Retry or discard a singleton upload by its current row id.
- Keep the full row id, including colons, in upload calls and after a restart.
- Keep uploads on the server row when an event replaces a temporary row.
- Reopen saved uploads and pending multipart aborts under the server row id.
- Restore queued uploads of an older database under their full row id and action.
- Scope a rate limit pause to its session or to a refused first sign-in.
- Start uploads in Low Power Mode and Battery saver.
- Finish uploads and their final mutation while Android restricts ordinary requests.
- Return the answer of a cancelled authentication call from the interrupted answer once.
- Return only the latest interrupted session call answer after consecutive interrupted calls.
- Withdraw a cancelled session call that has not made its first request.
- End a stream once with an internal cause when its replacement snapshot cannot be decoded.
- Decode each Kotlin stream value before pulling the next one.
- Refuse upload parameters that clash with generated upload arguments and names.
- Compose upload stage method names before escaping Swift and Kotlin keywords.

## 6.59.7 - 2026-12-18

### Fixed

- Generate typed row values and new-row overloads for upload actions.

## 6.59.6 - 2026-12-17

### Fixed

- Refuse queued session calls and writes when a block or key loss begins.

## 6.59.5 - 2026-12-17

### Changed

- Report the fetch path and first and final mismatches when media confirmation fails.

### Fixed

- Open signed out when the stored session has no matching credential entry.

## 6.59.4 - 2026-12-15

### Fixed

- Release network and reading resources when a database closes.

## 6.59.3 - 2026-12-15

### Fixed

- Retry interrupted secure connections as network failures.
- Keep unresolved writes pending after a later refusal. Previously blocked devices still need recovery.
- Keep numbered writes pending after the HTTP executor fails.
- Release the sent file request when an upload is cancelled or discarded.

## 6.59.2 - 2026-12-14

### Fixed

- Keep Apple SQLite calls private when the app links system SQLite first.
