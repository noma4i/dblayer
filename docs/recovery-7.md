# DBLayer 7 recovery design

Use this 7.0 design alongside [database and observation lifetimes](design-7.md).

**Upgrade checks remain open.** Keep the original installation intact. The [acceptance checkpoint](../PLAN-7.md#acceptance-checkpoint) records local row loss after adding a field or changing only a default. Opening a file successfully does not prove that its data survived.

### Signed reset with session ports

Resetting an account must preserve device data and allow new device writes.
The Rust host checks reset a signed account with session ports installed.
A create on a device model returned `NoSession` at the current epoch. The same refusal was correct for the account model.

A separate check read a device row before reset. The lookup returned `NoSession` after reset and again after reopening before login.
After login the lookup succeeded but returned no row.

**Use disposable databases for reset tests.** A separate Rust host diagnostic counted two synthetic rows by ID, one device row and one account row.
Each observation used a fresh read-only SQLite connection and a single statement.
Before reset, both counts were one. Immediately after reset succeeded, both counts were zero.
The second observation preceded close, reopen and any new sign-in.
This check covered two local rows in one process. It did not check attachments or recovery after a crash.

### Local ownership changes

**Test schema changes on disposable copies.** A Rust host diagnostic used a temporary local account table after sign-in.
We reopened the database twice and switched offline before each read. The unchanged schema returned 1 row.
Adding only a nullable field left the same identity active. The lookup found no row and the query returned an empty list.
We copied the closed database after each of these 2 checks. The first copy contained 1 row.
The copy after the schema change contained the new column and 0 rows.
This separate diagnostic used 1 process and a development database. It did not test a released installation.

In a Rust host check, a writer built from the 6.55.0 release sources created a synthetic local row.
Its model declared no scope. The writer checked the row after reopening.
We copied the closed database with its SQLite sidecar files for each trial.
The development reader used device scope without a login in both trials.
With unchanged fields, the query returned 1 row. A separate SQL comparison matched the original ID, revision and text.
With 1 added nullable field, the database opened successfully but the query returned 0 rows.
The new column existed and the table was empty. All 3 inspection copies passed SQLite integrity checks.
An integrity check alone cannot establish that an upgrade preserved application data.
We repeated the check with separate writers built from the 6.55.1 and 6.57.0 release sources.
The two databases started with different core formats and the same model fingerprint.
The reader changed the core format in both trials for each writer.
The ID lookup and the query both found the original row with unchanged fields.
After the nullable addition, neither found the row. The table contained 0 rows after close.
These host checks did not establish device ownership or exercise a shipped app, Swift or Kotlin.

We checked 4 more release writers on the Rust host with development reader `6acaaed78`.
Each writer stored 1 synthetic local row without a declared scope. The reader used device scope without a login.
For each writer, we opened a copy with unchanged fields.
We added the nullable field separately to a fresh copy of the source and a copy of the closed control.
Each control preserved the original ID, revision and text. The last 3 columns show row counts after close.

| Writer | Core format in control | Unchanged fields | Add on first open | Add after control |
| --- | --- | --- | --- | --- |
| 6.59.7 | Changed | 1 | 0 | 0 |
| 6.60.0 | Changed | 1 | 0 | 0 |
| 6.61.0 | Unchanged | 1 | 0 | 0 |
| 6.63.0 | Unchanged | 1 | 0 | 0 |

All 8 additions opened successfully. Both reads missed the row. Each closed table contained the new column.
The core format stayed unchanged when adding the field after the control.
For 6.59.7 and 6.60.0, converting the core format first did not protect the row.
These checks did not verify ownership or run a shipped app, Swift or Kotlin.

We also tested an integer declared required with a default of zero on the Rust host.
The 6.59.7 writer stored 1 synthetic local row without a declared scope.
Reader `7d04def6c` used device scope without a login. The unchanged control retained the ID, revision and text.
We added the field to separate copies of the original database and the closed control.
Both opens succeeded. The ID lookup, unfiltered query and equality query for zero all missed the row.
Both closed tables had the new column and 0 rows. No app write ran.
This result cannot tell us which value a preserved row would receive.

In a separate Rust host check, we built the writer from release 6.62.0 sources.
Its local model declared no scope. The writer verified the synthetic row ID, text and revision after reopening.
The development reader opened 2 separate copies with device scope and no login.
With unchanged fields the query returned exactly 1 row with the expected text.
With 1 added nullable field the database opened successfully but the query returned 0 rows.
We did not compare IDs or revisions across versions or test a shipped app, Swift or Kotlin.
This check cannot establish device ownership. Keep the original installation intact until the upgrade preserves the row.

Do not switch a populated model from `:device` to `:account` by editing its declaration. The current login cannot identify who owns earlier rows. Adding an optional field in the same update does not resolve ownership.

The 7.0 design requires an explicit mapping before conversion. Without one, opening the changed declaration must return `Config(InvalidFormat)` and leave the original database intact. The development build still accepts this change. In a disposable database, the original row was missing after opening the changed declaration with an added field and then reopening the original declaration.

The original diagnostic exposed the device row under the account declaration without a login. Direct reads without session ports now return `NoSession`. The conversion risk remains. We compared closed database copies before and after each change. The original table retained its row with identical fields. Adding a field left the table empty before reopening the original declaration.

The reverse change can expose account data. On a temporary database, the unchanged account declaration denied a read without session ports. After changing only the partition to `:device`, two consecutive opens without ports returned the original row. Keep the original partition until ownership is verified.

We repeated the change on a separate database with the original session ports.
Both opens accepted the change and returned the original row offline with the same account active.
The first open succeeded, so the second could have read a changed file. A retry after refusal remains unverified.

For older databases, identify the writer and its model declarations before migration. An identical table layout cannot establish ownership. A saved login can belong to an account that signed in after the row was created.

### Changing a declared default

On development revision `fa2a32bd6`, changing only an integer default from 1 to 2 lost both stored rows.
The Rust host test explicitly wrote 1 and 7 to a device-scoped local model without a login.
It verified both rows after reopening, then used separate copies of the closed database.

With the original declaration, both IDs, values and revisions matched the source.
With the new default, open succeeded, both ID lookups missed and the full query differed from the expected rows.
Close succeeded. SQLite found 0 rows in the changed copy and 2 in the control.
The table SQL and core format matched across all copies. Only the changed copy had a different model fingerprint.
This test covered one development revision. It did not exercise a released app or a device upgrade.

### Local access without verification ports

Without session verification ports, a direct create on an account or subject model fails with `NoSession`.
The caller receives no receipt. Device creates on the same database remain available.
Swift and Kotlin host checks covered account refusal between device writes.

In the Rust check, a signed account held 1 row before a normal close.
After reopening without verification ports, both the account query and the create returned `NoSession`.
After a second reopen with the original ports, the same account could read only the original row.
This check used 1 process. It does not cover a crash, indirect writes or a signed reset.

### Restoring a signed database

Keep the original credential store attached. A saved account reference alone grants no access. Opening without session ports blocks direct account and subject row reads. In the offline account check, reopening with the original ports restored the same active identity, row and revision.

The 7.0 design applies the same rule to attachment metadata and URLs. While signed out, expect `NoSession` for private attachments even when the row or attachment is absent. Device attachments remain independent. A successful miss means an authorized lookup found no attachment.

In the Rust check, reopening without verification ports returned `NoSession` for both calls on stored and absent account keys. The device file stayed readable. Reopening with the original ports restored the active identity and both attachments. This check does not cover a configured but empty credential store.

Without session ports the database withholds the saved identity at open and after a refused read. It leaves the saved login available for a later signed open.

**Do not use session status as proof of access in this development build.** When a configured store temporarily failed, the database exposed session state before verification. Restoring access on the same open database after unlocking the store remains unverified.

A configured store that returns no entry takes a different path. The 6.x rule clears local account data. The 7.0 design requires restricted reads to return `NoSession` while device rows stay readable. Recovery must preserve the original session, rows and pending work.

**The empty-store case remains unsafe in this build.** Do not test this transition on an installed database. In a disposable database the device read failed. The original credential still matched after closing the database with the empty store. Reopening with the original store left the session inactive and the credential no longer matched.

Each open through close recorded 1 write call to the supplied store. The counter combines `set` and `clear`. It cannot identify which operation ran. Neither open needs a credential write to read an unchanged, confirmed account.

### First sign-in and recovery

In the 7.0 design, a configured sign-in slot needs a verification port even on a new installation. Without one, reopen with the port. A successful empty read permits first sign-in only when no saved login or outstanding work reserves the slot. The same rule applies after a temporary read error.

An unexpected entry produces `Mismatch`. Keep the entry intact. For a saved login, restore the original credential or explicitly reset that account. Without a live reservation, reopen with a separate, exclusively bound empty entry. After a committed reset, unfinished cleanup of the old entry does not block that new binding.

### When the original key becomes readable

**Do not retry sign-in to recover a saved account in this development build.** In a Rust diagnostic the credential store first failed and then returned empty. A waiting sign-in returned `StateLost`. The database reported an active identity but refused an account row with `NoSession`. A later sign-in succeeded. The refused read does not establish whether the row survived.

The 7.0 design keeps device data available while it checks the key. A matching key restores a confirmed account offline. A pending sign-in still requires confirmation. Previously queued requests keep their order and numbers.

Wait for the completed recovery observation for your slot and foreground signal. Read the account using the new access epoch. A second sign-in against the restored account returns `AlreadyAuthenticated`. This error alone cannot establish that recovery finished. Do not send a sign-in to trigger recovery.

If the store is unavailable and no check is running, a conflicting sign-in must return `Storage`. The development build left that call unanswered in a bounded host check. A sign-in during a check waits only for that attempt. The 5-second limit covers the key read and publication together.

If reset fails to persist, keep the account unavailable. Resolve the reset result before restoring access. An epoch number reserved on disk cannot grant access by itself.

The crash guarantee for interrupted authentication answers remains open. Do not assume that receiving an answer makes an application effect durable.

### Following a foreground check

The Rust design distinguishes a signal receipt from a verification result. The development build does not expose this observation yet. A key read alone cannot tell you when the database applied its result.

**The development build can issue concurrent reads for the same credential.** A Rust diagnostic observed 2 reads inside the same credential store at once after 2 foreground transitions. The design requires the second check to wait until the first read finishes.

Subscribe before the transition. A duplicate foreground notification returns `Ignored` without a number. A routed notification supplies a number for each slot. An immediate skip ends the wait. Otherwise match the number, slot and database generation against a snapshot.

A check can cover several signals. For example, signals 1 and 2 arrive before the key read starts. Signal 3 arrives during the read. If a saved account has no key, the result reports `Missing` for 1 and 2 and `Skipped` for 3. If the read fails temporarily, the next check can start for 3. Its `Checking` snapshot still carries the result for 1 and 2.

A reset can supersede an unfinished check. If the latest snapshot has already replaced the result for your number, report a lost observation. Never infer success from a later check or from closing the database.

## Opening an existing file

When migrating from 6.x, remove matches on `RecreateReason.UnreadableFile` and handle a storage failure at open. Regenerate both clients from the same revision.

If SQLite cannot recognize the file, opening fails with Storage. Keep the original file and attachments together. Check the selected path before retrying. You can open another database with the same opener. Never remove a journal or replace a file to clear an opening error.

If the database is missing or empty but its attachments survive, keep the directory intact. Opening returns Storage.
Restore the matching database and its recovery files together, or choose a separate empty location for a new database.
An unrelated SQLite database returns Config(InvalidFormat). Matching a version number alone cannot identify a DBLayer database.

### Prepare a direct upgrade

Record the library version and generated model declarations for each distributed build. Include optional features that add tables.
Two builds with identical table definitions can encode values differently. Keep separate examples until both decode to the same values.
Include a pending write, an interrupted upload, local edits and a referenced file where supported.
Use disposable accounts and data created through the released application.

Include both a clean install and an install that passed through earlier releases.
For example, 6.61.0 can write zero when it imports a pending request from 6.60.0.
That zero does not prove that the request never changed sequence.
Keep a separate record of requests observed by the test server. Never supply that record to the converter.

In a 6.60.0 host check, the public queue showed the same `Pending` status and 1 attempt in three cases.

| Create before the offline observation | Requests received by the test server through close |
| --- | --- |
| Accepted offline | 0 |
| One lost reply | 1 |
| Hash miss followed by a full document and a lost reply | 2 |

The full document used the same sequence and a different request ID in that release.
In a separate timed retry, both requests used the same ID and sequence. The queue showed 2 attempts.
Do not use the displayed attempt count to calculate remaining sends during an upgrade.

Stop other writers, including extensions and background jobs, before conversion. Keep the source database, its journals and attachment directory together.
If validation fails, preserve the source. After activation, open only the new location. Running the previous app against the converted database can lose new edits.

The 7.0 design distinguishes two cases when the app cannot verify a saved credential.

| When verification becomes unavailable | Expected result |
| --- | --- |
| A numbered source still needs its first independent record of the saved sequence during conversion | Open returns `RecoveryRequired`. No data is available through that open. Restore verification and retry with the original installation. |
| Conversion is complete and the verification port is absent on reopen | The retained slot reports `Missing` and requires reopening. Restricted reads return `NoSession`. Independent device data stays available. |

These upgrade checks remain open. Do not erase the original credential or create a replacement to retry conversion.
In a host check, opening a copy from 6.60.0 changed the database and its journal files.
One pending create remained visible. Its queue count alone cannot prove that the original request survived.

### Reset and restored copies

Keep installed data on the released version. In a development test, device attachments lost their metadata and URLs after reset. Reopening the database did not restore access. A missing URL cannot establish whether the bytes still exist.

The 7.0 design preserves device attachments across account changes. Resolve each attachment again from its owning row. A new account must never receive a previous account's private attachment.

The current development build can report reset completion after the credential store fails to clear a secret. A successful reset alone does not prove deletion. The existing credential interface exposes only read, write and clear. It does not report a durable retirement record outside the database.

**The original login was active after restoring an older SQLite file in a Rust host diagnostic.**
The test used a synthetic numbered credential. Its store refused every clear and received one clear request in total.
An offline reset reported success and the session no longer showed an identity.
After close, the diagnostic restored only the SQLite file saved before reset.
Immediately after reopening, the diagnostic switched offline and checked status once.
The original identity was active. A local account read returned the original row, including its revision and values.
In a separate control run, the diagnostic reopened the file left by reset without restoring the old copy.
The credential store received a second clear request, which also failed. The account stayed inactive and the read returned `NoSession`.
In both runs, the test transport recorded no attempts from the snapshot check after the first close through the final close.

This single-process check did not exercise bearer credentials, online recovery, platform backup tools, Keychain or Android Keystore.
The 7.0 design requires a retired login to stay inactive after recovery. A matching sequence cannot establish that the login is still authorized.

## Separate acceptance from confirmation

Use a queued action for work that must survive process loss. The database commits typed arguments, dependencies and optimistic edits together. Save the action identity. A visible row alone cannot prove success. Read the receipt for that action. The current row can include later edits.

A refusal removes only the affected edit. Later changes survive. A child waiting for a permanent identifier uses the committed replacement. A batch can confirm some members and leave others unresolved. Inspect each result before taking another action.

A direct call has a caller lifetime. Losing its reply does not establish that the server rejected the write. If delivery is uncertain, keep the original identity. Follow the source's reconciliation rules. Never issue a fresh action merely because a wait ended.

For example, a standard GraphQL mutation appends a note. The server can save it before the connection drops or a gateway returns HTTP 504. Without server idempotency, DBLayer returns `Unconfirmed` and does not send the mutation again. Check for the note before asking the user to submit it again. Other independent writes can proceed.

For a numbered source, one Rust session orders all producers using that credential. It saves the pending request before sending. Restart resumes that identity. A late reply cannot release another reservation. If the cursor cannot be proven, preserve the session and report the conflict. Never guess the next number.

Suppose the server accepts a write and the reply is lost. A certificate refusal on the next attempt tells you nothing about the first attempt. DBLayer keeps the original request and number reserved. Later writes using that credential wait.

Elapsed time alone cannot clear a trust failure. A verified correction or explicit recovery permits another attempt with full trust checks. Recovery repeats the original request. A confirmed result lets the next write advance.

Choose message protection separately from transport and authentication. Keep TLS verification enabled even without custom encryption. On older Android devices, distinguish unavailable trust roots, key access and network loss. Never disable identity checks or discard credentials to recover connectivity.

### Document fallback

When the server confirms that it lacks the document for a hash, DBLayer sends the full GraphQL document.
Both attempts use the same request ID, sequence, credential, variables and response key.
Each transmission uses a fresh envelope. The application keeps the original receipt.
Only an authorized change of sequence starts a new numbered pair for that operation.

The 7.0 design counts both transmissions toward the send limit. Selecting the document costs no attempt.
If the hash uses the last attempt, the design requires saving the selection and waiting for explicit recovery, even after reopening.

The development build underreported attempts in a Rust host test. The peer received the hash and the full document for one create.
While the peer held the document reply, the queue showed 1 attempt instead of 2.
After an orderly close and offline reopen, the same action still showed 1 attempt.
In a separate run, DBLayer replayed the document after reopening.
While the peer held the replay reply, the queue showed 2 attempts instead of 3.
By then the test server had executed the create once.
These queue samples do not establish which charge was missing or how many sends remained.

Two Rust host checks moved the hash miss to the end of the allowance.
After 38 lost attempts, the test server received the hash on attempt 39 and the matching document on attempt 40.
The create returned confirmation.
After 39 lost attempts, the test server received the hash on attempt 40.
The transport recorded the matching document as attempt 41 without an explicit resume.
The test dropped that attempt before it reached the server.
The development build therefore exceeded the limit at the transport. These checks do not measure the saved allowance.

### Missing local data after a transport task panics

The Rust host test reproduced a lost create before the fix.
The test server executed a create once. The test triggered a panic in the transport task before it returned the reply.
After the operations stream ended, the test closed the database and reopened it offline.
The temporary row and queued create were still present.
After reconnect, the server received the original document request again and held its reply.
During that hold, separate reads found an empty queue and an empty collection.
After the server released the reply, the confirmed row was still missing.
Both remained empty after another orderly close and offline open.

With the fix, the same test found the queued create and temporary row while the server held the reply.
After release, the confirmed row replaced the temporary row and the queue emptied.
Another offline open showed the confirmed row. The server executed the create once.
This check covers a transport task failure with sends remaining. It does not cover process death or repair previously detached writes.

If you encounter missing data, check the server result before submitting another create. An empty local queue does not establish that the write failed.

### Discard after a lost reply

**The development build can lose track of an executed create.** In a host check, the test peer executed the full document after the queue reported `Failed`.
The database closed before receiving the reply. After an offline reopen, `discard` succeeded and emptied the queue.
The same loss occurred after the first execution without exhausting retries.
In both checks the test peer executed the create once. Do not submit a replacement based on that empty queue.

The 7.0 design distinguishes 2 cases after restart.

| Evidence | Required result |
| --- | --- |
| The create never left the device and withdrawal wins before dispatch | Discard the queued change without sending it. |
| The server could have executed the unresolved create | Return `InFlight`. Keep the local change, queue entry and original request together for reconciliation. |

A failed wait ends that wait. It cannot prove that the server rejected the write.
Keep the original database and credentials available for recovery.

The diagnostic exposed another risk. The transport received a further hash attempt after 40 lost attempts without a recovery command.
In a separate host check, connectivity dropped during attempt 40. The restored queue still showed 40 attempts.
Returning online sent the same create again. The queue count alone cannot establish how many requests reached the transport.
The 7.0 design requires the disputed request to stop at that limit. Reopening grants no extra attempts.
### When a numbered write reaches its limit

The following behavior is a 7.0 design requirement. The current implementation has not passed acceptance.

After 40 sends, an unresolved queued write enters `BudgetBlocked`. Confirmation reports `BudgetExhausted` with the same occurrence ID.
An ordinary retry leaves the count unchanged. Reconnecting, unlocking and reopening never replenish it.
A new durable edit still gets a receipt. Its optimistic changes remain visible while it waits for the number.
Immediate numbered calls, including logout, report the block. Local account retirement remains available.

Offer resume only when the current snapshot supplies a token. All members of a joint final share one allowance.
After the user chooses resume, pass that token once. A second command cannot grant another allowance for the same occurrence.
`Resumed` authorizes the pending request or its required successor. It does not confirm delivery.
After 5 sends from the new grant, 35 remain. The cycle has used 45 sends in total.

If the answer is lost, read the occurrence ID and grant ordinal again. A stale token cannot tell you whether the earlier command succeeded.
After an access change, use the token from the new snapshot. Never repeat the command automatically.
If DBLayer cannot verify the saved allowance during upgrade, retain the original installation for recovery.
Once a direct request disappears, its absence cannot tell you whether resume succeeded. Never submit a replacement based on that observation.
Trust verification does not replenish the allowance. A completed write cannot execute again through resume.
After cancellation, a file initiation can still require cleanup. This cannot restart the upload.

### Confirmation during recovery

When server receipts are enabled for a write, 2 independent submissions with identical inputs receive distinct receipt IDs.
Local result expiry never makes an earlier server receipt ID available for a new write.

If a matching server row proves the original effect during an authorized repeat, the current action completes.
DBLayer still needs to reconcile the outstanding request number. Without safe evidence, it reports `RecoveryRequired`.
A later sequence conflict cannot trigger another write for that confirmed effect.
An unrelated row with the same visible values cannot confirm the action.

### Cancelling a group upload

Before DBLayer freezes the final group, you can remove an individual member.
After that point, removing one member returns `InFlight`. You can still withdraw the entire group before its first final handoff.
Starting a multipart file transfer alone does not start final publication. DBLayer retains cleanup obligations for interrupted transfers.

If the server removes one target after dispatch, DBLayer preserves results for the other members by their stable keys.
It cannot resend the original group or silently submit a smaller group under the same receipt.
An answer for the group alone cannot prove success for an individual file. Unresolved members retain their files during reconciliation.

## Continue an upload

Attach a readable file to the intended action. A deferred source waits without reading bytes. After restart, supply a missing source when requested. Media preparation belongs to MediaLayer. DBLayer checks the prepared output and streams it in chunks.

Battery Saver alone never blocks uploads. Android support starts at API 23. API 30 is the core design baseline. Apple uses continued processing where available and bounded background execution otherwise.

| Available access | Behavior |
| --- | --- |
| Active grant covering this step | Use its permitted network once, including for the final request when covered. |
| Only ordinary execution and network permitted | Continue without waiting for a background grant. |
| Neither | Keep the checkpoint. Resume when a permitted route returns, including on foreground entry. |

A grant cannot advance past an unrelated pending numbered write. That write waits for its own route. The upload keeps its checkpoint until settlement and a permitted route.

A lost grant stops new sends on it. An existing attempt can still succeed. Resume from the first unconfirmed part. Once all parts are acknowledged, continue completion without repeating them. A successful file PUT does not confirm the final write. Cancel before final dispatch. After dispatch, reconcile the result. Cleanup of unfinished remote uploads survives restart.

## Upgrade an installation

Upgrade directly from every deployed 6.x format. Preserve the database, write log, credentials, queued work, pending requests, receipts and referenced files together. Do not clear storage on a failed open. Unknown formats, missing recovery evidence and insufficient disk space require intervention before conversion proceeds.

Validate identity, order, file integrity and pending requests before allowing network work. Preserve cloud edits and deletions across a cloud reset. Never transfer them to a different account. Verify the packaged app with an interrupted upgrade and a resumed write before rollout.

Changing a stored local field from text to an integer requires an explicit lossless conversion. Without it, opening returns Config(InvalidFormat). Reopen the original declaration to read the existing values. Supply a valid mapping before attempting the upgrade again.
